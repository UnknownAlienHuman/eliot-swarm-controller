//! Prepare worktree removal and history retirement, and verify their outcomes.

use super::repository::{
    Repository, Subject, WorkspaceGit, WorktreeEntry, absent, branch_ref, destination_path,
    git_path_matches, metadata_line, path_text, problem, separate_target, verify_source_common_dir,
};
use crate::git_monitor::{GitBinding, canonical_root, git_path_argument};
use crate::platform::script_file::{Directory, cleanup::remove_dir_all};
use eliot_core::api::is_git_oid;
use eliot_core::{ErrorCode, Result, WorkspacePreparation, WorkspaceRemovalOutcome};
use std::{fs, path::Path, time::Duration};
#[expect(
    clippy::disallowed_types,
    reason = "Workspace Git prepares native commands for authorized worktree effects."
)]
use tokio::process::Command;
use tokio::time::{Instant, sleep_until, timeout_at};
const ABSENCE_GRACE: Duration = Duration::from_secs(15);
pub(crate) struct MissingWorktreeRemoval {
    pub(crate) parent: Directory,
    pub(crate) branch_tip: Option<String>,
}

pub(crate) enum RemovalBranch<'a> {
    Retained,
    At(&'a str),
    Absent,
}

pub(crate) fn require_managed_cleanup_path(data_root: &Path, path: &Path) -> Result<()> {
    let path = destination_path(&path_text(path)?)?;
    let root = destination_path(&path_text(&data_root.join("worktrees"))?)?;
    if path == root || !path.starts_with(&root) {
        return Err(problem(
            ErrorCode::WorktreeRootForeign,
            "worktree is outside this daemon's managed root",
        ));
    }
    Ok(())
}

// Git omits entries with a broken gitdir. For duplicate checkout names it
// appends a number; a listed neighbour's backlink is not our registration.
fn require_no_hidden_admin(common: &Path, target: &Path, listed: &[WorktreeEntry]) -> Result<()> {
    let registry = common.join("worktrees");
    if absent(&registry)? {
        return Ok(());
    }
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    let unreadable = |_| {
        problem(
            ErrorCode::Unavailable,
            "cannot read Git worktree admin directory",
        )
    };
    for entry in fs::read_dir(registry).map_err(unreadable)? {
        let admin = entry.map_err(unreadable)?;
        if admin
            .file_name()
            .to_string_lossy()
            .strip_prefix(name.as_ref())
            .is_some_and(|suffix| suffix.bytes().all(|b| b.is_ascii_digit()))
            && !metadata_line(&admin.path().join("gitdir")).is_ok_and(|link| {
                listed
                    .iter()
                    .any(|other| git_path_matches(Path::new(&link), &other.path.join(".git")))
            })
        {
            return Err(problem(
                ErrorCode::CustodyUnproven,
                "Git omitted the worktree but its admin directory remains; check the gitdir backlink",
            ));
        }
    }
    Ok(())
}

impl WorkspaceGit {
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command."
    )]
    pub(crate) async fn prepare_remove(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        discard: bool,
        deadline: Instant,
    ) -> Result<Command> {
        let subject = self.subject(preparation, Some(deadline)).await?;
        if subject.head != verified_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved before removal",
            ));
        }
        if discard {
            for args in [
                &[
                    "restore",
                    "--source=HEAD",
                    "--staged",
                    "--worktree",
                    "--",
                    ".",
                ][..],
                &["clean", "-fd", "--", "."][..],
            ] {
                let output = self
                    .git
                    .workspace_command(&subject.target.root, args, deadline)
                    .await?;
                if output.code != 0 {
                    return Err(problem(
                        ErrorCode::Dirty,
                        "Git could not discard the changes",
                    ));
                }
            }
        }
        self.prepare_remove_command(&subject, deadline).await
    }
    /// Read back a hand-deleted checkout only after its Git registration is
    /// already gone. Git's remove command can touch a newly present checkout;
    /// the missing-path route must never dispatch it.
    pub(crate) async fn prepare_missing_remove(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<Option<MissingWorktreeRemoval>> {
        let path = Path::new(&preparation.worktree_path);
        let Some(parent) = observe_worktree_absence(path)? else {
            return Ok(None);
        };
        let target = destination_path(&preparation.worktree_path)?;
        if !git_path_matches(path, &target) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "missing worktree path changed during observation",
            ));
        }
        let (source, missing_source_parent) =
            self.removal_source(preparation, Some(deadline)).await?;
        separate_target(&source, &target)?;
        let branch_tip = self
            .branch_oid(&source.root, &preparation.requested_branch, Some(deadline))
            .await?;
        if expected_tip.is_some_and(|tip| branch_tip.as_deref() != Some(tip)) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "missing worktree branch tip moved since the plan",
            ));
        }
        confirm_worktree_absence_after_grace(path, &parent, Some(deadline)).await?;
        let entries = self.entries(&source.root, Some(deadline)).await?;
        let mut matches = entries
            .iter()
            .filter(|entry| git_path_matches(&entry.path, &target));
        let Some(entry) = matches.next() else {
            require_no_hidden_admin(&source.common_dir, &target, &entries)?;
            confirm_missing_source(preparation, missing_source_parent.as_ref())?;
            confirm_worktree_absence(path, &parent)?;
            return Ok(Some(MissingWorktreeRemoval { parent, branch_tip }));
        };
        if entry.locked {
            return Err(problem(
                ErrorCode::WorktreeLocked,
                "missing worktree still has a locked Git registration",
            ));
        }
        let branch = branch_ref(&preparation.requested_branch);
        if matches.next().is_some()
            || !entry.prunable
            || entry.branch.as_deref() != Some(branch.as_str())
            || entry.head.is_none()
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "missing worktree's Git registration does not match its managed path and branch",
            ));
        }
        if branch_tip != entry.head {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "missing worktree registration and retained branch tip disagree",
            ));
        }
        Err(problem(
            ErrorCode::CustodyUnproven,
            "missing worktree still has a Git registration; no checkout removal was attempted",
        ))
    }

    /// Remove the one orphaned Git registration of a hand-deleted checkout.
    /// prepare_missing_remove proves that state (folder absent past the
    /// grace, exactly one prunable registration matching path, branch and
    /// head, branch tip unmoved, no hidden admin) but never dispatches
    /// against it, so such a step can neither execute nor reconcile. Like
    /// the integration custody path, delete only the admin directory whose
    /// gitdir backlink names this exact checkout, then prove from a fresh
    /// listing that no registration for the path remains. Returns false
    /// when the folder is present; the ordinary removal path owns it then.
    pub(crate) async fn remove_missing_registration(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<bool> {
        match self
            .prepare_missing_remove(preparation, expected_tip, deadline)
            .await
        {
            Ok(Some(_)) => return Ok(true),
            Ok(None) => return Ok(false),
            Err(error) if error.code == ErrorCode::CustodyUnproven => {}
            Err(error) => return Err(error),
        }
        let (source, _) = self.removal_source(preparation, Some(deadline)).await?;
        let target = destination_path(&preparation.worktree_path)?;
        let registry = source.common_dir.join("worktrees");
        let unreadable = |_| {
            problem(
                ErrorCode::Unavailable,
                "cannot read Git worktree admin directory",
            )
        };
        let mut registration = None;
        if !absent(&registry)? {
            for entry in fs::read_dir(&registry).map_err(unreadable)? {
                let admin = entry.map_err(unreadable)?.path();
                if admin.is_dir()
                    && metadata_line(&admin.join("gitdir"))
                        .is_ok_and(|link| git_path_matches(Path::new(&link), &target.join(".git")))
                {
                    if registration.is_some() {
                        return Err(problem(
                            ErrorCode::SourceIntegrity,
                            "missing worktree has more than one Git registration",
                        ));
                    }
                    registration = Some(admin);
                }
            }
        }
        let Some(registration) = registration else {
            return Err(problem(
                ErrorCode::CustodyUnproven,
                "missing worktree still has a Git registration; no checkout removal was attempted",
            ));
        };
        remove_dir_all(&registry, &registration).map_err(|error| {
            problem(
                ErrorCode::Busy,
                &format!("missing worktree registration removal is incomplete: {error}"),
            )
        })?;
        let entries = self.entries(&source.root, Some(deadline)).await?;
        if entries
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
        {
            return Err(problem(
                ErrorCode::Unknown,
                "missing worktree registration remains after removal",
            ));
        }
        require_no_hidden_admin(&source.common_dir, &target, &entries)?;
        Ok(true)
    }
    #[expect(
        clippy::disallowed_types,
        reason = "This builds a Git worktree removal command after exact checkout verification."
    )]
    async fn prepare_remove_command(
        &self,
        subject: &Subject,
        deadline: Instant,
    ) -> Result<Command> {
        let target = git_path_argument(&subject.target.root)?;
        let argv = ["worktree", "remove", "--", &target];
        self.git
            .prepare_workspace_command_with_config_roots(
                &subject.source.root,
                &argv,
                GitBinding {
                    git_dir: &subject.source.git_dir,
                    common_dir: &subject.source.common_dir,
                },
                &[&subject.target.root],
                deadline,
            )
            .await
    }

    /// On Windows Git can unregister a clean checkout before an open file
    /// stops it from deleting the directory. Never retry Git on that residue.
    pub(crate) async fn finish_removed_directory(
        &self,
        data_root: &Path,
        preparation: &WorkspacePreparation,
    ) -> Result<()> {
        if absent(Path::new(&preparation.worktree_path))? {
            return Ok(());
        }
        let target = destination_path(&preparation.worktree_path)?;
        let (source, _) = self.removal_source(preparation, None).await?;
        if self
            .entries(&source.root, None)
            .await?
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
        {
            return Err(problem(
                ErrorCode::Dirty,
                &format!(
                    "Git kept {}. Keep or discard the changes.",
                    preparation.worktree_path
                ),
            ));
        }
        let root = canonical_root(&path_text(&data_root.join("worktrees"))?)?;
        remove_dir_all(root, &target).map_err(|error| {
            problem(
                ErrorCode::Busy,
                &format!("{}: {error}", preparation.worktree_path),
            )
        })
    }

    /// Call only after confirmed mutator quiescence. Present/partial/conflicting
    /// state remains Unknown; an exit status alone is never a removal proof.
    pub(crate) async fn inspect_removal(
        &self,
        preparation: &WorkspacePreparation,
        branch: RemovalBranch<'_>,
    ) -> WorkspaceRemovalOutcome {
        match self.inspect_removed(preparation, branch).await {
            Ok(outcome) => outcome,
            Err(error) => WorkspaceRemovalOutcome::Unknown {
                code: error.code.as_str().to_owned(),
                message: *error.message,
            },
        }
    }

    async fn inspect_removed(
        &self,
        preparation: &WorkspacePreparation,
        branch: RemovalBranch<'_>,
    ) -> Result<WorkspaceRemovalOutcome> {
        let (source, missing_source_parent) = self.removal_source(preparation, None).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let Some(parent) = observe_worktree_absence(&target)? else {
            return Err(problem(
                ErrorCode::Unknown,
                "worktree path still exists after removal",
            ));
        };
        let entries = self.entries(&source.root, None).await?;
        if entries
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
        {
            return Err(problem(
                ErrorCode::Unknown,
                "workspace removal is incomplete; no repair or replay was attempted",
            ));
        }
        require_no_hidden_admin(&source.common_dir, &target, &entries)?;
        let branch_tip = self
            .branch_oid(&source.root, &preparation.requested_branch, None)
            .await?;
        let branch_matches = match branch {
            RemovalBranch::Retained => branch_tip.is_some(),
            RemovalBranch::At(tip) => branch_tip.as_deref() == Some(tip),
            RemovalBranch::Absent => branch_tip.is_none(),
        };
        if !branch_matches {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "removed workspace branch does not match its expected state",
            ));
        }
        confirm_worktree_absence(&target, &parent)?;
        confirm_missing_source(preparation, missing_source_parent.as_ref())?;
        Ok(WorkspaceRemovalOutcome::Removed {
            repo_common_dir: path_text(&source.common_dir)?,
            worktree_path: path_text(&target)?,
            branch: preparation.requested_branch.clone(),
            branch_retained: branch_tip.is_some(),
            directory_absent_before_remove: matches!(branch, RemovalBranch::Absent),
            branch_absent_before_remove: branch_tip.is_none()
                && matches!(branch, RemovalBranch::Absent),
            reason: None,
        })
    }

    /// Observe an old failed removal after its managed folder has vanished.
    /// Settle only when nothing remains to decide: either the source
    /// repository is absent at its recorded paths, or the folder, its Git
    /// registration and the branch are all absent in a live repository.
    /// A present or unreadable folder leaves None.
    pub(crate) async fn inspect_settled_missing_removal(
        &self,
        preparation: &WorkspacePreparation,
        recorded_tip: Option<&str>,
        project_checkout: Option<&str>,
    ) -> Result<Option<WorkspaceRemovalOutcome>> {
        let path = Path::new(&preparation.worktree_path);
        let parent = match observe_worktree_absence(path) {
            Ok(Some(parent)) => parent,
            Ok(None) | Err(_) => return Ok(None),
        };
        let target = destination_path(&preparation.worktree_path)?;
        if !git_path_matches(path, &target) {
            return Ok(None);
        }
        let source_absent = match frozen_worktree_repository_absent(preparation) {
            Ok(absent) => absent,
            Err(_) => return Ok(None),
        };
        if source_absent {
            self.archive_recorded_commit(recorded_tip, project_checkout)
                .await?;
            confirm_worktree_absence(path, &parent)?;
            return Ok(Some(WorkspaceRemovalOutcome::Removed {
                repo_common_dir: preparation.repo_common_dir.clone(),
                worktree_path: preparation.worktree_path.clone(),
                branch: preparation.requested_branch.clone(),
                branch_retained: false,
                directory_absent_before_remove: true,
                branch_absent_before_remove: false,
                reason: Some("source_repository_absent".to_owned()),
            }));
        }
        let (source, missing_source_parent) = match self.removal_source(preparation, None).await {
            Ok(source) => source,
            Err(_) => return Ok(None),
        };
        separate_target(&source, &target)?;
        let entries = match self.entries(&source.root, None).await {
            Ok(entries) => entries,
            Err(_) => return Ok(None),
        };
        if entries
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
            || require_no_hidden_admin(&source.common_dir, &target, &entries).is_err()
        {
            return Ok(None);
        }
        let branch_absent = match self
            .branch_oid(&source.root, &preparation.requested_branch, None)
            .await
        {
            Ok(None) => true,
            Ok(Some(_)) | Err(_) => false,
        };
        if !branch_absent {
            return Ok(None);
        }
        let fallback_checkout = path_text(&source.root)?;
        let checkout = project_checkout.unwrap_or(fallback_checkout.as_str());
        self.archive_recorded_commit(recorded_tip, Some(checkout))
            .await?;
        confirm_worktree_absence(path, &parent)?;
        confirm_missing_source(preparation, missing_source_parent.as_ref())?;
        Ok(Some(WorkspaceRemovalOutcome::Removed {
            repo_common_dir: preparation.repo_common_dir.clone(),
            worktree_path: preparation.worktree_path.clone(),
            branch: preparation.requested_branch.clone(),
            branch_retained: false,
            directory_absent_before_remove: true,
            branch_absent_before_remove: true,
            reason: Some("worktree_registration_and_branch_absent".to_owned()),
        }))
    }

    async fn archive_recorded_commit(
        &self,
        recorded_tip: Option<&str>,
        checkout: Option<&str>,
    ) -> Result<()> {
        let (Some(tip), Some(checkout)) = (recorded_tip, checkout) else {
            return Ok(());
        };
        if !is_git_oid(tip) || !Path::new(checkout).is_dir() {
            return Ok(());
        }
        let repository = self.repository(checkout, None).await?;
        let commit = format!("{tip}^{{commit}}");
        let present = self
            .git
            .workspace_command(
                &repository.root,
                &["rev-parse", "--verify", "--end-of-options", &commit],
                None,
            )
            .await?;
        if present.code != 0 {
            return Ok(());
        }
        let refs = self
            .git
            .workspace_command(
                &repository.root,
                &[
                    "for-each-ref",
                    "--count=1",
                    "--contains",
                    tip,
                    "--format=%(refname)",
                ],
                None,
            )
            .await?;
        if refs.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "Git could not read refs for the recorded commit",
            ));
        }
        if refs.stdout.iter().any(|byte| !byte.is_ascii_whitespace()) {
            return Ok(());
        }
        let archive = format!("refs/eliot/archive/{tip}");
        let created = self
            .git
            .workspace_command(
                &repository.root,
                &["update-ref", "--no-deref", &archive, tip],
                None,
            )
            .await?;
        if created.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "Git could not archive the recorded workspace commit",
            ));
        }
        Ok(())
    }

    /// Removal readback may outlive the source checkout that originally
    /// supplied the repository identity. If that exact path is now absent,
    /// use the surviving common directory's main checkout and verify that Git
    /// still reports the frozen common-directory identity. Keep the pinned
    /// source parent so callers can confirm the path stayed absent throughout
    /// their registry and branch reads.
    async fn removal_source(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Option<Instant>,
    ) -> Result<(Repository, Option<Directory>)> {
        if !is_git_oid(&preparation.base_oid) {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace preparation omitted its exact frozen base",
            ));
        }
        match self.source(preparation, deadline).await {
            Ok(source) => Ok((source, None)),
            Err(original_error) => {
                let source_path = Path::new(&preparation.repo_path);
                let Some(parent) = observe_worktree_absence(source_path)? else {
                    return Err(original_error);
                };
                let common_dir = canonical_root(&preparation.repo_common_dir)?;
                let common_root = common_dir.parent().ok_or_else(|| {
                    problem(
                        ErrorCode::SourceIntegrity,
                        "frozen repository common directory has no checkout parent",
                    )
                })?;
                let source = self.repository(&path_text(common_root)?, deadline).await?;
                verify_source_common_dir(&source, preparation)?;
                confirm_worktree_absence(source_path, &parent)?;
                Ok((source, Some(parent)))
            }
        }
    }
}

/// Observe a missing subtree from a readable ancestor. Windows keeps that ancestor
/// and its ancestors pinned while the caller retains the returned guard.
async fn confirm_worktree_absence_after_grace(
    path: &Path,
    parent: &Directory,
    deadline: Option<Instant>,
) -> Result<()> {
    if let Some(deadline) = deadline {
        wait_for_absence_grace(deadline).await?;
    } else {
        sleep_until(Instant::now() + ABSENCE_GRACE).await;
    }
    confirm_worktree_absence(path, parent)
}

pub(crate) async fn wait_for_absence_grace(deadline: Instant) -> Result<()> {
    timeout_at(deadline, sleep_until(Instant::now() + ABSENCE_GRACE))
        .await
        .map_err(|_| {
            problem(
                ErrorCode::Unavailable,
                "directory absence observation deadline elapsed",
            )
        })
}

pub(crate) const WORKTREE_FROZEN_REPOSITORY_ABSENT: &str = "worktree_frozen_repository_absent";

/// Distinguish a missing frozen repository from a present or unreadable one.
pub(crate) fn frozen_worktree_repository_absent(workspace: &WorkspacePreparation) -> Result<bool> {
    let source = Path::new(&workspace.repo_path);
    let common = Path::new(&workspace.repo_common_dir);
    let Some(source_parent) = observe_worktree_absence(source)? else {
        return Ok(false);
    };
    let Some(common_parent) = observe_worktree_absence(common)? else {
        return Ok(false);
    };
    confirm_worktree_absence(source, &source_parent)?;
    confirm_worktree_absence(common, &common_parent)?;
    Ok(true)
}

pub(crate) fn observe_worktree_absence(path: &Path) -> Result<Option<Directory>> {
    if !absent(path)? {
        return Ok(None);
    }
    // An absent subtree can be proved from its first missing entry in a
    // readable, pinned ancestor. Other I/O errors still leave custody unknown.
    let mut missing = path;
    let parent = loop {
        let parent = missing
            .parent()
            .ok_or_else(|| problem(ErrorCode::Invalid, "worktree has no parent directory"))?;
        if !absent(parent)? {
            break parent;
        }
        missing = parent;
    };
    let unreadable = |_| {
        problem(
            ErrorCode::Unavailable,
            "worktree parent directory is unavailable or unreadable",
        )
    };
    let guard = Directory::open(parent).map_err(unreadable)?;
    let list_error = |_| {
        problem(
            ErrorCode::Unavailable,
            "worktree parent directory cannot be listed",
        )
    };
    for entry in fs::read_dir(parent).map_err(list_error)? {
        if git_path_matches(&entry.map_err(list_error)?.path(), missing) {
            return Ok(None);
        }
    }
    Ok((absent(missing)? && absent(path)?).then_some(guard))
}

#[cfg(windows)]
pub(crate) fn worktree_directory_identity(preparation: &WorkspacePreparation) -> Result<String> {
    let directory = Directory::open(Path::new(&preparation.worktree_path))?;
    directory.creation_identity()
}

pub(crate) fn confirm_worktree_absence(path: &Path, previous: &Directory) -> Result<()> {
    let Some(current) = observe_worktree_absence(path)? else {
        return Err(problem(
            ErrorCode::WorktreePresent,
            "worktree reappeared during absence verification",
        ));
    };
    if current.path != previous.path || current.identity()? != previous.identity()? {
        return Err(problem(
            ErrorCode::IdentityChanged,
            "worktree parent changed during absence verification",
        ));
    }
    Ok(())
}

fn confirm_missing_source(
    preparation: &WorkspacePreparation,
    parent: Option<&Directory>,
) -> Result<()> {
    if let Some(parent) = parent {
        confirm_worktree_absence(Path::new(&preparation.repo_path), parent)?;
    }
    Ok(())
}

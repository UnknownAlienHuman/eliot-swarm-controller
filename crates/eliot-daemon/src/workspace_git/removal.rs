//! Prepare worktree removal and history retirement, and verify their outcomes.

#[cfg(windows)]
use super::cleanup::TerminalCleanupCaches;
use super::cleanup::WipCoverage;
use super::repository::{
    Repository, Subject, WorkspaceGit, absent, branch_ref, destination_path, git_path_matches,
    path_text, problem, separate_target, verify_source_common_dir,
};
use crate::git_monitor::{GitBinding, GitProbe, canonical_root, git_path_argument, reject_links};
use crate::platform::script_file::Directory;
use eliot_core::api::{ArtifactKind, ArtifactView, CleanupGitBinding, is_git_oid};
use eliot_core::{
    ErrorCode, Result, WorkspacePhase, WorkspacePreparation, WorkspaceRemovalOutcome,
};
use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs,
    io::Read,
    path::{Component, Path, PathBuf},
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Workspace Git prepares native commands for authorized worktree effects."
)]
use tokio::process::Command;
use tokio::time::{Instant, sleep_until, timeout_at};

const CLEANUP_REFLOG_BYTES: u64 = 256 * 1024;
const RETIREMENT_REF_PREFIX: &str = "refs/eliot/retired/commits/";
// Bound the argument list even with 64-digit OIDs on Windows.
const RETIREMENT_REF_BATCH: usize = 256;
const ABSENCE_GRACE: Duration = Duration::from_secs(15);

/// Git removes this worktree-local reflog with the worktree. Check both sides
/// of each entry, since the first retained entry can name an otherwise
/// unreachable old HEAD.
fn cleanup_head_reflog(worktree: &Repository) -> Result<BTreeSet<String>> {
    let path = worktree.git_dir.join("logs").join("HEAD");
    let unavailable = || {
        problem(
            ErrorCode::MergeProofUnavailable,
            "worktree HEAD reflog is missing, invalid, or exceeds its read bound",
        )
    };
    reject_links(&path).map_err(|_| unavailable())?;
    let mut raw = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(CLEANUP_REFLOG_BYTES + 1).read_to_end(&mut raw))
        .map_err(|_| unavailable())?;
    if raw.len() as u64 > CLEANUP_REFLOG_BYTES || !raw.ends_with(b"\n") {
        return Err(unavailable());
    }
    let mut commits = BTreeSet::new();
    for entry in raw[..raw.len() - 1].split(|byte| *byte == b'\n') {
        let mut fields = entry.splitn(3, |byte| *byte == b' ');
        for oid in fields.by_ref().take(2) {
            let oid = std::str::from_utf8(oid)
                .ok()
                .filter(|oid| is_git_oid(oid))
                .ok_or_else(unavailable)?;
            if !oid.bytes().all(|byte| byte == b'0') {
                commits.insert(oid.to_owned());
            }
        }
        if fields.next().is_none() {
            return Err(unavailable());
        }
    }
    Ok(commits)
}

pub(crate) fn check_worktree_binding<'a>(
    artifact: &'a ArtifactView,
    workspace: &WorkspacePreparation,
) -> Result<&'a CleanupGitBinding> {
    let git = artifact
        .git
        .as_ref()
        .ok_or_else(|| problem(ErrorCode::SourceIntegrity, "worktree Git binding absent"))?;
    // The workspace row passed in is the live binding loaded by agent, so
    // its paths and branch prove the current tree. Its target generation
    // advances past the artifact's creation-time fence on resume,
    // restart-resume and switch; that drift is stale metadata, not a
    // changed binding.
    if workspace.worktree_path != artifact.path
        || workspace.worktree_path != git.worktree
        || workspace.repo_path != git.repo
        || workspace.repo_common_dir != git.common
        || workspace.requested_branch != git.branch
    {
        return Err(problem(
            ErrorCode::IdentityChanged,
            "worktree binding changed",
        ));
    }
    Ok(git)
}

/// A Git listing can omit damaged or unreadable admin entries. Reconciliation
/// needs physical absence of the exact registration saved by the Store.
pub(crate) struct AbsentWorktreeAdmin {
    path: PathBuf,
    ancestor: Directory,
}

impl AbsentWorktreeAdmin {
    pub(crate) fn observe(
        preparation: &WorkspacePreparation,
        artifact: Option<&ArtifactView>,
    ) -> Result<Self> {
        let unproven = || {
            problem(
                ErrorCode::CustodyUnproven,
                "saved Git worktree registration is missing or does not match the workspace",
            )
        };
        let artifact = artifact
            .filter(|artifact| {
                artifact.kind == ArtifactKind::Worktree && artifact.agent == preparation.agent
            })
            .ok_or_else(unproven)?;
        let binding = check_worktree_binding(artifact, preparation).map_err(|_| unproven())?;
        let admin = Path::new(&binding.admin);
        let worktrees = Path::new(&binding.common).join("worktrees");
        if binding.admin_identity.trim().is_empty()
            || !admin.is_absolute()
            || admin
                .components()
                .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
            || !admin
                .parent()
                .is_some_and(|parent| git_path_matches(parent, &worktrees))
        {
            return Err(unproven());
        }
        let ancestor = observe_worktree_absence(admin)
            .map_err(|_| {
                problem(
                    ErrorCode::CustodyUnproven,
                    "saved Git worktree admin path is unavailable or unreadable",
                )
            })?
            .ok_or_else(|| {
                problem(
                    ErrorCode::CustodyUnproven,
                    "saved Git worktree admin entry still exists",
                )
            })?;
        Ok(Self {
            path: admin.to_owned(),
            ancestor,
        })
    }

    pub(crate) fn confirm(&self) -> Result<()> {
        confirm_worktree_absence(&self.path, &self.ancestor).map_err(|_| {
            problem(
                ErrorCode::CustodyUnproven,
                "saved Git worktree registration absence could not be rechecked",
            )
        })
    }
}

pub(crate) struct MissingWorktreeRemoval {
    pub(crate) parent: Directory,
    pub(crate) branch_tip: Option<String>,
}

pub(crate) enum RemovalBranch<'a> {
    Retained,
    At(&'a str),
    Absent,
    Observed(Option<&'a str>),
}

pub(crate) struct TerminalCleanupCommand {
    pub(crate) launch_tip: String,
    #[expect(
        clippy::disallowed_types,
        reason = "The workspace owner dispatches the checked Git cleanup command."
    )]
    pub(crate) command: Command,
    #[cfg(windows)]
    pub(crate) caches: Option<TerminalCleanupCaches>,
}

pub(crate) struct WorktreeRetirement {
    #[expect(
        clippy::disallowed_types,
        reason = "The workspace owner runs the prepared retirement ref transaction."
    )]
    pub(crate) command: Command,
    pub(crate) input: String,
    pub(crate) commits: BTreeSet<String>,
    pub(crate) new_refs: Vec<(String, String)>,
}

impl WorkspaceGit {
    /// Only prepares ordinary, non-force removal. The manager removes explicitly
    /// allowed scratch after committing `removing`, before calling this method.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command."
    )]
    pub(crate) async fn prepare_remove(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_inner(preparation, verified_tip, None, deadline)
            .await
    }

    /// Removal command for a checkout covered by a scanned stop-time WIP
    /// commit. Coverage replaces git's own dirt guard, so the command forces
    /// removal only after the coverage proof below succeeds.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the WIP-coverage-proven forced worktree removal command."
    )]
    pub(crate) async fn prepare_remove_covered_by_wip(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        coverage: &WipCoverage<'_>,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_inner(preparation, verified_tip, Some(coverage), deadline)
            .await
    }

    /// Recheck content under the Agent removal gate and return the exact launch
    /// branch tip for the retained receipt, independently of the checkout tip.
    pub(crate) async fn prepare_terminal_cleanup(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<TerminalCleanupCommand> {
        if preparation.phase != WorkspacePhase::Removing {
            return Err(problem(
                ErrorCode::BadState,
                "workspace remove requires its removing marker",
            ));
        }
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        let command = self
            .prepare_remove_command(&cleanup.subject, false, deadline)
            .await?;
        Ok(TerminalCleanupCommand {
            launch_tip: cleanup.launch_tip,
            command,
            #[cfg(windows)]
            caches: cleanup.caches,
        })
    }

    /// The caller owns the repository write reservation and has cleared any
    /// verified caches. Recheck before either the archive or removal can run.
    pub(crate) async fn confirm_reserved_terminal_cleanup(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        launch_tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        if cleanup.launch_tip != launch_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "launch branch moved before the removal reservation",
            ));
        }
        #[cfg(windows)]
        if cleanup.caches.is_some() {
            return Err(problem(
                ErrorCode::Dirty,
                "tagged cache contents changed before removal",
            ));
        }
        Ok(())
    }

    /// Pin every worktree-local history root, including both sides of each
    /// retained reflog entry. Ordinary refs can be pruned by external Git.
    pub(crate) async fn prepare_retirement(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<WorktreeRetirement> {
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
        let commits = Self::retirement_commits(&subject, expected_tip)?;
        let refs: Vec<_> = commits
            .iter()
            .map(|oid| format!("{RETIREMENT_REF_PREFIX}{oid}"))
            .collect();
        let binding = GitBinding {
            git_dir: &subject.source.git_dir,
            common_dir: &subject.source.common_dir,
        };
        let invalid = || {
            problem(
                ErrorCode::ArchiveCollision,
                "worktree retirement refs are invalid",
            )
        };
        let mut verified = BTreeSet::new();
        // Read only pins this checkout needs. The common namespace can grow
        // independently of the bounded worktree HEAD reflog.
        for batch in refs.chunks(RETIREMENT_REF_BATCH) {
            let args: Vec<_> = [
                "for-each-ref",
                "--format=%(refname)%09%(objectname)%09%(symref)",
            ]
            .into_iter()
            .chain(batch.iter().map(String::as_str))
            .collect();
            let existing = self
                .git
                .workspace_command_bound(&subject.source.root, &args, binding, deadline)
                .await?;
            if existing.code != 0 {
                return Err(invalid());
            }
            for entry in std::str::from_utf8(&existing.stdout)
                .map_err(|_| invalid())?
                .lines()
            {
                let (name, value) = entry.split_once('\t').ok_or_else(invalid)?;
                let oid = name
                    .strip_prefix(RETIREMENT_REF_PREFIX)
                    .ok_or_else(invalid)?;
                let (target, symbolic) = value.split_once('\t').ok_or_else(invalid)?;
                if target != oid || !symbolic.is_empty() || !commits.contains(oid) {
                    return Err(invalid());
                }
                verified.insert(oid.to_owned());
            }
        }
        // One transaction handles retries and refuses collisions without
        // replacing any ref. A successful exit proves all pins were installed.
        let mut input = String::new();
        for oid in &commits {
            let action = if verified.contains(oid.as_str()) {
                "verify"
            } else {
                "create"
            };
            writeln!(
                input,
                "option no-deref\n{action} {RETIREMENT_REF_PREFIX}{oid} {oid}"
            )
            .expect("writing to a String is infallible");
        }
        let command = self
            .git
            .prepare_workspace_command(
                &subject.source.root,
                &["-c", "core.fsync=reference", "update-ref", "--stdin"],
                binding,
                deadline,
            )
            .await?;
        Ok(WorktreeRetirement {
            command,
            input,
            new_refs: commits
                .difference(&verified)
                .map(|oid| (format!("{RETIREMENT_REF_PREFIX}{oid}"), oid.clone()))
                .collect(),
            commits,
        })
    }

    pub(crate) async fn confirm_retired_history(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        commits: &BTreeSet<String>,
        deadline: Instant,
    ) -> Result<()> {
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
        if Self::retirement_commits(&subject, expected_tip)? != *commits {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree HEAD reflog changed during retirement",
            ));
        }
        Ok(())
    }

    fn retirement_commits(subject: &Subject, expected_tip: &str) -> Result<BTreeSet<String>> {
        if subject.head != expected_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved during retirement",
            ));
        }
        let mut commits = cleanup_head_reflog(&subject.target)?;
        commits.insert(subject.head.clone());
        Ok(commits)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized worktree removal command for both modes."
    )]
    async fn prepare_remove_inner(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        covered: Option<&WipCoverage<'_>>,
        deadline: Instant,
    ) -> Result<Command> {
        if preparation.phase != WorkspacePhase::Removing {
            return Err(problem(
                ErrorCode::BadState,
                "workspace remove requires its removing marker",
            ));
        }
        self.prepare_remove_checked(preparation, verified_tip, covered, deadline)
            .await
    }

    pub(crate) async fn require_stopped_worktree_retirement<Fut>(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
        prove: impl FnOnce(GitProbe, PathBuf, Option<String>) -> Fut,
    ) -> Result<()>
    where
        Fut: std::future::Future<Output = Result<()>>,
    {
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        let subject = &cleanup.subject;
        let private_refs = self
            .read(
                &subject.target.root,
                &[
                    "for-each-ref",
                    "--count=1",
                    "--format=%(refname)",
                    "refs/worktree/",
                    "refs/bisect/",
                    "refs/rewritten/",
                ],
                Some(deadline),
            )
            .await?;
        if !private_refs.is_empty() {
            return Err(problem(
                ErrorCode::Busy,
                "the checkout contains worktree-private Git refs",
            ));
        }
        prove(
            self.git.clone(),
            subject.source.common_dir.clone(),
            subject.branch.clone(),
        )
        .await?;
        self.confirm_subject_mode(preparation, subject, Some(deadline), true)
            .await
    }

    pub(crate) async fn require_early_reclaim_merge<Fut>(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
        prove: impl FnOnce(GitProbe, PathBuf) -> Fut,
    ) -> Result<()>
    where
        Fut: std::future::Future<Output = Result<()>>,
    {
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
        if subject.head != expected_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved before remote merge proof",
            ));
        }
        prove(self.git.clone(), subject.source.common_dir.clone()).await?;
        self.confirm_subject_mode(preparation, &subject, Some(deadline), true)
            .await
    }

    pub(crate) async fn early_reclaim_archive_matches(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<bool> {
        let source = self.source(preparation, Some(deadline)).await?;
        let archive_ref = format!("refs/eliot/archive/{}", preparation.requested_branch);
        let output = self
            .git
            .workspace_command_bound(
                &source.root,
                &[
                    "for-each-ref",
                    "--format=%(refname)%00%(objectname)%00%(symref)",
                    &archive_ref,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::BranchReadFailed,
                "worktree archive ref is unreadable",
            ));
        }
        for line in output.stdout.split(|byte| *byte == b'\n') {
            let mut fields = line
                .strip_suffix(b"\r")
                .unwrap_or(line)
                .split(|byte| *byte == 0);
            if fields.next() == Some(archive_ref.as_bytes()) {
                if fields.next() == Some(expected_tip.as_bytes()) && fields.next() == Some(b"") {
                    return Ok(true);
                }
                return Err(problem(
                    ErrorCode::ArchiveCollision,
                    "worktree archive ref already identifies different work",
                ));
            }
        }
        Ok(false)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Workspace Git prepares the fenced archive ref write."
    )]
    pub(crate) async fn prepare_early_reclaim_archive(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        let source = self.source(preparation, Some(deadline)).await?;
        let archive_ref = format!("refs/eliot/archive/{}", preparation.requested_branch);
        self.git
            .prepare_workspace_command(
                &source.root,
                &[
                    "update-ref",
                    "--no-deref",
                    &archive_ref,
                    expected_tip,
                    &"0".repeat(expected_tip.len()),
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await
    }

    /// Prove against an independent branch ref in the frozen source, without
    /// fetching or changing any refs. Recheck both object IDs after ancestry.
    pub(crate) async fn require_automatic_removal_merge(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        let source = self.source(preparation, Some(deadline)).await?;
        let candidate = branch_ref(&preparation.requested_branch);
        let unproven = || {
            problem(
                ErrorCode::MergeProofUnavailable,
                "local merge proof is unavailable",
            )
        };
        if !is_git_oid(expected_tip)
            || source
                .common_dir
                .join("info/grafts")
                .try_exists()
                .map_err(|_| unproven())?
        {
            return Err(unproven());
        }

        let base_name = if let Some(base) = preparation
            .base_ref
            .as_deref()
            .filter(|base| *base != "HEAD" && !is_git_oid(base))
        {
            self.read_line(
                &source.root,
                &[
                    "rev-parse",
                    "--symbolic-full-name",
                    "--verify",
                    "--end-of-options",
                    base,
                ],
                Some(deadline),
            )
            .await
        } else {
            self.read_line(
                &source.root,
                &["symbolic-ref", "--quiet", "HEAD"],
                Some(deadline),
            )
            .await
        }
        .map_err(|_| unproven())?;
        if base_name == candidate
            || !["refs/heads/", "refs/remotes/"]
                .iter()
                .any(|prefix| base_name.starts_with(prefix))
        {
            return Err(unproven());
        }
        let read_oid = async |reference: &str| {
            self.read_line(
                &source.root,
                &["rev-parse", "--verify", "--end-of-options", reference],
                Some(deadline),
            )
            .await
        };
        let base = read_oid(&base_name).await?;
        if !is_git_oid(&base) {
            return Err(unproven());
        }
        let result = self
            .git
            .workspace_command(
                &source.root,
                &["merge-base", "--is-ancestor", expected_tip, &base],
                deadline,
            )
            .await?;
        if read_oid(&candidate).await? != expected_tip || read_oid(&base_name).await? != base {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree or base ref moved during merge proof",
            ));
        }
        match result.code {
            0 => Ok(()),
            1 => Err(problem(
                ErrorCode::Unmerged,
                "managed branch has commits outside its local base",
            )),
            _ => Err(unproven()),
        }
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

    /// Non-force worktree removal command for an offline private stand whose
    /// daemon lock is held exclusively by cleanup.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command for stand cleanup."
    )]
    pub(crate) async fn prepare_stand_worktree_remove(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_checked(preparation, verified_tip, None, deadline)
            .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command."
    )]
    async fn prepare_remove_checked(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        covered: Option<&WipCoverage<'_>>,
        deadline: Instant,
    ) -> Result<Command> {
        let subject = self.subject(preparation, Some(deadline)).await?;
        if subject.head != verified_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved before removal",
            ));
        }
        match covered {
            None => self.require_clean(&subject, deadline).await?,
            Some(coverage) => {
                self.require_tracked_covered_by_wip(&subject, coverage, None, deadline)
                    .await?;
                self.require_no_ignored_files(&subject.target.root, deadline)
                    .await?;
            }
        }
        self.confirm_subject(preparation, &subject, Some(deadline))
            .await?;
        self.prepare_remove_command(&subject, covered.is_some(), deadline)
            .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builds a Git worktree removal command after exact checkout verification."
    )]
    async fn prepare_remove_command(
        &self,
        subject: &Subject,
        force: bool,
        deadline: Instant,
    ) -> Result<Command> {
        let target = git_path_argument(&subject.target.root)?;
        let mut argv = vec!["worktree", "remove"];
        if force {
            argv.push("--force");
        }
        argv.extend(["--", &target]);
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

    /// Owner readback of a legacy removal that never dispatched Git.
    pub(crate) async fn verify_absent_removal(
        &self,
        preparation: &WorkspacePreparation,
        artifact: Option<&ArtifactView>,
    ) -> Result<WorkspaceRemovalOutcome> {
        let path = Path::new(&preparation.worktree_path);
        let Some(parent) = observe_worktree_absence(path)? else {
            return Err(problem(
                ErrorCode::BadState,
                "the managed worktree directory exists",
            ));
        };
        let admin = AbsentWorktreeAdmin::observe(preparation, artifact)?;
        confirm_worktree_absence_after_grace(path, &parent, None).await?;
        let outcome = self
            .inspect_removed(preparation, RemovalBranch::Absent)
            .await?;
        confirm_worktree_absence(path, &parent)?;
        admin.confirm()?;
        Ok(outcome)
    }

    /// Read back the exact outcome of a removal for which the ledger proves
    /// no Git write was dispatched. A stale registration supplies no proof.
    pub(crate) async fn reconcile_unwritten_removal(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        artifact: Option<&ArtifactView>,
    ) -> Result<Option<eliot_store::RemovalEvidence>> {
        let path = Path::new(&preparation.worktree_path);
        if let Some(parent) = observe_worktree_absence(path)? {
            let admin = AbsentWorktreeAdmin::observe(preparation, artifact)?;
            confirm_worktree_absence_after_grace(path, &parent, None).await?;
            let outcome = self
                .inspect_removed(preparation, RemovalBranch::Observed(expected_tip))
                .await?;
            confirm_worktree_absence(path, &parent)?;
            admin.confirm()?;
            return Ok(Some(eliot_store::RemovalEvidence::Absent(outcome)));
        }
        let repository = self.repository(&preparation.worktree_path, None).await?;
        verify_source_common_dir(&repository, preparation)?;
        let entries = self.entries(&repository.root, None).await?;
        let mut matches = entries
            .iter()
            .filter(|entry| git_path_matches(&entry.path, path));
        let branch = branch_ref(&preparation.requested_branch);
        let intact = matches.next().is_some_and(|entry| {
            !entry.incomplete
                && !entry.prunable
                && entry.head.is_some()
                && entry.branch.as_deref() == Some(branch.as_str())
        }) && matches.next().is_none();
        Ok(intact.then_some(eliot_store::RemovalEvidence::Present))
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
        if self
            .entries(&source.root, None)
            .await?
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
        {
            return Err(problem(
                ErrorCode::Unknown,
                "workspace removal is incomplete; no repair or replay was attempted",
            ));
        }
        let branch_tip = self
            .branch_oid(&source.root, &preparation.requested_branch, None)
            .await?;
        let branch_matches = match branch {
            RemovalBranch::Retained => branch_tip.is_some(),
            RemovalBranch::At(tip) => branch_tip.as_deref() == Some(tip),
            RemovalBranch::Absent => branch_tip.is_none(),
            RemovalBranch::Observed(expected) => branch_tip
                .as_deref()
                .is_none_or(|tip| expected.is_none_or(|expected| expected == tip)),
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
            directory_absent_before_remove: matches!(
                branch,
                RemovalBranch::Absent | RemovalBranch::Observed(_)
            ),
            branch_absent_before_remove: branch_tip.is_none()
                && matches!(branch, RemovalBranch::Absent | RemovalBranch::Observed(_)),
        })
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

#[cfg(all(test, windows))]
mod absent_admin_tests {
    use super::*;

    fn git(root: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git").current_dir(root).args(args).output().unwrap();
        assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    #[tokio::test]
    async fn worktree_absence_requires_physical_admin_removal() {
        let root = std::env::temp_dir().join(format!("swarm-absent-admin-{}", ulid::Ulid::generate()));
        fs::create_dir_all(root.join("repo")).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let repo = root.join("repo");
        git(&repo, &["init", "--template="]);
        git(&repo, &["-c", "user.name=Swarm Test", "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-m", "base"]);
        git(&repo, &["worktree", "add", "-b", "target-test", "../target"]);
        git(&repo, &["worktree", "add", "-b", "sibling-test", "../sibling"]);
        let target = root.join("target");
        let sibling = root.join("sibling");
        let common = repo.join(".git");
        let admin = common.join("worktrees").join("target");
        let tip = git(&target, &["rev-parse", "HEAD"]);
        let sibling_tip = git(&sibling, &["rev-parse", "HEAD"]);
        let work = WorkspacePreparation {
            agent: "fixture".into(), target_generation: 1, start_command_id: "start".into(),
            project: "fixture".into(), repo_path: path_text(&repo).unwrap(),
            repo_common_dir: path_text(&common).unwrap(), requested_branch: "target-test".into(),
            base_ref: None, base_oid: tip.clone(), worktree_path: path_text(&target).unwrap(),
            frozen_setup: Vec::new(), phase: WorkspacePhase::Ready, setup_index: 0,
            outcome: None, updated_at: 0,
        };
        let binding = ArtifactView {
            id: "fixture-artifact".into(), agent: work.agent.clone(), generation: 1,
            project: work.project.clone(), tree: Vec::new(), path: work.worktree_path.clone(),
            kind: ArtifactKind::Worktree, purpose: "fixture".into(),
            identity: worktree_directory_identity(&work).unwrap(), created_at: 0,
            expires_at: None, state: "live".into(), reconciliation: None,
            git: Some(CleanupGitBinding {
                repo: work.repo_path.clone(), common: work.repo_common_dir.clone(),
                branch: work.requested_branch.clone(), worktree: work.worktree_path.clone(),
                admin: path_text(&admin).unwrap(),
                admin_identity: Directory::open(&admin).unwrap().creation_identity().unwrap(),
                planned_tip: None,
            }),
        };
        let listed = |branch: &str| git(&repo, &["worktree", "list", "--porcelain"])
            .lines().any(|line| line == format!("branch refs/heads/{branch}"));
        assert!(listed("target-test"));
        fs::rename(&target, root.join("target-detached")).unwrap();
        fs::rename(admin.join("gitdir"), admin.join("gitdir-damaged")).unwrap();
        assert!(!listed("target-test"));
        assert!(listed("sibling-test"));
        let Err(error) = WorkspaceGit::new().unwrap().verify_absent_removal(&work, Some(&binding)).await else {
            panic!("omitted worktree with surviving admin unexpectedly proved absent");
        };
        assert_eq!(error.code, ErrorCode::CustodyUnproven);
        assert_eq!(error.message.as_str(), "saved Git worktree admin entry still exists");
        assert!(admin.join("gitdir-damaged").is_file());
        assert_eq!(git(&repo, &["rev-parse", "refs/heads/target-test"]), tip);
        assert_eq!(git(&sibling, &["rev-parse", "HEAD"]), sibling_tip);
        assert!(listed("sibling-test"));
        fs::rename(root.join("target-detached"), &target).unwrap();
        fs::rename(admin.join("gitdir-damaged"), admin.join("gitdir")).unwrap();
        assert!(listed("target-test"));
        git(&repo, &["worktree", "remove", "../target"]);
        assert!(!target.try_exists().unwrap() && !admin.try_exists().unwrap());
        assert!(!listed("target-test"));
        let proof = WorkspaceGit::new().unwrap()
            .reconcile_unwritten_removal(&work, Some(tip.as_str()), Some(&binding))
            .await.unwrap();
        let Some(eliot_store::RemovalEvidence::Absent(WorkspaceRemovalOutcome::Removed {
            repo_common_dir, worktree_path, branch, branch_retained,
            directory_absent_before_remove, branch_absent_before_remove,
        })) = proof else { panic!("missing exact positive removal evidence"); };
        assert!(git_path_matches(Path::new(&repo_common_dir), &common));
        assert!(git_path_matches(Path::new(&worktree_path), &target));
        assert_eq!(branch, work.requested_branch);
        assert!(branch_retained && directory_absent_before_remove && !branch_absent_before_remove);
        assert_eq!(git(&repo, &["rev-parse", "refs/heads/target-test"]), tip);
        assert_eq!(git(&sibling, &["rev-parse", "HEAD"]), sibling_tip);
        assert!(listed("sibling-test"));
        println!("stock Git removal verified: target and admin absent, exact branch and sibling retained");
        fs::remove_dir_all(root).unwrap();
    }
}

//! Freeze, prepare, verify, and roll back worktree creation.

use super::repository::{
    READ_TIME, Repository, Subject, WorkspaceGit, absent, branch_ref, destination_path,
    git_path_matches, line, path_text, problem, require_absent, separate_target,
};
use crate::git_monitor::{GitBinding, git_path_argument};
use eliot_core::api::{is_git_oid, validate_integration_branch};
use eliot_core::{
    Error, ErrorCode, Result, WorkspaceCreationOutcome, WorkspacePhase, WorkspacePreparation,
};
#[cfg(windows)]
use std::fs;
use std::path::Path;
#[expect(
    clippy::disallowed_types,
    reason = "Workspace Git prepares native commands for authorized worktree effects."
)]
use tokio::process::Command;
use tokio::time::Instant;

#[derive(Clone, Debug)]
pub(crate) struct FrozenWorkspaceGit {
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_oid: String,
    pub worktree_path: String,
}

impl WorkspaceGit {
    pub(crate) async fn freeze(
        &self,
        repo_path: &str,
        branch: &str,
        base_ref: Option<&str>,
        base_repo_path: Option<&str>,
        target: &str,
        require_parent_ancestry: bool,
    ) -> Result<FrozenWorkspaceGit> {
        let deadline = Instant::now() + READ_TIME;
        let source_is_parent_workspace = require_parent_ancestry && base_repo_path.is_none();
        let source = self
            .workspace_repository(repo_path, !source_is_parent_workspace, deadline)
            .await?;
        let base_source = match base_repo_path {
            Some(path) => {
                let base = self
                    .workspace_repository(path, !require_parent_ancestry, deadline)
                    .await?;
                if !git_path_matches(&base.common_dir, &source.common_dir) {
                    return Err(problem(
                        ErrorCode::SourceIntegrity,
                        "workspace base repository differs from project checkout",
                    ));
                }
                Some(base)
            }
            None => None,
        };
        if require_parent_ancestry {
            validate_integration_branch(branch)?;
        }
        self.validate_branch(&source.root, branch, deadline).await?;
        self.require_branch_namespace_free(&source.root, branch, deadline)
            .await?;
        let destination = destination_path(target)?;
        separate_target(&source, &destination)?;
        require_absent(&destination)?;
        if self
            .branch_oid(&source.root, branch, deadline)
            .await?
            .is_some()
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch must be unused",
            ));
        }
        let entries = self.entries(&source.root, deadline).await?;
        let full_ref = branch_ref(branch);
        if entries.iter().any(|entry| {
            entry.path == destination || entry.branch.as_deref() == Some(full_ref.as_str())
        }) {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace path or branch is already registered",
            ));
        }
        let base_root = base_source.as_ref().map_or(&source.root, |repo| &repo.root);
        let base_oid = if require_parent_ancestry {
            self.child_base_oid(base_root, base_ref, deadline).await?
        } else {
            self.worktree_commit(base_root, base_ref.unwrap_or("HEAD"), deadline)
                .await?
        };
        let verified = self
            .workspace_repository(repo_path, !source_is_parent_workspace, deadline)
            .await?;
        if !source.same_identity(&verified) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "source repository identity changed during freeze",
            ));
        }
        if let (Some(base), Some(base_path)) = (base_source.as_ref(), base_repo_path) {
            let verified_base = self
                .workspace_repository(base_path, !require_parent_ancestry, deadline)
                .await?;
            if !base.same_identity(&verified_base) {
                return Err(problem(
                    ErrorCode::SourceIntegrity,
                    "base workspace identity changed during freeze",
                ));
            }
        }
        Ok(FrozenWorkspaceGit {
            repo_path: path_text(&source.root)?,
            repo_common_dir: path_text(&source.common_dir)?,
            requested_branch: branch.to_owned(),
            base_oid,
            worktree_path: path_text(&destination)?,
        })
    }

    async fn worktree_commit(
        &self,
        root: &Path,
        reference: &str,
        deadline: Instant,
    ) -> Result<String> {
        if reference.is_empty() || reference.contains('\0') {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace base reference is empty or malformed",
            ));
        }
        let commit = format!("{reference}^{{commit}}");
        let base_oid = self
            .read_line(
                root,
                &["rev-parse", "--verify", "--end-of-options", &commit],
                deadline,
            )
            .await?;
        if !is_git_oid(&base_oid) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "resolved workspace base is not a full commit id",
            ));
        }
        Ok(base_oid)
    }

    async fn child_base_oid(
        &self,
        root: &Path,
        base_ref: Option<&str>,
        deadline: Instant,
    ) -> Result<String> {
        let head = self
            .git
            .workspace_command(root, &["symbolic-ref", "--quiet", "HEAD"], deadline)
            .await?;
        if head.code == 1 {
            return Err(problem(
                ErrorCode::NotAllowed,
                "parent workspace has a detached HEAD",
            ));
        }
        if head.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "parent workspace branch cannot be read",
            ));
        }
        let branch = line(&head.stdout)?;
        if !branch.starts_with("refs/heads/") {
            return Err(problem(
                ErrorCode::NotAllowed,
                "parent workspace HEAD must name a local branch",
            ));
        }
        let tip = self.worktree_commit(root, &branch, deadline).await?;
        let Some(reference) = base_ref else {
            return Ok(tip);
        };
        let base = self.worktree_commit(root, reference, deadline).await?;
        if base == tip {
            return Ok(base);
        }
        let ancestry = self
            .git
            .workspace_command(
                root,
                &["merge-base", "--is-ancestor", &base, &tip],
                deadline,
            )
            .await?;
        match ancestry.code {
            0 => Ok(base),
            1 => Err(problem(
                ErrorCode::NotAllowed,
                "child worktree base is outside the parent's current branch history",
            )),
            _ => Err(problem(
                ErrorCode::Unavailable,
                "child worktree base ancestry could not be verified",
            )),
        }
    }

    /// A requested branch must not collide with the branch namespace: an
    /// existing branch `atlas/a1` blocks `atlas/a1/work` (Git cannot create
    /// a ref under an existing ref), and an existing `atlas/a1/work` blocks
    /// a new `atlas/a1`. The conflict is refused before admission.
    async fn require_branch_namespace_free(
        &self,
        root: &Path,
        branch: &str,
        deadline: Instant,
    ) -> Result<()> {
        let mut prefix = String::new();
        for component in branch.split('/') {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(component);
            if prefix.len() == branch.len() {
                break;
            }
            if self.branch_oid(root, &prefix, deadline).await?.is_some() {
                return Err(problem(
                    ErrorCode::AlreadyExists,
                    "workspace branch conflicts with an existing branch",
                ));
            }
        }
        let pattern = format!("refs/heads/{branch}/");
        let output = self
            .git
            .workspace_command(
                root,
                &["for-each-ref", "--format=%(refname)", &pattern],
                deadline,
            )
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::Unknown,
                "branch namespace check did not complete",
            ));
        }
        if !output.stdout.is_empty() {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch conflicts with an existing branch namespace",
            ));
        }
        Ok(())
    }

    /// Requires the manager's durable `creating` intent. This never spawns the
    /// returned mutator and cannot repair/replay a partial previous creation.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the Git command for an admitted worktree creation."
    )]
    pub(crate) async fn prepare_create(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Command> {
        if preparation.phase != WorkspacePhase::Creating {
            return Err(problem(
                ErrorCode::BadState,
                "workspace create requires its creating marker",
            ));
        }
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        self.validate_branch(&source.root, &preparation.requested_branch, deadline)
            .await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        require_absent(&target)?;
        #[cfg(windows)]
        create_private_worktree_parents(&target)?;
        if self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
            .is_some()
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch already exists; inspect instead of replaying create",
            ));
        }
        let full_ref = branch_ref(&preparation.requested_branch);
        if self
            .entries(&source.root, deadline)
            .await?
            .iter()
            .any(|entry| entry.path == target || entry.branch.as_deref() == Some(full_ref.as_str()))
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace registration already exists; inspect instead of replaying create",
            ));
        }
        let commit = format!("{}^{{commit}}", preparation.base_oid);
        let actual = self
            .read_line(
                &source.root,
                &["rev-parse", "--verify", "--end-of-options", &commit],
                deadline,
            )
            .await?;
        if actual != preparation.base_oid {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "frozen base commit cannot be read exactly",
            ));
        }
        let target_text = git_path_argument(&target)?;
        let mut command = self
            .git
            .prepare_workspace_command(
                &source.root,
                &[
                    "-c",
                    "core.sparseCheckout=false",
                    "-c",
                    "index.sparse=false",
                    "-c",
                    "core.logAllRefUpdates=always",
                    "-c",
                    "worktree.useRelativePaths=false",
                    "worktree",
                    "add",
                    "--no-guess-remote",
                    "-b",
                    &preparation.requested_branch,
                    "--",
                    &target_text,
                    &preparation.base_oid,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await?;
        command.env("GIT_COMMITTER_NAME", creation_committer(preparation));
        command.env("GIT_COMMITTER_EMAIL", "worktree@eliot.invalid");
        Ok(command)
    }

    /// Git can leave its new branch after a failed checkout has removed its
    /// registration and directory. Authorize deletion only for our own ref.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares rollback of the branch left by a failed checkout."
    )]
    pub(crate) async fn prepare_failed_checkout_rollback(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<Command>> {
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let branch = branch_ref(&preparation.requested_branch);
        if !absent(&target)?
            || self
                .entries(&source.root, deadline)
                .await?
                .iter()
                .any(|entry| {
                    entry.path == target || entry.branch.as_deref() == Some(branch.as_str())
                })
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace path or Git registration remains",
            ));
        }
        let Some(branch_tip) = self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
        else {
            return Ok(None);
        };
        if branch_tip != preparation.base_oid {
            return Err(problem(
                ErrorCode::WorkspaceCommits,
                "remaining branch tip differs from the frozen base; preserving the branch",
            ));
        }
        if !self
            .creation_branch_is_owned(preparation, &source, deadline)
            .await?
        {
            return Err(problem(
                ErrorCode::WorkspaceBranchPreserved,
                "remaining branch does not match the launch's creation marker; preserving it",
            ));
        }
        self.git
            .prepare_workspace_command(
                &source.root,
                &[
                    "update-ref",
                    "--no-deref",
                    "-d",
                    &branch,
                    &preparation.base_oid,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await
            .map(Some)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares removal of a worktree created by the failed launch."
    )]
    pub(crate) async fn prepare_created_worktree_rollback(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<Command>> {
        if absent(&destination_path(&preparation.worktree_path)?)? {
            return Ok(None);
        }
        let deadline = Instant::now() + READ_TIME;
        let subject = self.subject(preparation, deadline).await?;
        if subject.head != preparation.base_oid {
            return Err(problem(
                ErrorCode::WorkspaceCommits,
                "created worktree contains commits beyond the frozen base; preserving it",
            ));
        }
        if !self
            .creation_branch_is_owned(preparation, &subject.source, deadline)
            .await?
        {
            return Err(problem(
                ErrorCode::WorkspaceBranchPreserved,
                "worktree branch does not match the launch's creation marker; preserving it",
            ));
        }
        self.require_created_clean(&subject, deadline).await?;
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        let target = git_path_argument(&subject.target.root)?;
        self.git
            .prepare_workspace_command_with_config_roots(
                &subject.source.root,
                &["worktree", "remove", "--", &target],
                GitBinding {
                    git_dir: &subject.source.git_dir,
                    common_dir: &subject.source.common_dir,
                },
                &[&subject.target.root],
                deadline,
            )
            .await
            .map(Some)
    }

    async fn creation_branch_is_owned(
        &self,
        preparation: &WorkspacePreparation,
        source: &Repository,
        deadline: Instant,
    ) -> Result<bool> {
        if self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
            .as_deref()
            != Some(preparation.base_oid.as_str())
        {
            return Ok(false);
        }
        let branch = branch_ref(&preparation.requested_branch);
        let provenance = self
            .read_line(
                &source.root,
                &["reflog", "show", "-n", "1", "--format=%gn;%ge;%H", &branch],
                deadline,
            )
            .await?;
        let expected = format!(
            "{};worktree@eliot.invalid;{}",
            creation_committer(preparation),
            preparation.base_oid,
        );
        Ok(provenance == expected)
    }

    /// Call only after the manager confirms the previous mutator is quiescent.
    pub(crate) async fn inspect(
        &self,
        preparation: &WorkspacePreparation,
    ) -> WorkspaceCreationOutcome {
        self.inspect_created(preparation)
            .await
            .unwrap_or_else(unknown_workspace_readback)
    }

    /// Identity-only readback for an already accepted workspace. Dirty files and
    /// legitimate branch advancement are allowed; this cannot prove initial
    /// creation/population or authorize setup replay. Prior mutators must be quiescent.
    pub(crate) async fn inspect_retained(
        &self,
        preparation: &WorkspacePreparation,
    ) -> WorkspaceCreationOutcome {
        let readback = async {
            let deadline = Instant::now() + READ_TIME;
            // A registry scan visits every sibling worktree. Bracket one full
            // registration check with two reads of this checkout's identity.
            // Creation and removal still check registration on both sides of IO.
            let (source, path) = self.checkout_paths(preparation, deadline).await?;
            let subject = self
                .linked_checkout(preparation, source, &path, deadline, false)
                .await?;
            self.confirm_subject(preparation, &subject, deadline)
                .await?;
            Ok::<_, Error>(WorkspaceCreationOutcome::Verified {
                repo_path: path_text(&subject.source.root)?,
                repo_common_dir: path_text(&subject.source.common_dir)?,
                worktree_path: path_text(&subject.target.root)?,
                branch: preparation.requested_branch.clone(),
                head: subject.head,
                worktree_identity: None,
                branch_drift: None,
            })
        }
        .await;
        readback.unwrap_or_else(unknown_workspace_readback)
    }

    pub(crate) async fn creation_is_absent(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let branch = branch_ref(&preparation.requested_branch);
        let entries = self.entries(&source.root, deadline).await?;
        Ok(!entries
            .iter()
            .any(|entry| entry.path == target || entry.branch.as_deref() == Some(branch.as_str()))
            && absent(&target)?
            && self
                .branch_oid(&source.root, &preparation.requested_branch, deadline)
                .await?
                .is_none())
    }

    async fn inspect_created(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<WorkspaceCreationOutcome> {
        let deadline = Instant::now() + READ_TIME;
        if self.creation_is_absent(preparation).await? {
            return Ok(WorkspaceCreationOutcome::Failed {
                code: "not_created".to_owned(),
                message: "no workspace path, branch, or registration exists".to_owned(),
                failure_where: Some("store.dispatch.workspace_gate".to_owned()),
                origin: Some(eliot_core::FailureOrigin::Swarm),
                origin_evidence: Some(
                    "managed workspace preparation gate found no subject".to_owned(),
                ),
            });
        }
        let subject = self.subject(preparation, deadline).await?;
        if subject.head != preparation.base_oid {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "created workspace HEAD differs from the frozen base",
            ));
        }
        self.require_created_clean(&subject, deadline).await?;
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        Ok(WorkspaceCreationOutcome::Verified {
            repo_path: path_text(&subject.source.root)?,
            repo_common_dir: path_text(&subject.source.common_dir)?,
            worktree_path: path_text(&subject.target.root)?,
            branch: preparation.requested_branch.clone(),
            head: subject.head,
            worktree_identity: None,
            branch_drift: None,
        })
    }

    async fn require_created_clean(&self, subject: &Subject, deadline: Instant) -> Result<()> {
        let status = self
            .read(
                &subject.target.root,
                &[
                    "status",
                    "--porcelain=v2",
                    "--untracked-files=all",
                    "--ignored=matching",
                    "--ignore-submodules=none",
                    "-z",
                ],
                deadline,
            )
            .await?;
        if !status.is_empty() {
            return Err(problem(
                ErrorCode::Dirty,
                "created workspace has tracked, untracked, or ignored changes",
            ));
        }
        Ok(())
    }
}

pub(super) fn unknown_workspace_readback(error: Error) -> WorkspaceCreationOutcome {
    let origin = error.origin_or_unknown();
    WorkspaceCreationOutcome::Unknown {
        code: error.code.as_str().to_owned(),
        message: *error.message,
        failure_where: Some(
            error
                .failure_where
                .map(String::from)
                .unwrap_or_else(|| "store.dispatch.workspace_gate".to_owned()),
        ),
        origin: Some(origin),
        origin_evidence: error.origin_evidence.map(String::from),
    }
}

fn creation_committer(preparation: &WorkspacePreparation) -> String {
    format!("Eliot workspace {}", preparation.start_command_id)
}

/// Pre-create the daemon-owned `worktrees/` and `worktrees/<project>/`
/// parents with the protected DACL so `git worktree add` inherits only safe
/// entries. Only these two managed levels are claimed, never anything above
/// them. Existing parents stay the timer's repair job.
#[cfg(windows)]
fn create_private_worktree_parents(target: &Path) -> Result<()> {
    let project = target
        .parent()
        .ok_or_else(|| problem(ErrorCode::Invalid, "managed worktree has no parent"))?;
    let root = project
        .parent()
        .ok_or_else(|| problem(ErrorCode::Invalid, "managed worktree has no project parent"))?;
    if root.file_name().and_then(|name| name.to_str()) != Some("worktrees") {
        return Err(problem(
            ErrorCode::Invalid,
            "managed worktree is outside the managed worktree root",
        ));
    }
    for parent in [root, project] {
        match fs::symlink_metadata(parent) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // A raced creation reports success without adoption; the
                // checks above own admission.
                if let Err(error) = crate::platform::windows::create_private_directory(parent) {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        &format!("managed worktree parent cannot be created: {error}"),
                    ));
                }
            }
            Err(_) => {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "managed worktree parent cannot be inspected",
                ));
            }
        }
    }
    Ok(())
}

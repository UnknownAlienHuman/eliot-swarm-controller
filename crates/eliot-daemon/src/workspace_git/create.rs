//! Resolve the requested base and prepare an ordinary git worktree add.

use super::repository::{
    Subject, WorkspaceGit, branch_ref, destination_path, git_path_matches, line, path_text,
    problem, require_absent, separate_target,
};
use crate::git_monitor::{GitBinding, git_path_argument};
use eliot_core::api::{is_git_oid, validate_integration_branch};
use eliot_core::{ErrorCode, Result, WorkspacePreparation};
#[cfg(windows)]
use std::fs;
use std::path::Path;
#[expect(
    clippy::disallowed_types,
    reason = "Workspace Git prepares native commands for authorized worktree effects."
)]
use tokio::process::Command;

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
        let source_is_parent_workspace = require_parent_ancestry && base_repo_path.is_none();
        let source = self
            .workspace_repository(repo_path, !source_is_parent_workspace, None)
            .await?;
        let base_source = match base_repo_path {
            Some(path) => {
                let base = self
                    .workspace_repository(path, !require_parent_ancestry, None)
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
        self.validate_branch(&source.root, branch).await?;
        let destination = destination_path(target)?;
        separate_target(&source, &destination)?;
        require_absent(&destination)?;
        if self.branch_oid(&source.root, branch, None).await?.is_some() {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch must be unused",
            ));
        }
        let entries = self.entries(&source.root, None).await?;
        let full_ref = branch_ref(branch);
        if entries.iter().any(|entry| {
            git_path_matches(&entry.path, &destination)
                || entry.branch.as_deref() == Some(full_ref.as_str())
        }) {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace path or branch is already registered",
            ));
        }
        let base_root = base_source.as_ref().map_or(&source.root, |repo| &repo.root);
        let base_oid = if require_parent_ancestry {
            self.child_base_oid(base_root, base_ref).await?
        } else {
            self.worktree_commit(base_root, base_ref.unwrap_or("HEAD"))
                .await?
        };
        Ok(FrozenWorkspaceGit {
            repo_path: path_text(&source.root)?,
            repo_common_dir: path_text(&source.common_dir)?,
            requested_branch: branch.to_owned(),
            base_oid,
            worktree_path: path_text(&destination)?,
        })
    }

    async fn worktree_commit(&self, root: &Path, reference: &str) -> Result<String> {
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
                None,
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

    async fn child_base_oid(&self, root: &Path, base_ref: Option<&str>) -> Result<String> {
        let head = self
            .git
            .workspace_command(root, &["symbolic-ref", "--quiet", "HEAD"], None)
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
        let tip = self.worktree_commit(root, &branch).await?;
        let Some(reference) = base_ref else {
            return Ok(tip);
        };
        let base = self.worktree_commit(root, reference).await?;
        if base == tip {
            return Ok(base);
        }
        let ancestry = self
            .git
            .workspace_command(root, &["merge-base", "--is-ancestor", &base, &tip], None)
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

    #[expect(
        clippy::disallowed_types,
        reason = "Hand the Git command to the process owner"
    )]
    pub(crate) async fn prepare_create(
        &self,
        p: &WorkspacePreparation,
        existing: bool,
    ) -> Result<Command> {
        let source = self.source(p, None).await?;
        let target = destination_path(&p.worktree_path)?;
        separate_target(&source, &target)?;
        require_absent(&target)?;
        #[cfg(windows)]
        create_private_worktree_parents(&target)?;
        let path = git_path_argument(&target)?;
        let branch = p.requested_branch.as_str();
        let args = if existing {
            // A missing checkout may still have a prunable registration.
            self.read(&source.root, &["worktree", "prune", "--expire=now"], None)
                .await?;
            vec!["worktree", "add", "--", &path, branch]
        } else {
            vec!["worktree", "add", "-b", branch, "--", &path, &p.base_oid]
        };
        self.git
            .prepare_workspace_command(
                &source.root,
                &args,
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                None,
            )
            .await
    }

    // Git leaves "locked initializing" and an unfinished index if it dies
    // during checkout. Finish populating the new tree before the first start.
    pub(crate) async fn finish_add(&self, p: &WorkspacePreparation) -> Result<String> {
        let checkout = self.checkout(p, None).await?;
        self.finish_initializing(p, &checkout).await?;
        Ok(checkout.head)
    }

    pub(super) async fn finish_initializing(
        &self,
        p: &WorkspacePreparation,
        checkout: &Subject,
    ) -> Result<()> {
        if checkout.initializing {
            let target = &checkout.target;
            if checkout.branch.as_deref() != Some(&branch_ref(&p.requested_branch)) {
                return Err(problem(
                    ErrorCode::IdentityChanged,
                    "Interrupted checkout changed branch",
                ));
            }
            if !target.git_dir.join("index").exists() {
                let lock = target.git_dir.join("index.lock");
                if lock.exists() {
                    std::fs::remove_file(lock)
                        .map_err(|_| problem(ErrorCode::Busy, "Unfinished Git index is busy"))?;
                }
                self.read(&target.root, &["read-tree", "--reset", "-u", "HEAD"], None)
                    .await?;
            }
            self.read(&target.root, &["worktree", "unlock", "."], None)
                .await?;
        }
        Ok(())
    }
}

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

//! Leave the branch in Git. Never recursively delete a checkout by path.
use super::repository::{WorkspaceGit, absent, branch_ref, destination_path, path_text, problem};
use crate::git_monitor::{GitBinding, git_path_argument};
use eliot_core::{ErrorCode, Result, WorkspacePreparation};
use std::path::Path;
#[expect(
    clippy::disallowed_types,
    reason = "Git commands are run by the workspace manager"
)]
use tokio::process::Command;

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

pub(crate) fn frozen_worktree_repository_absent(workspace: &WorkspacePreparation) -> Result<bool> {
    Ok(absent(Path::new(&workspace.repo_path))? && absent(Path::new(&workspace.repo_common_dir))?)
}

impl WorkspaceGit {
    pub(crate) async fn save_changes(&self, p: &WorkspacePreparation) -> Result<()> {
        let checkout = self.subject(p, None).await?;
        self.finish_initializing(p, &checkout).await?;
        let root = &checkout.target.root;
        let status = self
            .git
            .probe_cleanup(&p.worktree_path, &checkout.head, crate::common::now_ms())
            .await?;
        if !status.complete {
            return Err(problem(ErrorCode::Dirty, "Cannot inspect worktree changes"));
        }
        if status.dirty.is_empty()
            && self
                .read(
                    root,
                    &[
                        "ls-files",
                        "--others",
                        "--exclude-standard",
                        "--directory",
                        "-z",
                    ],
                    None,
                )
                .await?
                .is_empty()
        {
            return Ok(());
        }
        if checkout.branch.is_none() {
            return Err(problem(
                ErrorCode::Dirty,
                "Commit detached changes to a branch before cleanup",
            ));
        }
        // Save the index first: a staged version may no longer be on disk.
        let mut head = checkout.head;
        for stage_files in [false, true] {
            if stage_files {
                self.read(root, &["add", "-A"], None).await?;
            }
            let tree = self.read_line(root, &["write-tree"], None).await?;
            if tree
                == self
                    .read_line(root, &["rev-parse", "HEAD^{tree}"], None)
                    .await?
            {
                continue;
            }
            let commit = self
                .read_line(
                    root,
                    &[
                        "-c",
                        "user.name=Eliot Swarm",
                        "-c",
                        "user.email=eliot@localhost",
                        "commit-tree",
                        &tree,
                        "-p",
                        &head,
                        "--no-gpg-sign",
                        "-m",
                        "Preserve work before worktree cleanup",
                    ],
                    None,
                )
                .await?;
            self.read(
                root,
                &[
                    "update-ref",
                    "--no-deref",
                    &branch_ref(&p.requested_branch),
                    &commit,
                    &head,
                ],
                None,
            )
            .await?;
            head = commit;
        }
        Ok(())
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Return Git command for monitored execution"
    )]
    pub(crate) async fn prepare_remove(
        &self,
        p: &WorkspacePreparation,
        force: bool,
    ) -> Result<Command> {
        let source = self.source(p, None).await?;
        let path = Path::new(&p.worktree_path);
        #[cfg(windows)]
        {
            let path = path.to_owned();
            tokio::task::spawn_blocking(move || check_open_files(&path))
                .await
                .map_err(|_| problem(ErrorCode::Busy, "Worktree file check was interrupted"))??;
        }
        let target = git_path_argument(path)?;
        let mut args = vec!["worktree", "remove"];
        if force {
            args.push("--force");
        }
        args.extend(["--", &target]);
        self.git
            .prepare_workspace_command_with_config_roots(
                &source.root,
                &args,
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                &[path],
                None,
            )
            .await
    }

    pub(crate) async fn prune(&self, p: &WorkspacePreparation) -> Result<bool> {
        let source = self.source(p, None).await?;
        self.read(&source.root, &["worktree", "prune", "--expire=now"], None)
            .await?;
        Ok(self
            .branch_oid(&source.root, &p.requested_branch, None)
            .await?
            .is_some())
    }

    pub(crate) async fn drop_new_branch(&self, p: &WorkspacePreparation) -> Result<()> {
        let source = self.source(p, None).await?;
        let branch = branch_ref(&p.requested_branch);
        if !self
            .entries(&source.root, None)
            .await?
            .iter()
            .any(|e| e.branch.as_ref() == Some(&branch))
        {
            self.read(
                &source.root,
                &["update-ref", "--no-deref", "-d", &branch, &p.base_oid],
                None,
            )
            .await?;
        }
        Ok(())
    }
}

// Git on Windows can unregister a checkout before failing to delete an
// open file or a directory used as a process's working directory.
#[cfg(windows)]
fn check_open_files(root: &Path) -> Result<()> {
    use std::{fs, os::windows::fs::OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    let busy = |error: std::io::Error| {
        problem(ErrorCode::Busy, &format!("Cannot remove worktree: {error}"))
    };
    let mut options = fs::OpenOptions::new();
    options
        .access_mode(DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS);
    options.open(root).map_err(busy)?;
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).map_err(busy)? {
            let entry = entry.map_err(busy)?;
            let path = entry.path();
            options.open(&path).map_err(busy)?;
            if entry.file_type().map_err(busy)?.is_dir() {
                dirs.push(path);
            }
        }
    }
    Ok(())
}

use super::repository::{Subject, WorkspaceGit, path_text, problem};
use crate::git_monitor::is_task_card;
use eliot_core::{ErrorCode, Result, WorkspacePreparation};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout_at};
const UNTRACKED_ARGS: &[&str] = &["ls-files", "--others", "--exclude-standard", "-z"];
const IGNORED_ARGS: &[&str] = &[
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "-z",
];

impl WorkspaceGit {
    /// Capture only work that belongs in the stopped writer's WIP. Use the
    /// same tag and index/HEAD checks as cleanup without removing anything.
    pub(crate) async fn task_wip_paths(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<(PathBuf, String, BTreeSet<String>)> {
        let subject = self.subject(preparation, Some(deadline)).await?;
        let mut state = self.git.scope_state(&preparation.worktree_path).await?;
        if state.root != subject.target.root || state.head.as_ref() != Some(&subject.head) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task WIP Workspace changed",
            ));
        }
        state.changed.retain(|path| !is_task_card(path.as_bytes()));
        self.confirm_subject(preparation, &subject, Some(deadline))
            .await?;
        Ok((state.root, subject.head, state.changed))
    }

    async fn require_tracked_clean(
        &self,
        subject: &Subject,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let path = path_text(&subject.target.root)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|value| i64::try_from(value.as_millis()).ok())
            .ok_or_else(|| {
                problem(
                    ErrorCode::Unavailable,
                    "scratch observation clock is unavailable",
                )
            })?;
        let probe = self.git.probe_cleanup(&path, &subject.head, now);
        let snapshot = match deadline {
            Some(at) => timeout_at(at, probe)
                .await
                .map_err(|_| problem(ErrorCode::Unavailable, "scratch Git coverage timed out"))??,
            None => probe.await?,
        };
        if !snapshot.complete
            || snapshot.head.as_deref() != Some(subject.head.as_str())
            || snapshot.branch.as_deref()
                != subject
                    .branch
                    .as_deref()
                    .and_then(|branch| branch.strip_prefix("refs/heads/"))
        {
            return Err(problem(
                ErrorCode::Unavailable,
                "scratch Git coverage is incomplete or changed identity",
            ));
        }
        if !snapshot.dirty.is_empty() {
            return Err(problem(
                ErrorCode::Dirty,
                &format!(
                    "worktree contains staged or unstaged tracked changes at {}; commit or stash them before retrying",
                    subject.target.root.display()
                ),
            ));
        }
        Ok(())
    }
    pub(super) async fn require_workspace_clean(
        &self,
        subject: &Subject,
        deadline: Option<Instant>,
        resume: bool,
    ) -> Result<()> {
        self.require_tracked_clean(subject, deadline).await?;
        if self
            .has_extra_files(&subject.target.root, deadline, resume)
            .await?
        {
            return Err(problem(
                ErrorCode::Dirty,
                "workspace contains untracked or ignored files after scratch cleanup",
            ));
        }
        Ok(())
    }

    async fn has_extra_files(
        &self,
        root: &Path,
        deadline: Option<Instant>,
        resume: bool,
    ) -> Result<bool> {
        for args in [UNTRACKED_ARGS, IGNORED_ARGS] {
            // Only presence matters. An ignored build directory does not need
            // a path record for every file to keep the checkout.
            let mut args = args.to_vec();
            args.extend(["--directory", "--no-empty-directory"]);
            let output = self.git.workspace_command(root, &args, deadline).await?;
            if output.code != 0 {
                return Err(problem(ErrorCode::Unavailable, "Git path listing failed"));
            }
            if output.stdout.split(|byte| *byte == 0).any(|path| {
                !path.is_empty() && !(resume && args.contains(&"--ignored") && path == b"target/")
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

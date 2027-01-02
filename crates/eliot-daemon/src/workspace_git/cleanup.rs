use super::repository::{WorkspaceGit, problem};
use crate::git_monitor::is_task_card;
use eliot_core::{ErrorCode, Result, WorkspacePreparation};
use std::{collections::BTreeSet, path::PathBuf};
use tokio::time::Instant;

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
        Ok((state.root, subject.head, state.changed))
    }
}

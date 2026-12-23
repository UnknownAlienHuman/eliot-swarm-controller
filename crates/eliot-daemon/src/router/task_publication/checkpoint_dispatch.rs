use super::{checkpoint::CheckpointProgress, *};
use eliot_core::Event;
use eliot_store::{TaskCheckpointInput, TaskCheckpointWatch};

pub(super) fn checkpoint_watch_task(event: &Event) -> Option<&str> {
    if event.source != "daemon" {
        return None;
    }
    let data = &event.data;
    let task = match event.kind.as_str() {
        "task.launch_applied"
        | "task.resumed"
        | "task.revision_acknowledged"
        | "task.stop_confirmed"
        | "task.stop_unknown" => data.pointer("/scope/task")?.as_str(),
        "task.custody_reaped" | "task.runtime_adopted" => data.pointer("/start/task")?.as_str(),
        "task.done_submitted"
        | "task.blocked_submitted"
        | "task.done"
        | "task.queued"
        | "task.cancelled"
        | "task.cancel_pending"
        | "task.edit_pending"
        | "task.edited"
        | "task.pause_pending"
        | "task.paused"
        | "task.owner_resumed"
        | "task.infra_fixed" => data["task_id"]
            .as_str()
            .or_else(|| data.pointer("/scope/task")?.as_str()),
        _ => None,
    }?;
    Ulid::from_string(task)
        .ok()
        .filter(|id| id.to_string() == task)
        .map(|_| task)
}

impl Router {
    pub(super) async fn checkpoint_binding(
        &self,
        task: String,
    ) -> Result<Option<TaskCheckpointWatch>> {
        self.read_snapshot(move |store| store.task_checkpoint_watch(&task))
            .await
    }

    pub(super) async fn admit_checkpoint_hint(
        &self,
        watch: TaskCheckpointWatch,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<String>> {
        if publication_stopping(shutdown) {
            return Ok(None);
        }
        let check = watch.clone();
        let Some(registration) = self
            .read_snapshot(move |store| {
                if store.task_checkpoint_watch(&check.runtime.task)?.as_ref() != Some(&check) {
                    return Ok(None);
                }
                if store.checkpoint_repository_busy(&check.common_dir)? {
                    return Err(Error::new(
                        ErrorCode::Busy,
                        "Checkpoint is queued behind repository publication",
                    )
                    .with_where("task.checkpoint.repository_slot"));
                }
                store.get_project_registration("owner", &check.project_id)
            })
            .await?
        else {
            return Ok(None);
        };
        let Some((tip, tree)) = self.inner.workspaces.read_checkpoint_ref(&watch).await? else {
            return Ok(None);
        };
        if tip == watch.comparison_base || publication_stopping(shutdown) {
            return Ok(None);
        }
        // A missing scanner must park the hint, not reserve a repository
        // slot and create a pin that cannot advance.
        PreparedSecretScan::require_executable()?;
        let transport = task_publication::freeze(&registration, &watch.comparison_base).await?;
        let id = Ulid::generate().to_string();
        let input = TaskCheckpointInput {
            scope: eliot_core::CommandScope {
                rev: watch.revision,
                op_id: id.clone(),
                ..watch.runtime.clone()
            },
            tree,
            workspace: watch,
        };
        // Share the existing admission fence with Owner controls and the
        // integration queue. The Store rechecks the exact Task and head.
        let (mut store, _admission) = self.lock_after_task_controls(false).await?;
        if publication_stopping(shutdown) {
            return Ok(None);
        }
        Ok(store
            .plan_task_checkpoint(&input, &transport, &tip, now_ms())?
            .then_some(id))
    }

    pub(super) async fn drive_checkpoint_step(
        &self,
        id: &str,
        repository: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationExit> {
        let step_id = id.to_owned();
        let Some(step) = self
            .read_snapshot(move |store| store.task_checkpoint_step(&step_id))
            .await?
        else {
            return Ok(PublicationExit::RecheckHead);
        };
        if step.transport.common_dir != repository {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Checkpoint names a different repository",
            ));
        }
        loop {
            match self
                .advance_task_checkpoint(id.to_owned(), shutdown.clone())
                .await?
            {
                CheckpointProgress::Advanced => {}
                CheckpointProgress::Waiting => {
                    return Ok(PublicationExit::CheckpointWaiting(id.to_owned()));
                }
                CheckpointProgress::Terminal => return Ok(PublicationExit::CheckpointFinished),
            }
        }
    }
}

use super::*;

pub(crate) enum WorktreeWait {
    Event,
    At(i64),
    Parent(PathBuf),
}

impl Router {
    // A file watcher can notice a missing checkout just before its owner
    // asks to resume or remove it. Finish that sweep before admitting either.
    pub(in crate::router) async fn worktree_cleanup_lock(
        &self,
        agent: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.inner
            .workspaces
            .check_lock(&format!("cleanup/{agent}"))
            .lock_owned()
            .await
    }

    pub(crate) async fn reconcile_worktree(&self, agent: &str) -> Result<WorktreeWait> {
        let Some(workspace) = self.inner.store.read(|s| s.get_workspace(agent))? else {
            return Ok(WorktreeWait::Event);
        };
        if !self.background_admission_open() {
            return Ok(WorktreeWait::Event);
        }
        if !matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Failed
        ) {
            return Ok(WorktreeWait::Event);
        }
        let path = Path::new(&workspace.worktree_path);
        let missing = match path.try_exists() {
            Ok(present) => !present,
            Err(_) => {
                return Ok(path
                    .parent()
                    .map_or(WorktreeWait::Event, |p| WorktreeWait::Parent(p.to_owned())));
            }
        };
        let busy = workspace
            .outcome
            .as_ref()
            .is_some_and(|v| v["stage"] == "removal" && v["result"]["code"] == "busy");
        if !missing && !busy {
            return Ok(WorktreeWait::Event);
        }
        if busy && now_ms() < workspace.updated_at + 60_000 {
            return Ok(WorktreeWait::At(workspace.updated_at + 60_000));
        }
        let Ok(generation) = self
            .inner
            .store
            .read(|s| s.workspace_removal_eligibility(agent))
        else {
            return Ok(WorktreeWait::Event);
        };
        match self.remove_worktree(agent, generation, missing).await {
            Err(e) if e.code == ErrorCode::Busy => Ok(WorktreeWait::At(now_ms() + 60_000)),
            Err(e) if e.code == ErrorCode::PriorCleanupAttempt => Ok(WorktreeWait::Event),
            result => result.map(|()| WorktreeWait::Event),
        }
    }

    pub(super) async fn remove_worktree(
        &self,
        agent: &str,
        generation: i64,
        missing: bool,
    ) -> Result<()> {
        let _guard = self.worktree_cleanup_lock(agent).await;
        let mut progress = self.progress_receiver();
        let mut request = SubmitCommand::new(ulid::Ulid::generate().to_string(), "worktree.remove");
        request.target = Some(agent.to_owned());
        request.expected_generation = Some(generation);
        request.args = if missing {
            json!({"observe_missing":true})
        } else {
            json!({})
        };
        let admission = {
            let mut store = self.inner.store.admission().await;
            let admission = self.admit_prepared_submission(
                &mut store,
                "owner",
                PreparedSubmission {
                    request,
                    workspace: None,
                    owner_rules: None,
                    disk_available: None,
                },
                SubmissionContext::default(),
            )?;
            self.publish_locked(&admission.events);
            admission
        };
        self.schedule_admission(&admission);
        self.signal_progress();
        loop {
            let command = self
                .inner
                .store
                .read(|s| s.get_command(&admission.command.id))?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "worktree command missing"))?;
            if command.state.is_terminal() {
                let outcome = command.outcome.as_ref();
                if command.state == CommandState::Applied {
                    return Ok(());
                }
                let result = outcome.map(|v| v.get("result").unwrap_or(v));
                let code = result
                    .and_then(|v| v["code"].as_str())
                    .and_then(ErrorCode::decode_wire)
                    .unwrap_or(ErrorCode::Unknown);
                return Err(Error::new(
                    code,
                    result
                        .and_then(|v| v["message"].as_str())
                        .unwrap_or("Git kept the worktree"),
                ));
            }
            progress
                .changed()
                .await
                .map_err(|_| Error::new(ErrorCode::Interrupted, "worktree removal interrupted"))?;
        }
    }
}

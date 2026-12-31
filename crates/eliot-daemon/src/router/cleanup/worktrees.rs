use super::*;
use eliot_core::WorkspacePreparation;

pub(crate) enum WorktreeWait {
    Event,
    At(i64),
    Parent(PathBuf),
}

impl Router {
    pub(crate) async fn reconcile_worktree(&self, agent: &str) -> Result<WorktreeWait> {
        let Some(workspace) = self.inner.store.read(|s| s.get_workspace(agent))? else {
            return Ok(WorktreeWait::Event);
        };
        if !self.background_admission_open() {
            return Ok(WorktreeWait::Event);
        }
        if workspace.phase == WorkspacePhase::Unknown {
            let marker = workspace.marker();
            if marker.result["code"] == ErrorCode::Busy.as_str()
                && let (Some(id), Some(tip)) =
                    (marker.removal_id(), marker.branch_tip_before_remove)
            {
                let git = crate::workspace_git::WorkspaceGit::new()?;
                git.finish_removed_directory(&self.inner.data_root, &workspace)
                    .await?;
                let outcome = git
                    .inspect_removal(&workspace, crate::workspace_git::RemovalBranch::At(tip))
                    .await;
                let mut store = self.inner.store.admission().await;
                let change = store.settle_workspace_removal(
                    id,
                    workspace.target_generation,
                    outcome,
                    now_ms(),
                )?;
                self.publish_locked(&change.events);
                self.signal_progress();
                return Ok(WorktreeWait::Event);
            }
            self.settle_missing_removal(&workspace).await?;
            return Ok(WorktreeWait::Event);
        }
        if workspace.phase != WorkspacePhase::Ready {
            return Ok(WorktreeWait::Event);
        }
        let path = Path::new(&workspace.worktree_path);
        match crate::workspace_git::observe_worktree_absence(path) {
            Ok(None) => return Ok(WorktreeWait::Event),
            Err(_) => {
                return Ok(path
                    .parent()
                    .map_or(WorktreeWait::Event, |p| WorktreeWait::Parent(p.to_owned())));
            }
            Ok(Some(_)) => {}
        }
        if self.settle_missing_removal(&workspace).await? {
            return Ok(WorktreeWait::Event);
        }
        match self
            .inner
            .store
            .read(|s| s.missing_worktree_deadline(agent, now_ms()))
        {
            Ok(Some(at)) => return Ok(WorktreeWait::At(at)),
            Err(e) if e.code == ErrorCode::Busy => return Ok(WorktreeWait::Event),
            Err(e) => return Err(e),
            _ => {}
        }
        if let Err(error) = self
            .remove_worktree(agent, workspace.target_generation, true)
            .await
            && !matches!(
                error.code,
                ErrorCode::PriorCleanupAttempt | ErrorCode::Dirty | ErrorCode::BadState
            )
        {
            return Err(error);
        }
        Ok(WorktreeWait::Event)
    }

    async fn settle_missing_removal(&self, workspace: &WorkspacePreparation) -> Result<bool> {
        let pending: Option<(String, Option<String>)> = self.inner.store.read(|store| {
            let Some(id) = store.failed_worktree_removal(workspace)? else {
                return Ok(None);
            };
            let tip = match workspace.marker().branch_tip_before_remove {
                Some(tip) => Some(tip.to_owned()),
                None => store.get_command(&id)?.and_then(|command| {
                    command
                        .args
                        .get("expected_tip")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                }),
            };
            Ok(Some((id, tip)))
        })?;
        let Some((id, tip)) = pending else {
            return Ok(false);
        };
        let project_checkout = if tip.is_some() {
            self.inner.store.read(|store| {
                let Some(project) = store
                    .get_agent(&workspace.agent)?
                    .map(|agent| agent.project)
                else {
                    return Ok(None);
                };
                Ok(store
                    .get_project_registration("owner", &project)?
                    .map(|project| project.checkout))
            })?
        } else {
            None
        };
        let git = crate::workspace_git::WorkspaceGit::new()?;
        let Some(outcome) = git
            .inspect_settled_missing_removal(workspace, tip.as_deref(), project_checkout.as_deref())
            .await?
        else {
            return Ok(false);
        };
        let mut store = self.inner.store.admission().await;
        let change =
            store.settle_workspace_removal(&id, workspace.target_generation, outcome, now_ms())?;
        self.publish_locked(&change.events);
        self.signal_progress();
        Ok(true)
    }

    pub(super) async fn remove_worktree(
        &self,
        agent: &str,
        generation: i64,
        missing: bool,
    ) -> Result<()> {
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
                // Settled observations wait in the Inbox, not on the resource retry timer.
                let outcome = command.outcome.as_ref();
                if command.state == CommandState::Applied
                    || missing && outcome.is_some_and(|v| v["stage"] == "removal")
                {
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

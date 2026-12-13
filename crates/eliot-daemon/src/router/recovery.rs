use super::*;
use eliot_store::RestartResumeCandidate;

/// Keep startup recovery bounded by actual resume-command settlement rather
/// than admitting the entire retained fleet at once.
pub(super) const RESTART_RESUME_BATCH_SIZE: usize = 4;

struct BootResumeWorker {
    id: String,
    task: tokio::task::JoinHandle<()>,
    target: Option<(String, i64)>,
}

fn retry_restart_resume_admission(code: &ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::Busy
            | ErrorCode::Capacity
            | ErrorCode::CapacityUnavailable
            | ErrorCode::DaemonUpdateInProgress
            | ErrorCode::Internal
            | ErrorCode::PlatformIo
            | ErrorCode::ProviderHeld
            | ErrorCode::Timeout
            | ErrorCode::Unavailable
            | ErrorCode::Unknown
    )
}

impl Router {
    pub(crate) async fn recover_workspaces(&self) -> Result<()> {
        for id in self.inner.workspaces.recover().await? {
            let linked = {
                let store = self.inner.store.lock().await;
                let Some(command) = store.get_command(&id)? else {
                    continue;
                };
                if command.state != CommandState::Accepted
                    || !is_start_verb(command.verb.as_str())
                    || !store.recoverable_workspace_start(&id)?
                {
                    continue;
                }
                let Some(target) = command.target.as_deref() else {
                    continue;
                };
                let Some(preparation) = store.get_workspace(target)? else {
                    continue;
                };
                if preparation.start_command_id != id
                    || !(matches!(
                        preparation.phase,
                        WorkspacePhase::Ready | WorkspacePhase::SetupReady
                    ) || (command.verb == "resume"
                        && preparation.phase == WorkspacePhase::Creating
                        && eliot_store::Store::resume_workspace_preflight_unperformed(
                            &preparation,
                        )))
                {
                    continue;
                }
                store
                    .get_command(&format!("{id}/send"))?
                    .filter(|linked| {
                        linked.target.as_deref() == Some(target)
                            && linked.generation == Some(preparation.target_generation)
                    })
                    .map(|linked| linked.id)
            };
            self.schedule_command(id, linked);
        }
        self.signal_progress();
        Ok(())
    }

    pub(crate) async fn recover_agent_runtime_sources(&self) -> Result<Vec<eliot_core::Event>> {
        self.inner.plugin_host.recover_agent_journals().await
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn reap_refused_runtime(
        &self,
        generation: &eliot_store::RetainedGeneration,
        exit_proven: bool,
        allow_stop: bool,
    ) -> Result<bool> {
        self.inner
            .plugin_host
            .reap_refused_runtime(generation, exit_proven, allow_stop)
            .await
    }

    pub(crate) async fn recover_accepted_commands(
        &self,
        update_attempt: Option<&str>,
    ) -> Result<Option<Error>> {
        if let Some(attempt) = update_attempt {
            let mut store = self.inner.store.lock().await;
            if let Some(event) = store.import_update_commit(attempt, now_ms())? {
                self.publish_locked(&[event]);
            }
        }
        let mut after = None;
        let mut retry_error = None;
        loop {
            let keys = {
                let store = self.inner.store.lock().await;
                store.recover_accepted_command_keys(after, STATUS_BLOCKER_MAX)?
            };
            if keys.is_empty() {
                self.spawn_update_stop_recovery(None);
                return Ok(retry_error);
            }
            let mut resumes = Vec::with_capacity(RESTART_RESUME_BATCH_SIZE);
            for (id, created_at, rowid) in keys {
                after = Some((created_at, rowid));
                let (admission, restart_intent) = {
                    let store = self.inner.store.lock().await;
                    let admission = store.recover_accepted_admission(&id)?;
                    let restart_intent = if admission
                        .as_ref()
                        .is_some_and(|admission| admission.command.verb == "resume")
                    {
                        store.is_restart_resume_intent(&id)?
                    } else {
                        false
                    };
                    (admission, restart_intent)
                };
                if let Some(admission) = admission
                    && command_needs_worker(&admission.command)
                {
                    if admission.command.state == CommandState::Dispatched
                        && is_user_event_verb(&admission.command.verb)
                    {
                        self.execute_user_event_command(&id, &admission.command.verb, None)
                            .await;
                    } else if admission.command.verb == "resume" {
                        let target = if restart_intent {
                            admission
                                .command
                                .target
                                .clone()
                                .zip(admission.command.generation)
                        } else {
                            None
                        };
                        self.queue_boot_resume(&mut resumes, &mut retry_error, &admission, target)
                            .await?;
                    } else {
                        self.schedule_admission(&admission);
                    }
                }
            }
            self.wait_restart_resume_workers(resumes, &mut retry_error)
                .await?;
            tokio::task::yield_now().await;
        }
    }

    /// Reopen eligible retained sessions in bounded, depth-ordered batches.
    /// Wait for each shallower batch before attempting deeper Agents. Store
    /// admission also holds descendants of an unresolved restart Resume.
    /// A returned Provider Hold means the scan completed but needs a later
    /// retry; only an error means the scan itself was incomplete.
    pub(crate) async fn recover_restart_agents(
        &self,
        on_restart: OnRestart,
    ) -> Result<Option<Error>> {
        if on_restart == OnRestart::Hold {
            return Ok(None);
        }
        let mut after = None;
        let mut retry_error = None;
        let mut scan_retry_error = None;
        loop {
            let candidates = {
                let store = self.inner.store.lock().await;
                store.restart_resume_candidates(
                    after.as_ref(),
                    self.attention_config().agent_lost.enabled,
                )?
            };
            let Some(last) = candidates.last() else {
                break;
            };
            after = Some(last.clone());
            let mut workers = Vec::with_capacity(RESTART_RESUME_BATCH_SIZE);
            let mut depth = candidates[0].depth;
            for candidate in candidates {
                if candidate.depth != depth {
                    self.wait_restart_resume_workers(
                        std::mem::take(&mut workers),
                        &mut retry_error,
                    )
                    .await?;
                    depth = candidate.depth;
                }
                self.note_update_boot_request(&candidate.agent, candidate.generation)
                    .await;
                match self.prepare_restart_resume(&candidate).await {
                    Ok(admission)
                        if admission.is_new && command_needs_worker(&admission.command) =>
                    {
                        let target = Some((candidate.agent, candidate.generation));
                        self.queue_boot_resume(&mut workers, &mut retry_error, &admission, target)
                            .await?;
                    }
                    Ok(_) => {
                        self.note_update_boot_not_dispatched(
                            &candidate.agent,
                            candidate.generation,
                        );
                    }
                    Err(error) => {
                        self.note_update_boot_not_dispatched(
                            &candidate.agent,
                            candidate.generation,
                        );
                        if retry_restart_resume_admission(&error.code) {
                            if error.code == ErrorCode::ProviderHeld {
                                retry_error.get_or_insert(error);
                            } else {
                                scan_retry_error.get_or_insert(error);
                            }
                        } else {
                            self.report_restart_resume_blocked(
                                &candidate.agent,
                                candidate.generation,
                                error,
                            )
                            .await;
                        }
                    }
                }
            }
            self.wait_restart_resume_workers(workers, &mut retry_error)
                .await?;
            tokio::task::yield_now().await;
        }
        self.signal_progress();
        scan_retry_error.map_or(Ok(retry_error), Err)
    }

    async fn queue_boot_resume(
        &self,
        workers: &mut Vec<BootResumeWorker>,
        retry_error: &mut Option<Error>,
        admission: &Admission,
        target: Option<(String, i64)>,
    ) -> Result<()> {
        let id = admission.command.id.clone();
        let linked = admission
            .linked_command
            .as_ref()
            .map(|command| command.id.clone());
        let task = tokio::spawn(self.clone().process_command(id.clone(), linked));
        workers.push(BootResumeWorker { id, task, target });
        if workers.len() == RESTART_RESUME_BATCH_SIZE {
            self.wait_restart_resume_workers(std::mem::take(workers), retry_error)
                .await?;
        }
        Ok(())
    }

    /// Keep the boot batch tied to the actual command tasks. A task that
    /// returns without durably settling its command stops further recovery.
    /// A settled Provider Hold leaves that Agent retryable, but does not stop
    /// unrelated accepted commands or deeper restart candidates.
    async fn wait_restart_resume_workers(
        &self,
        workers: Vec<BootResumeWorker>,
        retry_error: &mut Option<Error>,
    ) -> Result<()> {
        let mut first_error = None;
        for BootResumeWorker { id, task, target } in workers {
            if task.await.is_err() {
                first_error.get_or_insert_with(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "restart Resume command worker ended unexpectedly",
                    )
                });
                continue;
            }
            let result = self.inner.store.lock().await.get_command(&id);
            if let Some((agent, generation)) = target.as_ref()
                && let Ok(Some(command)) = &result
            {
                self.note_update_boot_command(agent, *generation, command);
            }
            match result {
                Ok(Some(command))
                    if matches!(command.state, CommandState::Rejected | CommandState::Failed) =>
                {
                    if let Some((agent, source_generation)) = target
                        && let Some(outcome) = command.outcome
                    {
                        let code = outcome
                            .get("code")
                            .or_else(|| outcome.get("reason"))
                            .and_then(Value::as_str);
                        let message = outcome
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("The native session could not be reopened.");
                        let error = code.map_or_else(
                            || Error::new(ErrorCode::ResumeRejected, message),
                            |code| error_from_wire_code(code, message),
                        );
                        let generation = command.generation.unwrap_or(source_generation);
                        if command.state == CommandState::Rejected
                            && generation == source_generation
                            && error.code == ErrorCode::ProviderHeld
                        {
                            retry_error.get_or_insert(error);
                        } else {
                            self.report_restart_resume_blocked(&agent, generation, error)
                                .await;
                        }
                    }
                }
                Ok(Some(command))
                    if command.state.is_terminal() || command.state == CommandState::Unknown => {}
                Ok(_) => {
                    first_error.get_or_insert_with(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "restart Resume command worker ended before settlement",
                        )
                    });
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn prepare_restart_resume(
        &self,
        candidate: &RestartResumeCandidate,
    ) -> Result<Admission> {
        if candidate.interrupted && candidate.undelivered_send_text.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "restart has both an interrupted turn and an undelivered launch input",
            ));
        }
        let id = ulid::Ulid::generate().to_string();
        let args = if candidate.interrupted {
            let text = self
                .continuation_brief(
                    &candidate.agent,
                    candidate.generation,
                    candidate.turn_id.as_deref(),
                    &id,
                )
                .await?;
            json!({"text": text})
        } else if let Some(text) = candidate.undelivered_send_text.as_deref() {
            json!({"text": text})
        } else {
            json!({})
        };
        let request = SubmitCommand {
            id,
            target: Some(candidate.agent.clone()),
            selector: None,
            verb: "resume".to_owned(),
            args,
            expected_generation: Some(candidate.generation),
            expected_turn_id: None,
            request_id: None,
            probe: false,
            trusted_review_labels: None,
        };
        let prepared = self.prepare_submission(request, &Principal::Owner).await?;
        let PreparedSubmission {
            request, workspace, ..
        } = prepared;
        if workspace.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "automatic restart Resume cannot prepare a workspace",
            ));
        }
        let mut store = self.inner.store.lock().await;
        self.check_command_admission_mode("resume")?;
        let admission = store.submit_restart_resume(request, candidate.interrupted, now_ms())?;
        if !admission.events.is_empty() {
            self.publish_locked(&admission.events);
        }
        Ok(admission)
    }

    async fn report_restart_resume_blocked(&self, agent: &str, generation: i64, error: Error) {
        let error = self.sanitized_failure(&error, "daemon.restart.resume");
        self.note_update_boot_refusal(agent, generation, &error);
        let policy = self.secret_policy_snapshot();
        let generation_field = generation.to_string();
        let fields = [("agent", agent), ("generation", generation_field.as_str())];
        let detail = eliot_core::bound_chars(&error.message, 360);
        let message = format!(
            "Automatic resume for {} generation {} was blocked ({}). {}. Run swarm why {} to inspect the generation.",
            agent,
            generation,
            eliot_core::bound_chars(error.code.as_str(), 128),
            detail.trim_end_matches('.'),
            agent
        );
        let data = json!({"message": &message, "detail": detail});
        let record: Result<bool> = {
            let mut store = self.inner.store.lock().await;
            (|| {
                let Some(current) = store.get_agent(agent)? else {
                    return Ok(false);
                };
                if current.generation != generation || !current.is_terminal() || current.archived {
                    return Ok(false);
                }
                let event = store.commit_observe_event(
                    Some(agent),
                    Some(generation),
                    "agent.restart_resume_blocked",
                    data,
                    now_ms(),
                )?;
                self.publish_locked(&[event]);
                Ok(true)
            })()
        };
        match record {
            Ok(false) => return,
            Ok(true) => crate::logging::record(
                &policy,
                "daemon.restart_resume_skipped",
                &fields,
                Some(&error),
            ),
            Err(record_error) => crate::logging::record(
                &policy,
                "daemon.restart_resume_record_failed",
                &fields,
                Some(&record_error),
            ),
        }
        if let Err(error) = self.report_daemon_attention(message).await {
            crate::logging::record(
                &policy,
                "daemon.attention_delivery_failed",
                &fields,
                Some(&error),
            );
        }
    }

    pub(crate) fn note_workspace_recovery_failure(&self, code: &str) {
        *self.inner.workspace_recovery_error.lock_recover() = Some(code.to_owned());
        self.signal_progress();
    }
}

pub(super) fn validate_retained_resume_agent(agent: &Agent, command: &Command) -> Result<i64> {
    if command.verb != "resume" {
        return Err(Error::new(ErrorCode::BadState, "command is not a resume"));
    }
    if !matches!(command.state, CommandState::Accepted | CommandState::Queued) {
        return Err(Error::new(
            ErrorCode::BadState,
            "resume source state must be captured before dispatch",
        ));
    }
    let target = command
        .target
        .as_deref()
        .filter(|target| eliot_core::parse_agent_id(target).is_ok())
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "resume target Agent is missing"))?;
    if target != agent.id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume command target differs from its retained Agent",
        ));
    }
    if agent.observe_only || agent.state == eliot_core::AgentState::Unknown {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observe-only or unknown Agents cannot resume",
        ));
    }
    let generation = command
        .expected_generation
        .or(command.generation)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "resume did not capture its old generation",
            )
        })?;
    if agent.generation != generation || command.generation != Some(generation) {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume target no longer matches its retained generation",
        ));
    }
    if !matches!(
        agent.state,
        eliot_core::AgentState::Stopped
            | eliot_core::AgentState::Failed
            | eliot_core::AgentState::Lost
    ) || agent.active_turn.is_some()
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "resume requires a terminal Agent without an active turn",
        ));
    }
    validate_retained_resume_subject(agent)?;
    Ok(generation)
}

pub(super) fn validate_retained_resume_subject(agent: &Agent) -> Result<()> {
    let native_scope = agent
        .native_scope
        .as_deref()
        .filter(|scope| !scope.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unsupported,
                "resume has no retained native scope",
            )
        })?;
    if agent
        .native_ref
        .as_deref()
        .is_none_or(|native_ref| native_ref.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume has no retained native subject",
        ));
    }
    let capabilities = HarnessCapabilities::for_harness(&agent.harness).ok_or_else(|| {
        Error::new(
            ErrorCode::Unsupported,
            format!("resume is not supported for the {} harness", agent.harness),
        )
    })?;
    if capabilities.frozen_store_environment.is_some() {
        let binding: NativeStoreBinding = agent
            .profile_snapshot
            .get("native_store_binding")
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    "Codex resume requires a retained native store binding",
                )
            })
            .and_then(|value| {
                serde_json::from_value(value).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained native store binding is malformed",
                    )
                })
            })?;
        if native_scope != binding.native_scope {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "resume native scope differs from its retained store binding",
            ));
        }
    } else if agent.profile_snapshot.get("native_store_binding").is_some() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "non-Codex resume cannot use a Codex native store binding",
        ));
    }
    Ok(())
}

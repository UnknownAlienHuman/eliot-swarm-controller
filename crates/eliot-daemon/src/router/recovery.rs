use super::*;
use eliot_core::api::{OwnerInboxItemRef, OwnerInboxKind};
use futures_util::future::{BoxFuture, select_all};
use tokio::task::JoinSet;

type ResumeOrder = HashMap<(String, i64), watch::Receiver<bool>>;

pub(super) struct OwnerBoot {
    order: ResumeOrder,
    waits: HashMap<(String, i64), BoxFuture<'static, ()>>,
}

impl OwnerBoot {
    // A pending probe can temporarily hide the very choice being recovered.
    // Schedule from the bound ref, never from a fresh recommendation. Only
    // ordinary Owner admission can authorize the action and its generation.
    pub(super) fn scope(
        store: &eliot_store::Store,
        item: &OwnerInboxItemRef,
    ) -> Result<Option<(String, i64)>> {
        let subject = item.subject.as_str();
        let command = |id: &str| {
            Ok(store
                .get_command(id)?
                .and_then(|c| c.target.zip(c.generation.or(c.expected_generation))))
        };
        let key = match item.kind {
            OwnerInboxKind::Agent => {
                if eliot_core::parse_agent_id(subject).is_err() {
                    return Ok(None);
                }
                return Ok(store.get_agent(subject)?.map(|a| (a.id, a.generation)));
            }
            OwnerInboxKind::HarnessRequest | OwnerInboxKind::WorkNotInGit => {
                subject.split_once(":g")
            }
            OwnerInboxKind::Handoff => match subject.split_once(':') {
                Some(("refusal" | "waiting", key)) => key.split_once(":g"),
                _ => None,
            },
            OwnerInboxKind::Stuck => match subject.split_once(':') {
                Some(("command" | "switch", id)) => return command(id),
                Some(("restart-capacity", key)) => key.split_once(":g"),
                Some(("handoff" | "runtime-adoption" | "runtime-journal", key)) => {
                    key.strip_prefix("agent:").and_then(|s| s.split_once(':'))
                }
                _ => subject.split_once(":g"),
            },
            _ => None,
        };
        Ok(key.and_then(|(agent, tail)| {
            eliot_core::parse_agent_id(agent).ok()?;
            let generation = tail.split(':').next()?.parse::<i64>().ok()?;
            (generation >= 0).then(|| (agent.to_owned(), generation))
        }))
    }

    pub(super) fn defer(&mut self, router: &Router, scope: Option<(String, i64)>) -> bool {
        // Only a proven generation may bypass full coverage. Shared actions
        // (e.g. clearing a provider Hold) and unknown refs stay in the batch.
        let Some(scope) = scope else {
            return true;
        };
        // Keep later decisions behind the first deferred member even if
        // its probe finishes in the middle of this pass.
        if self.waits.contains_key(&scope) {
            return true;
        }
        let (agent, generation) = &scope;
        if let Some(mut probe) = router.boot_custody_probe(agent, *generation) {
            self.waits.insert(
                scope,
                Box::pin(async move {
                    let _ = probe.changed().await;
                }),
            );
            return true;
        }
        if let Some(done) = self.order.get(&scope) {
            if matches!(done.has_changed(), Ok(false)) {
                let mut pending = done.clone();
                self.waits.insert(
                    scope,
                    Box::pin(async move {
                        let _ = pending.changed().await;
                    }),
                );
                return true;
            }
            return !*done.borrow();
        }
        false
    }
}

fn retry_restart_resume_admission(code: &ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::Capacity
            | ErrorCode::CapacityUnavailable
            | ErrorCode::Internal
            | ErrorCode::PlatformIo
            | ErrorCode::Timeout
            | ErrorCode::Unavailable
            | ErrorCode::Unknown
    )
}

impl Router {
    pub(crate) async fn recover_workspaces(&self) -> Result<()> {
        for id in self.inner.workspaces.recover().await? {
            let linked = {
                let store = self.inner.store.readers().snapshot()?;
                let Some(command) = store.get_command(&id)? else {
                    continue;
                };
                if command.state != CommandState::Accepted || !is_start_verb(command.verb.as_str())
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
                    || !matches!(
                        preparation.phase,
                        WorkspacePhase::Creating | WorkspacePhase::Ready
                    )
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
    pub(crate) async fn drain_retired_runtime(
        &self,
        generation: &eliot_store::RetainedGeneration,
    ) -> Result<()> {
        self.inner
            .plugin_host
            .drain_retired_runtime(&generation.agent, generation.generation)
            .await
    }

    pub(crate) async fn recover_owner_batches(&self) {
        // Maintenance cannot overtake startup's scoped admission checks.
        if self.boot_health().finished {
            self.scan_owner_batches(None).await;
        }
    }

    pub(crate) async fn recover_boot_owner_batches(&self, order: ResumeOrder) {
        let mut boot = OwnerBoot {
            order,
            waits: HashMap::new(),
        };
        loop {
            self.scan_owner_batches(Some(&mut boot)).await;
            if boot.waits.is_empty() {
                return;
            }
            // No writer is held while a member is fenced.
            select_all(boot.waits.drain().map(|(_, wait)| wait)).await;
        }
    }

    /// Walk each unfinished ID once per pass. A failed batch stays recoverable
    /// without preventing later batches from making progress.
    async fn scan_owner_batches(&self, mut boot: Option<&mut OwnerBoot>) {
        let mut after = String::new();
        loop {
            let id = match self
                .read_snapshot(move |store| store.next_owner_batch(&after))
                .await
            {
                Ok(Some(id)) => id,
                Ok(None) => break,
                Err(error) => {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.owner_batch_scan_failed",
                        &[],
                        Some(&error),
                    );
                    break;
                }
            };
            if !self.background_admission_open() {
                break;
            }
            let request = json!({"id": id, "readback": true});
            if let Err(error) = self
                .apply_owner_batch(
                    RpcParams::new(&request),
                    &Principal::Owner,
                    SubmissionContext::default(),
                    boot.as_deref_mut(),
                )
                .await
            {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.owner_batch_recovery_failed",
                    &[("batch", &id)],
                    Some(&error),
                );
            }
            after = id;
        }
    }

    pub(crate) async fn dispatch_rebuilt_commands(
        &self,
        mut keys: tokio::sync::mpsc::Receiver<Vec<String>>,
        owner_inventory: tokio::sync::oneshot::Sender<ResumeOrder>,
    ) -> Result<Option<Error>> {
        let ids = keys.recv().await.ok_or_else(|| {
            Error::new(ErrorCode::Busy, "accepted command inventory is incomplete")
        })?;
        let mut accepted = HashMap::new();
        for id in ids {
            let Some(admission) = self
                .inner
                .store
                .checked_read(|s| s.recover_accepted_admission(&id))?
            else {
                continue;
            };
            let command = &admission.command;
            if !command_needs_worker(command) {
                continue;
            }
            if command.state == CommandState::Dispatched && is_user_event_verb(&command.verb) {
                self.execute_user_event_command(&id, None).await;
            } else if command.verb == "resume" {
                let key = command
                    .target
                    .clone()
                    .zip(command.generation)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "accepted Resume scope is missing",
                        )
                    })?;
                accepted.insert(key, admission);
            } else {
                self.schedule_admission(&admission);
            }
        }
        self.recover_restart_agents(accepted, Some(owner_inventory))
            .await
    }

    // Accepted commands and new candidates use the same ancestry order.
    // Siblings and unrelated roots need not wait on each other's probes.
    pub(crate) async fn recover_restart_agents(
        &self,
        mut accepted: HashMap<(String, i64), Admission>,
        owner_inventory: Option<tokio::sync::oneshot::Sender<ResumeOrder>>,
    ) -> Result<Option<Error>> {
        let mut workers = JoinSet::new();
        let mut order = ResumeOrder::new();
        let mut keys = self
            .inner
            .store
            .checked_read(|s| s.restart_resume_candidates())?;
        keys.extend(accepted.keys().cloned());
        let mut agents = self.inner.store.read(|s| {
            let mut agents = Vec::new();
            for (id, generation) in keys {
                if let Some(agent) = s.get_agent(&id)?.filter(|a| a.generation == generation) {
                    agents.push(agent);
                }
            }
            Ok(agents)
        })?;
        agents.sort_by_key(|a| a.depth);
        for agent in agents {
            let key = (agent.id.clone(), agent.generation);
            if order.contains_key(&key) {
                continue;
            }
            let parent = self.inner.store.read(|s| {
                let mut parent = agent.parent.clone();
                while let Some(id) = parent {
                    let Some(row) = s.get_agent(&id)? else { break };
                    if let Some(done) = order.get(&(id, row.generation)) {
                        return Ok(Some(done.clone()));
                    }
                    parent = row.parent;
                }
                Ok(None)
            })?;
            let admission = accepted.remove(&key);
            let (done, pending) = watch::channel(false);
            order.insert(key, pending);
            let router = self.clone();
            workers.spawn(async move {
                if let Some(mut parent) = parent {
                    // Wait for the parent, but never discard an accepted command.
                    // Store checks the ancestor at admission and dispatch.
                    let _ = parent.changed().await;
                }
                let generation = agent.generation;
                router.wait_boot_custody(&agent.id, generation).await;
                let result = if let Some(admission) = admission {
                    let automatic = router
                        .inner
                        .store
                        .read(|s| s.is_restart_resume_intent(&admission.command.id))?;
                    if automatic {
                        router.note_update_boot_request(&agent.id, generation).await;
                    }
                    router
                        .run_boot_resume(admission, automatic.then_some((agent.id, generation)))
                        .await
                } else {
                    router.resume_after_loss(&agent, None).await
                };
                done.send_replace(result.is_ok());
                result
            });
        }
        if let Some(owner) = owner_inventory {
            let _ = owner.send(order);
        }
        let mut retry = None;
        let mut failure = None;
        while let Some(result) = workers.join_next().await {
            match result.unwrap_or_else(|error| {
                Err(crate::maintenance::maintenance_join_error("resume", &error))
            }) {
                Ok(Some(error)) => {
                    retry = Some(error);
                }
                Ok(None) => {}
                Err(error) => {
                    failure = Some(error);
                }
            }
        }
        self.signal_progress();
        failure.map_or(Ok(retry), Err)
    }

    pub(super) async fn resume_after_loss(
        &self,
        agent: &Agent,
        event: Option<i64>,
    ) -> Result<Option<Error>> {
        if event.is_some()
            && (!self.attention_config().agent_lost.enabled
                || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN)
        {
            return Ok(None);
        }
        let generation = agent.generation;
        let id = &agent.id;
        let admission = {
            let mut store = self.inner.store.admission().await;
            self.check_command_admission_mode("resume")?;
            let result = store.write(|s, now| s.resume_after_loss(id, generation, event, now));
            if let Ok(Some(admission)) = &result {
                self.publish_locked(&admission.events);
            }
            result
        };
        match admission {
            Ok(None) => Ok(None),
            Ok(Some(admission)) => {
                if event.is_none() {
                    self.note_update_boot_request(id, generation).await;
                }
                self.run_boot_resume(admission, Some((id.clone(), generation)))
                    .await
            }
            Err(error) if matches!(error.code, ErrorCode::ProviderHeld | ErrorCode::Busy) => {
                Ok(Some(error))
            }
            Err(error) if retry_restart_resume_admission(&error.code) => Err(error),
            Err(error) => {
                self.note_update_boot_request(id, generation).await;
                self.report_restart_resume_blocked(id, generation, error)
                    .await?;
                Ok(None)
            }
        }
    }

    async fn run_boot_resume(
        &self,
        admission: Admission,
        target: Option<(String, i64)>,
    ) -> Result<Option<Error>> {
        let id = admission.command.id;
        let linked = admission.linked_command.map(|command| command.id);
        self.clone().process_command(id.clone(), linked).await;
        let command = self
            .inner
            .store
            .read(|snapshot| snapshot.get_command(&id))?;
        let Some(command) = command.filter(|c| c.state.is_terminal()) else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "restart Resume command worker ended before settlement",
            ));
        };
        let Some((agent, source_generation)) = target else {
            return Ok(None);
        };
        let agent = agent.as_str();
        self.note_update_boot_command(agent, source_generation, &command);
        if matches!(command.state, CommandState::Rejected | CommandState::Failed)
            && let Some(outcome) = &command.outcome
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
                return Ok(Some(error));
            }
            self.report_restart_resume_blocked(agent, generation, error)
                .await?;
        }
        Ok(None)
    }

    async fn report_restart_resume_blocked(
        &self,
        agent: &str,
        generation: i64,
        error: Error,
    ) -> Result<()> {
        let error = self.sanitized_failure(&error, "daemon.restart.resume");
        self.note_update_boot_refusal(agent, generation, &error);
        let detail = eliot_core::bound_chars(&error.message, 360);
        let message = format!(
            "Automatic resume for {agent} generation {generation} was blocked ({}). {}. Run swarm why {agent}.",
            error.code.as_str(),
            detail.trim_end_matches('.')
        );
        {
            let mut store = self.inner.store.admission().await;
            let Some(current) = store.read()?.get_agent(agent)? else {
                return Ok(());
            };
            if current.generation != generation || !current.is_terminal() || current.archived {
                return Ok(());
            }
            let event = store.write(|s, now| {
                s.commit_observe_event(
                    Some(agent),
                    Some(generation),
                    "agent.restart_resume_blocked",
                    json!({"message": &message, "detail": detail}),
                    now,
                )
            })?;
            self.publish_locked(&[event]);
        }
        self.report_daemon_attention(message).await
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

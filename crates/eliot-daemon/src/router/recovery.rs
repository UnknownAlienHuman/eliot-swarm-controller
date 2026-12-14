use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::api::{OwnerInboxItemRef, OwnerInboxKind};
use eliot_store::RestartResumeCandidate;
use futures_util::future::{BoxFuture, select_all};
use tokio::task::JoinSet;

/// Accepted Resumes are discovered in command order, independently of depth.
/// Automatic descendants must wait for every accepted ancestor up to the
/// nearest depth-ordered worker, which already covers the rest of the chain.
#[derive(Default)]
pub(crate) struct ResumeOrder {
    accepted: HashMap<String, Vec<(i64, watch::Receiver<bool>)>>,
    ordered: HashMap<String, Vec<(i64, watch::Receiver<bool>)>>,
}

impl ResumeOrder {
    fn accept(&mut self, agent: &str, generation: i64) -> watch::Sender<bool> {
        let (done, pending) = watch::channel(false);
        self.accepted
            .entry(agent.to_owned())
            .or_default()
            .push((generation, pending));
        done
    }

    fn owns(&self, candidate: &RestartResumeCandidate) -> bool {
        self.accepted.get(&candidate.agent).is_some_and(|owned| {
            owned
                .iter()
                .any(|(generation, _)| *generation == candidate.generation)
        })
    }

    pub(super) async fn register(
        &mut self,
        router: &Router,
        agent: &str,
        generation: i64,
        depth: i64,
    ) -> Result<(Vec<watch::Receiver<bool>>, watch::Sender<bool>)> {
        let mut parents = Vec::new();
        let mut id = agent.to_owned();
        for _ in 0..depth {
            let Some(parent) = router
                .inner
                .store
                .read(|snapshot| snapshot.get_agent(&id))?
                .and_then(|a| a.parent)
            else {
                break;
            };
            if let Some(accepted) = self.accepted.get(&parent) {
                parents.extend(accepted.iter().map(|(_, pending)| pending.clone()));
            }
            if let Some(pending) = self.ordered.get(&parent) {
                // This worker already waits for the rest of the ancestry.
                parents.extend(pending.iter().map(|(_, pending)| pending.clone()));
                break;
            }
            id = parent;
        }
        let (done, pending) = watch::channel(false);
        self.ordered
            .entry(agent.to_owned())
            .or_default()
            .push((generation, pending));
        Ok((parents, done))
    }

    pub(super) async fn ready(parents: Vec<watch::Receiver<bool>>) -> bool {
        for mut parent in parents {
            if parent.changed().await.is_err() || !*parent.borrow() {
                return false;
            }
        }
        true
    }
}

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
            OwnerInboxKind::UnknownCommand => return command(subject),
            OwnerInboxKind::HarnessRequest
            | OwnerInboxKind::UnknownTurn
            | OwnerInboxKind::WorkNotInGit => subject.split_once(":g"),
            OwnerInboxKind::Handoff => match subject.split_once(':') {
                Some(("refusal" | "waiting", key)) => key.split_once(":g"),
                _ => None,
            },
            OwnerInboxKind::Stuck => match subject.split_once(':') {
                Some(("command" | "switch" | "update-stop", id)) => return command(id),
                Some(("artifact", id)) => {
                    return match store.unknown_cleanup_artifact(id) {
                        Ok(a) => Ok(Some((a.agent, a.generation))),
                        Err(e) if matches!(e.code, ErrorCode::NotFound | ErrorCode::BadState) => {
                            Ok(None)
                        }
                        Err(e) => Err(e),
                    };
                }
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
        for group in [&self.order.accepted, &self.order.ordered] {
            for (source, done) in group.get(agent).into_iter().flatten() {
                if source != generation {
                    continue;
                }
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
                // A dropped worker or an unresolved Resume cannot authorize
                // early admission. The post-boot pass still uses Store fences.
                if !*done.borrow() {
                    return true;
                }
            }
        }
        false
    }
}

/// Drain all admitted workers even if a later Store page fails. A settled
/// Provider Hold requests a retry without invalidating boot coverage.
async fn finish_resumes(
    mut workers: JoinSet<Result<Option<Error>>>,
    scan: Result<()>,
) -> Result<Option<Error>> {
    let mut failure = scan.err();
    let mut retry = None;
    while let Some(result) = workers.join_next().await {
        match result {
            Ok(Ok(Some(error))) => {
                retry.get_or_insert(error);
            }
            Ok(Ok(None)) => {}
            Ok(Err(error)) => {
                failure.get_or_insert(error);
            }
            Err(_) => {
                failure.get_or_insert_with(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "restart Resume command worker ended unexpectedly",
                    )
                });
            }
        }
    }
    failure.map_or(Ok(retry), Err)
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
            // No writer or restart lease is held while a member is fenced.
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
            let _write = self.inner.restart_writes.read().await;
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

    pub(crate) async fn recover_boot_commands(
        &self,
        update_attempt: Option<&str>,
        on_restart: OnRestart,
        owner_inventory: tokio::sync::oneshot::Sender<ResumeOrder>,
    ) -> (Result<Option<Error>>, Result<Option<Error>>) {
        let mut workers = JoinSet::new();
        let mut order = ResumeOrder::default();
        let scan = self
            .scan_accepted_commands(update_attempt, &mut workers, &mut order)
            .await;
        if scan.is_err() {
            // An incomplete inventory cannot establish accepted precedence.
            return (
                finish_resumes(workers, scan).await,
                Err(Error::new(
                    ErrorCode::Busy,
                    "accepted command inventory is incomplete",
                )),
            );
        }
        tokio::join!(
            async {
                let retry = finish_resumes(workers, scan).await?;
                self.spawn_update_stop_recovery(None);
                Ok(retry)
            },
            self.recover_ordered_restart_agents(on_restart, order, Some(owner_inventory)),
        )
    }

    async fn scan_accepted_commands(
        &self,
        update_attempt: Option<&str>,
        workers: &mut JoinSet<Result<Option<Error>>>,
        order: &mut ResumeOrder,
    ) -> Result<()> {
        if let Some(attempt) = update_attempt {
            let mut store = self.inner.store.admission().await;
            if let Some(event) = store.import_update_commit(attempt, now_ms())? {
                self.publish_locked(&[event]);
            }
        }
        let mut after = None;
        loop {
            let keys = {
                let store = self.inner.store.admission().await;
                store.recover_accepted_command_keys(after, STATUS_BLOCKER_MAX)?
            };
            if keys.is_empty() {
                return Ok(());
            }
            for (id, created_at, rowid) in keys {
                after = Some((created_at, rowid));
                let (admission, restart_intent) = {
                    let store = self.inner.store.admission().await;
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
                        let (agent, generation) = admission
                            .command
                            .target
                            .clone()
                            .zip(admission.command.generation)
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "accepted Resume scope is missing",
                                )
                            })?;
                        let done = order.accept(&agent, generation);
                        let router = self.clone();
                        workers.spawn(async move {
                            if restart_intent {
                                router.note_update_boot_request(&agent, generation).await;
                            }
                            router.wait_boot_custody(&agent, generation).await;
                            let target = restart_intent.then_some((agent, generation));
                            router.run_boot_resume(admission, target, Some(done)).await
                        });
                    } else {
                        self.schedule_admission(&admission);
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }

    /// Reopen eligible retained sessions as soon as their own ancestors settle.
    pub(crate) async fn recover_restart_agents(
        &self,
        on_restart: OnRestart,
    ) -> Result<Option<Error>> {
        self.recover_ordered_restart_agents(on_restart, ResumeOrder::default(), None)
            .await
    }

    async fn recover_ordered_restart_agents(
        &self,
        on_restart: OnRestart,
        mut order: ResumeOrder,
        owner_inventory: Option<tokio::sync::oneshot::Sender<ResumeOrder>>,
    ) -> Result<Option<Error>> {
        let mut workers = JoinSet::new();
        let scan = if on_restart == OnRestart::Hold {
            Ok(())
        } else {
            self.scan_restart_agents(&mut workers, &mut order).await
        };
        // Only a complete inventory establishes which scopes have precedence.
        // Hand off their existing completion watches before draining workers.
        if scan.is_ok()
            && let Some(owner) = owner_inventory
        {
            let _ = owner.send(order);
        }
        let result = finish_resumes(workers, scan).await;
        self.signal_progress();
        result
    }

    async fn scan_restart_agents(
        &self,
        workers: &mut JoinSet<Result<Option<Error>>>,
        order: &mut ResumeOrder,
    ) -> Result<()> {
        let mut after = None;
        loop {
            let candidates = {
                let store = self.inner.store.readers().snapshot()?;
                store.restart_resume_candidates(
                    after.as_ref(),
                    self.attention_config().agent_lost.enabled,
                    self.boot_probes_pending(),
                )?
            };
            let Some(last) = candidates.last() else {
                break;
            };
            after = Some(last.clone());
            for candidate in candidates {
                // The pending-custody branch of the Store query can include
                // a generation already owned by an accepted Resume.
                if order.owns(&candidate) {
                    continue;
                }
                let (parents, done) = order
                    .register(
                        self,
                        &candidate.agent,
                        candidate.generation,
                        candidate.depth,
                    )
                    .await?;
                let router = self.clone();
                workers.spawn(async move {
                    if !ResumeOrder::ready(parents).await {
                        return Err(Error::new(
                            ErrorCode::Busy,
                            "restart ancestor did not settle",
                        ));
                    }
                    let result = router.recover_restart_agent(candidate).await;
                    done.send_replace(result.is_ok());
                    result
                });
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn recover_restart_agent(
        &self,
        candidate: RestartResumeCandidate,
    ) -> Result<Option<Error>> {
        if candidate.awaiting_custody {
            self.wait_boot_custody(&candidate.agent, candidate.generation)
                .await;
            if !self
                .inner
                .store
                .read(|snapshot| snapshot.restart_resume_after_custody(&candidate))?
            {
                return Ok(None);
            }
        }
        self.note_update_boot_request(&candidate.agent, candidate.generation)
            .await;
        let admission = self.prepare_restart_resume(&candidate).await;
        let agent = candidate.agent;
        let generation = candidate.generation;
        match admission {
            Ok(admission) if admission.is_new && command_needs_worker(&admission.command) => {
                self.run_boot_resume(admission, Some((agent, generation)), None)
                    .await
            }
            Ok(_) => {
                self.note_update_boot_not_dispatched(&agent, generation);
                Ok(None)
            }
            Err(error) => {
                if error.code == ErrorCode::ProviderHeld {
                    self.note_update_boot_not_dispatched(&agent, generation);
                    Ok(Some(error))
                } else if retry_restart_resume_admission(&error.code) {
                    self.note_update_boot_not_dispatched(&agent, generation);
                    Err(error)
                } else {
                    self.report_restart_resume_blocked(&agent, generation, error)
                        .await;
                    Ok(None)
                }
            }
        }
    }

    async fn run_boot_resume(
        &self,
        admission: Admission,
        target: Option<(String, i64)>,
        accepted_done: Option<watch::Sender<bool>>,
    ) -> Result<Option<Error>> {
        let id = admission.command.id.clone();
        let linked = admission
            .linked_command
            .as_ref()
            .map(|command| command.id.clone());
        drop(admission);
        self.clone().process_command(id.clone(), linked).await;
        let command = self
            .inner
            .store
            .read(|snapshot| snapshot.get_command(&id))?;
        let Some(command) =
            command.filter(|c| c.state.is_terminal() || c.state == CommandState::Unknown)
        else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "restart Resume command worker ended before settlement",
            ));
        };
        let retry = match target {
            Some((agent, generation)) => {
                self.record_boot_resume(&agent, generation, &command).await
            }
            None => None,
        };
        // Unknown is reportable boot evidence, but cannot authorize a child.
        if let Some(done) = accepted_done {
            done.send_replace(command.state.is_terminal());
        }
        Ok(retry)
    }

    async fn record_boot_resume(
        &self,
        agent: &str,
        source_generation: i64,
        command: &Command,
    ) -> Option<Error> {
        self.note_update_boot_command(agent, source_generation, command);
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
                return Some(error);
            }
            self.report_restart_resume_blocked(agent, generation, error)
                .await;
        }
        None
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
        let mut store = self.inner.store.admission().await;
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
            let mut store = self.inner.store.admission().await;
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

//! Bounded provider-hold maintenance through the ordinary launch and SEND
//! admission/dispatch path.

use super::*;
use crate::harness_capabilities::HarnessCapabilities;
use eliot_core::ErrorCode;
use eliot_store::{Admission, ProviderProbeCandidate};
use tokio::sync::watch;

const PROVIDER_PROBE_TIMEOUT: Duration = Duration::from_secs(90);
const PROBE_CLEANUP_WAIT: Duration = Duration::from_secs(5);

pub(crate) struct ProviderProbeWork {
    send_command_id: Option<String>,
    agent_id: String,
}

impl Router {
    /// Recheck passive metadata only for a held profile. A refresh failure
    /// leaves ordinary Store admission and dispatch to enforce the hold.
    pub(super) async fn refresh_model_hold(&self, profile: &str, snapshot: &Value) {
        if let Err(error) = self.try_refresh_model_hold(profile, snapshot).await {
            self.log_model_hold_refresh_failure(&[("profile", profile)], &error);
        }
    }

    async fn try_refresh_model_hold(&self, profile: &str, snapshot: &Value) -> Result<()> {
        let harness = required_text(snapshot, "harness")?;
        let Some(hold) = self
            .inner
            .store
            .lock()
            .await
            .model_mismatch_hold(profile, harness, snapshot)?
        else {
            return Ok(());
        };
        let revision = eliot_plugin::install::discovery_for(harness)?
            .model_hold_revision
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    "native model hold revision is unavailable",
                )
            })?;
        let environment = super::build_process_environment(snapshot)?;
        let current = tokio::task::spawn_blocking(move || revision(&environment))
            .await
            .ok()
            .flatten()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "native model hold metadata read failed",
                )
            })?;
        // Compare the exact row so a concurrent newer mismatch stays held.
        let events = {
            let mut store = self.inner.store.lock().await;
            let events = store.clear_changed_model_hold(&hold, &current, now_ms())?;
            self.publish_locked(&events);
            events
        };
        if !events.is_empty() {
            self.signal_progress();
            self.signal_launch_arbitration();
        }
        Ok(())
    }

    fn log_model_hold_refresh_failure(&self, ids: &[(&str, &str)], error: &Error) {
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "provider.model_hold_refresh_failed",
            ids,
            Some(error),
        );
    }

    pub(super) async fn refresh_model_hold_for_submission(
        &self,
        request: &SubmitCommand,
        principal: &Principal,
    ) {
        if !matches!(request.verb.as_str(), "send" | "steer" | "resume") {
            return;
        }
        let agents = async {
            let store = self.inner.store.lock().await;
            let agents = if let Some(selector) = request
                .selector
                .as_deref()
                .filter(|_| request.verb == "send")
            {
                if request.expected_generation.is_some() {
                    return Ok(Vec::new());
                }
                store.model_hold_selector_targets(&principal_name(principal), selector)?
            } else if let Some(target) = request.target.as_deref() {
                store
                    .model_hold_target(target, request.expected_generation)?
                    .into_iter()
                    .collect()
            } else {
                return Ok(Vec::new());
            };
            if !agents.is_empty() && store.get_command(&request.id)?.is_some() {
                return Ok(Vec::new());
            }
            Ok(agents)
        }
        .await;
        match agents {
            Ok(agents) => {
                for agent in agents {
                    self.refresh_model_hold(&agent.profile, &agent.profile_snapshot)
                        .await;
                }
            }
            Err(error) => self.log_model_hold_refresh_failure(&[("command", &request.id)], &error),
        }
    }

    pub(super) async fn refresh_model_hold_for_dispatch(&self, command: &Command) {
        if !matches!(
            command.verb.as_str(),
            "launch" | "send" | "steer" | "resume" | "inject"
        ) {
            return;
        }
        let Some(target) = command.target.as_deref() else {
            return;
        };
        let agent = self
            .inner
            .store
            .lock()
            .await
            .model_hold_target(target, command.generation);
        match agent {
            Ok(Some(agent)) => {
                self.refresh_model_hold(&agent.profile, &agent.profile_snapshot)
                    .await;
            }
            Ok(None) => {}
            Err(error) => self.log_model_hold_refresh_failure(&[("command", &command.id)], &error),
        }
    }

    pub(crate) async fn notify_provider_attention(&self) -> Result<()> {
        let notices = {
            let mut store = self.inner.store.lock().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let notices =
                store.admit_provider_attention_notices(now_ms(), &self.secret_policy_snapshot())?;
            for notice in &notices {
                self.publish_locked(&notice.events);
            }
            notices
        };
        if !notices.is_empty() {
            for notice in &notices {
                self.schedule_admission(notice);
            }
            self.signal_progress();
        }
        Ok(())
    }

    /// Lift due known resets and admit at most `available` unknown-reset
    /// probes. Store admission claims the hold before launch dispatch can
    /// spawn a native process.
    pub(crate) async fn maintain_provider_holds(
        &self,
        available: usize,
    ) -> Result<Vec<ProviderProbeWork>> {
        let now = now_ms();
        let (candidates, holds) = {
            let mut store = self.inner.store.lock().await;
            let events = store.release_expired_provider_holds(now, 64)?;
            self.publish_locked(&events);
            if !events.is_empty() {
                self.signal_progress();
                self.signal_launch_arbitration();
            }
            let paused = store.pause_unresolved_launch_probes(now)?;
            self.publish_locked(&paused);
            if !paused.is_empty() {
                self.signal_progress();
            }
            for (harness, capabilities) in HarnessCapabilities::declarations() {
                if capabilities.retired_text_quota_holds {
                    let cleared = store.clear_retired_text_quota_holds(harness, now)?;
                    self.publish_locked(&cleared);
                    if !cleared.is_empty() {
                        self.signal_progress();
                        self.signal_launch_arbitration();
                    }
                }
            }
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(Vec::new());
            }
            let task_events = store.maintain_task_provider_holds(now, available)?;
            self.publish_locked(&task_events);
            if !task_events.is_empty() {
                self.signal_progress();
                self.signal_launch_arbitration();
            }
            let recovery = store.prepare_provider_hold_recovery(now)?;
            self.publish_locked(&recovery);
            if !recovery.is_empty() {
                self.signal_progress();
            }
            let candidates = store
                .due_provider_probes(now, available.min(eliot_store::PROVIDER_PROBE_BATCH_LIMIT))?;
            let scopes = candidates
                .iter()
                .map(|candidate| candidate.scope.clone())
                .collect::<Vec<_>>();
            let holds = store.provider_holds_for_scopes(&scopes)?;
            (candidates, holds)
        };

        let mut started = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let Some(hold) = holds.get(&candidate.scope) else {
                continue;
            };
            if hold.uses_passive_quota_readback() {
                // Match retained account evidence or the model that actually
                // exhausted quota. Other Holds use the native SEND probe.
                let reason = match self.recheck_quota_hold(hold).await {
                    Ok(Some(true)) => continue,
                    Ok(Some(false)) => "quota_unavailable",
                    Ok(None) => "quota_target_unavailable",
                    Err(error) => {
                        crate::logging::record(
                            &self.secret_policy_snapshot(),
                            "provider.quota_hold_read_failed",
                            &[("scope", &hold.scope)],
                            Some(&error),
                        );
                        "quota_unavailable"
                    }
                };
                let mut store = self.inner.store.lock().await;
                let deferred = store.defer_provider_probe(hold, now_ms(), reason)?;
                self.publish_locked(&deferred);
                if !deferred.is_empty() {
                    self.signal_progress();
                }
                continue;
            }
            if hold
                .source
                .as_ref()
                .is_some_and(|source| !HarnessCapabilities::of(&source.harness).provider_probe)
            {
                let mut store = self.inner.store.lock().await;
                let deferred = store.defer_provider_probe(hold, now_ms(), "probe_unsupported")?;
                self.publish_locked(&deferred);
                if !deferred.is_empty() {
                    self.signal_progress();
                }
                continue;
            }
            match self.start_provider_probe(&candidate, hold).await {
                Ok(work) => started.push(work),
                Err(error) => {
                    let reason = match error.code.as_str() {
                        "not_found" | "unavailable" => "profile_unavailable",
                        "unsupported" => "probe_unsupported",
                        "not_allowed" | "secret_in_payload" | "invalid" => "unsafe_profile",
                        _ => "probe_admission_failed",
                    };
                    {
                        let mut store = self.inner.store.lock().await;
                        let deferred = store.defer_provider_probe(hold, now_ms(), reason)?;
                        self.publish_locked(&deferred);
                        if !deferred.is_empty() {
                            self.signal_progress();
                        }
                    }
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "provider.hold_probe_deferred",
                        &[("scope", candidate.scope.as_str())],
                        Some(&error),
                    );
                }
            }
        }
        Ok(started)
    }

    /// None means the retained source no longer identifies a quota target.
    async fn recheck_quota_hold(&self, hold: &eliot_core::ProviderHold) -> Result<Option<bool>> {
        let Some(agent) = self
            .inner
            .store
            .lock()
            .await
            .provider_hold_source_agent(hold)?
        else {
            return Ok(None);
        };
        let quota = self
            .quota_for_snapshot(
                agent.harness,
                Some(agent.profile_snapshot),
                agent.profile,
                std::time::Instant::now() + Duration::from_secs(25),
            )
            .await?;
        let now = now_ms();
        let model = hold
            .source
            .as_ref()
            .and_then(|source| source.quota_model.as_deref());
        let Some(projection) = super::catalog::projected_quota(&quota, model, now)
            .filter(|projection| projection.available)
        else {
            return Ok(Some(false));
        };
        let mut store = self.inner.store.lock().await;
        let released = store.clear_observed_quota_hold(hold, projection.observed_at_ms, now)?;
        self.publish_locked(&released);
        if released.is_empty() {
            return Ok(Some(false));
        }
        self.signal_progress();
        self.signal_launch_arbitration();
        Ok(Some(true))
    }

    async fn start_provider_probe(
        &self,
        candidate: &ProviderProbeCandidate,
        hold: &eliot_core::ProviderHold,
    ) -> Result<ProviderProbeWork> {
        let profile_id = candidate.profile.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "provider probe has no exact profile target",
            )
        })?;
        let retained = if candidate.route.is_none()
            && hold.source.as_ref().is_some_and(|source| {
                profile_id == crate::adhoc::adhoc_profile_name(&source.harness)
            }) {
            let agent = self
                .inner
                .store
                .lock()
                .await
                .provider_hold_source_agent(hold)?
                .filter(|agent| agent.profile == profile_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unavailable,
                        "ad hoc probe has no retained source generation",
                    )
                })?;
            let binding: eliot_core::AcceptedRouteBinding = serde_json::from_value(
                agent.profile_snapshot[eliot_core::AcceptedRouteBinding::SNAPSHOT_FIELD].clone(),
            )
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProfileError,
                    "ad hoc probe source has no accepted route binding",
                )
            })?;
            if binding.scope()? != candidate.scope {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "ad hoc probe source does not match the exact Hold scope",
                ));
            }
            Some((agent.profile_snapshot, binding))
        } else {
            None
        };
        let profile = if let Some(binding) = candidate.route.as_ref() {
            if binding.process_profile_id != profile_id {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "provider probe profile does not match its accepted route",
                ));
            }
            let route = self
                .inner
                .store
                .lock()
                .await
                .selected_route(&binding.route_id)?;
            if route.harness != binding.harness {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "provider probe route harness changed after acceptance",
                ));
            }
            let qualification = self.task_route_qualification(&route, false).await?;
            let accepted = qualification.accepted_route(binding.routes_rev);
            if accepted.as_ref() != Some(binding)
                || self
                    .inner
                    .store
                    .lock()
                    .await
                    .check_route_qualification(&qualification)?
                    != eliot_core::api::RouteQualificationStatus::Qualified
            {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "provider probe route qualification no longer matches its accepted binding",
                ));
            }
            let executable = qualification.target.executable.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "provider probe route qualification has no executable evidence",
                )
            })?;
            self.task_process_profile(binding, executable)?
        } else if let Some((snapshot, _)) = &retained {
            snapshot.clone()
        } else {
            self.resolve_profile_cached(profile_id)?
        };
        let harness = profile["harness"].as_str().ok_or_else(|| {
            Error::new(ErrorCode::Invalid, "provider probe profile has no harness")
        })?;
        if !HarnessCapabilities::of(harness).provider_probe {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "automatic minimal provider probes currently require a Codex profile",
            ));
        }
        // Codex otherwise makes a separate catalogue read to fill an
        // omitted model during launch preparation. A probe is one minimal
        // inference request, so defer profiles without an already frozen
        // model instead of doing extra provider work.
        if candidate.route.is_none()
            && profile.get("route_binding").is_none_or(Value::is_null)
            && profile
                .get("model")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            && profile
                .get("daemon_model")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
        {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "provider probe profile needs an explicit model",
            ));
        }

        let mut request = SubmitCommand::new(ulid::Ulid::generate().to_string(), "launch");
        request.args = json!({"chat":true, "text":eliot_core::PROVIDER_PROBE_PROMPT});
        let binding = candidate
            .route
            .as_ref()
            .or_else(|| retained.as_ref().map(|(_, binding)| binding));
        if let Some(binding) = binding
            && profile_id == crate::adhoc::adhoc_profile_name(harness)
        {
            request.args["harness"] = json!(harness);
            request.args["cmd"] = profile["cmd"].clone();
            request.args["model"] = json!(binding.model);
            if let Some((source, _)) = &retained
                && let Some(auth) = source["auth_integration"].as_str()
            {
                request.args["auth"] = json!(auth);
            }
        } else {
            request.args["profile"] = json!(profile_id);
        }
        // This is a daemon-owned root chat with no project, registered
        // workspace, sources, or user task. The model can only affect its
        // private scratch context.
        let mut prepared = self.prepare_submission(request, &Principal::Owner).await?;
        let snapshot = prepared
            .request
            .args
            .get_mut("profile_snapshot")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex provider probe lost its frozen profile snapshot",
                )
            })?;
        if snapshot.get("harness").and_then(Value::as_str) != Some(harness) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "provider probe harness changed during preparation",
            ));
        }
        if candidate.route.is_some() {
            *snapshot = profile.as_object().cloned().ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "provider probe route process profile is not an object",
                )
            })?;
        } else if let Some((source, _)) = retained {
            if source["cmd_version"].as_str().is_some()
                && snapshot.get("cmd_version") != source.get("cmd_version")
            {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "ad hoc probe executable version changed since the refusal",
                ));
            }
            // Store admission rechecks the ordinary Agent digest from the
            // fresh isolated launch. Do not substitute the Task profile digest.
            let key = eliot_core::AcceptedRouteBinding::SNAPSHOT_FIELD;
            snapshot.insert(key.to_owned(), source[key].clone());
        }
        snapshot.insert(
            eliot_core::PROVIDER_PROBE_LAUNCH_ARG.to_owned(),
            Value::Bool(true),
        );
        snapshot.remove("collaboration_mode");
        snapshot.insert(
            "permissions".to_owned(),
            Value::String("read-only".to_owned()),
        );
        snapshot.insert(
            "approval_policy".to_owned(),
            Value::String("never".to_owned()),
        );
        snapshot.insert(
            "native_subagents".to_owned(),
            Value::String("deny".to_owned()),
        );
        snapshot.insert("mcp".to_owned(), Value::String("minimal".to_owned()));
        snapshot.insert("mcp_allow".to_owned(), json!([]));
        prepared.request.args[eliot_core::PROVIDER_PROBE_LAUNCH_ARG] =
            Value::String(candidate.scope.clone());
        let admission = self.admit_provider_command(prepared).await?;
        let send = admission.linked_command.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "provider probe launch did not admit its linked SEND",
            )
        })?;
        let agent_id = send.target.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "provider probe SEND has no Agent target",
            )
        })?;
        Ok(ProviderProbeWork {
            send_command_id: Some(send.id.clone()),
            agent_id,
        })
    }

    async fn admit_provider_command(&self, prepared: PreparedSubmission) -> Result<Admission> {
        let admission = {
            let mut store = self.inner.store.lock().await;
            let admission = self.admit_prepared_submission(
                &mut store,
                "owner",
                prepared,
                SubmissionContext::default(),
            )?;
            self.publish_locked(&admission.events);
            admission
        };
        if admission.command.state == CommandState::Unknown {
            self.inner
                .unknown_commands
                .lock_recover()
                .insert(admission.command.id.clone());
        }
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(&admission);
        }
        self.signal_progress();
        Ok(admission)
    }

    pub(crate) async fn recover_ended_provider_probes(
        &self,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        let mut after = 0;
        let mut attempted: std::collections::HashSet<String> = std::collections::HashSet::new();
        while !*shutdown.borrow() {
            let page = self.inner.store.lock().await.ended_provider_probes(after)?;
            if page.is_empty() {
                break;
            }
            for (id, agent_id) in page {
                if *shutdown.borrow() {
                    return Ok(());
                }
                // One attempt per blocked artifact per start: a fenced
                // unknown artifact stays for the Owner inbox item, and the
                // next start retries it after `artifact reconcile`.
                if !attempted.insert(agent_id.clone()) {
                    after = id;
                    continue;
                }
                if let Err(error) = self
                    .finish_provider_probe(
                        ProviderProbeWork {
                            send_command_id: None,
                            agent_id: agent_id.clone(),
                        },
                        shutdown.clone(),
                    )
                    .await
                {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.provider_probe_recovery_failed",
                        &[("agent_id", &agent_id)],
                        Some(&error),
                    );
                }
                after = id;
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Always attempt cleanup after settling or stopping an owned probe.
    /// Startup uses this same path for an Agent with already-ended custody.
    pub(crate) async fn finish_provider_probe(
        &self,
        work: ProviderProbeWork,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let stopped = self.stop_provider_probe(&work, &mut shutdown).await;
        let cleaned = self.cleanup_ended_provider_probe(&work.agent_id).await;
        stopped.and(cleaned)
    }

    async fn stop_provider_probe(
        &self,
        work: &ProviderProbeWork,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let Some(command_id) = work.send_command_id.as_deref() else {
            return Ok(());
        };
        let waited = tokio::time::timeout(
            PROVIDER_PROBE_TIMEOUT,
            self.wait_for_provider_command(command_id, shutdown),
        )
        .await;
        let send = match waited {
            Ok(Ok(Some(send))) => Some(send),
            _ => self.inner.store.lock().await.get_command(command_id)?,
        };
        let Some(send) = send else {
            return Ok(());
        };
        let Some(send_generation) = send.generation else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "provider probe SEND lost its generation binding",
            ));
        };
        if !send.probe || send.target.as_deref() != Some(work.agent_id.as_str()) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "provider probe SEND changed its Agent binding",
            ));
        }

        let current = {
            let store = self.inner.store.lock().await;
            store.get_agent(&work.agent_id)?
        };
        let Some(agent) = current else {
            return Ok(());
        };
        if !agent.is_automatic_provider_probe()
            || (agent.generation != send_generation && agent.generation != 0)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "provider probe Agent generation changed before cleanup",
            ));
        }
        if !agent.state.is_terminal() {
            let mut stop = SubmitCommand::new(ulid::Ulid::generate().to_string(), "stop");
            stop.target = Some(agent.id.clone());
            stop.expected_generation = Some(agent.generation);
            let prepared = self.prepare_submission(stop, &Principal::Owner).await?;
            let admission = self.admit_provider_command(prepared).await?;
            let stopped = tokio::time::timeout(
                PROBE_CLEANUP_WAIT,
                self.wait_for_provider_command(&admission.command.id, shutdown),
            )
            .await;
            let Ok(stopped) = stopped else {
                return Ok(());
            };
            let Some(stopped) = stopped? else {
                return Ok(());
            };
            if stopped.state == CommandState::Unknown {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn cleanup_ended_provider_probe(&self, agent_id: &str) -> Result<()> {
        let current = {
            let store = self.inner.store.lock().await;
            store.get_agent(agent_id)?
        };
        if !current.is_some_and(|agent| {
            agent.is_automatic_provider_probe()
                && matches!(
                    agent.state,
                    AgentState::Stopped | AgentState::Failed | AgentState::Lost
                )
        }) {
            return Ok(());
        }
        let request = eliot_core::api::AgentDeleteRequest {
            id: ulid::Ulid::generate().to_string(),
            agent: agent_id.to_owned(),
        };
        let params = serde_json::to_value(request).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "provider probe cleanup request is invalid",
            )
        })?;
        let id = required_text(&params, "id")?;
        let agent = required_text(&params, "agent")?;
        let deadline = tokio::time::Instant::now() + PROBE_CLEANUP_WAIT;
        loop {
            // Inspection commits no effects. Wait for source/process custody
            // to drain before reserving the one real deletion.
            let inspected = {
                let mut store = self.inner.store.lock().await;
                store
                    .reconcile_ended_provider_probe(agent, now_ms())
                    .and_then(|events| {
                        self.publish_locked(&events);
                        // A restarted lost Agent can keep its resumable Git observer
                        // open after the native Job has been fenced. A maintenance
                        // probe has no resumable task or Git work to carry forward.
                        if let Some(current) = store.get_agent(agent)?
                            && store
                                .list_source_states(agent, current.generation)?
                                .iter()
                                .any(|source| {
                                    source["source"] == "git" && source["state"] == "open"
                                })
                        {
                            let closed = store.set_git_source_status(
                                agent,
                                current.generation,
                                "stale",
                                true,
                                now_ms(),
                            )?;
                            self.publish_locked(&closed);
                        }
                        store.inspect_agent_delete(id, agent, now_ms())
                    })
            };
            match inspected {
                Ok(_) => break,
                // An unknown artifact is an uncertain effect: never settle
                // it automatically. Return at once so the Owner inbox item
                // carries the exact `swarm artifact reconcile` command.
                Err(error) if error.code == ErrorCode::ProviderProbeArtifactUnknown => {
                    return Err(error);
                }
                Err(error)
                    if error.code == ErrorCode::Busy && tokio::time::Instant::now() < deadline =>
                {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "This bounded wait is owned by the surrounding operation."
                    )]
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error),
            }
        }
        self.agent_delete(super::RpcParams::new(&params), &Principal::Owner)
            .await?;
        Ok(())
    }

    async fn wait_for_provider_command(
        &self,
        command_id: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Option<Command>> {
        let mut progress = self.inner.progress.subscribe();
        loop {
            if *shutdown.borrow() {
                return Ok(None);
            }
            let _ = *progress.borrow_and_update();
            let marks = self.wait_unknown_marks().await;
            let readback = {
                let store = self.inner.store.lock().await;
                let Some(command) = store.get_command(command_id)? else {
                    return Ok(None);
                };
                if command.state == CommandState::Unknown || marks.causes.contains_key(&command.id)
                {
                    return Ok(None);
                }
                let turn_status = if let (Some(agent), Some(generation), Some(turn_id)) = (
                    command.target.as_deref(),
                    command.generation,
                    command.turn_id.as_deref(),
                ) {
                    let Some(turn) = store.get_turn(agent, generation, turn_id)? else {
                        return Ok(None);
                    };
                    let turn_ids = [turn_id.to_owned()];
                    if store
                        .turns_with_unknown_commands(agent, generation, &turn_ids, &marks.memory)?
                        .contains(turn_id)
                    {
                        return Ok(None);
                    }
                    Some(Self::turn_entry_status(&turn))
                } else {
                    None
                };
                (command, turn_status)
            };
            let (command, turn_status) = readback;
            if let Some(status) = turn_status {
                match status {
                    "still_running" => {}
                    "succeeded" | "failed" | "interrupted" => return Ok(Some(command)),
                    // A turn with an unknown source/outcome is not cleanup
                    // authority, even if the command itself is Applied.
                    _ => return Ok(None),
                }
            } else if command.state.is_terminal() {
                // Applied SENDs must carry the exact turn association. A
                // missing turn cannot prove that the native effect ended.
                if command.verb == "send" && command.state == CommandState::Applied {
                    return Ok(None);
                }
                return Ok(Some(command));
            }
            tokio::select! {
                changed = progress.changed() => {
                    if changed.is_err() {
                        return Err(Error::new(ErrorCode::Unavailable, "provider probe progress closed"));
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(None);
                    }
                }
            }
        }
    }
}

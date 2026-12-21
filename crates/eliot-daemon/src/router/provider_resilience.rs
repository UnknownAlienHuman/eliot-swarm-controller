//! Bounded provider-hold maintenance through the ordinary launch and SEND
//! admission/dispatch path.

use super::*;
use crate::harness_capabilities::HarnessCapabilities;
use eliot_core::ErrorCode;
use eliot_store::ProviderProbeCandidate;
use std::collections::HashMap;
use tokio::sync::watch;

const PROVIDER_PROBE_TIMEOUT: Duration = Duration::from_secs(90);
const PROBE_CLEANUP_WAIT: Duration = Duration::from_secs(5);

pub(crate) struct ProviderProbeWork {
    send_command_id: Option<String>,
    agent_id: String,
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) enum RecoveryKey {
    Hold(String),
    // No shared Hold remains. Each parked Task can resume independently.
    Task(String),
}

#[derive(Default)]
pub(crate) struct ProviderRecovery {
    parked: Vec<String>,
    standalone: Option<(ProviderProbeCandidate, eliot_core::ProviderHold)>,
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
            .read(|reader| reader.model_mismatch_hold(profile, harness, snapshot))?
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
        let environment = crate::config::build_process_environment(snapshot)?;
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
            let events = self
                .inner
                .store
                .clear_changed_model_hold(&hold, &current)
                .await?;
            self.publish_locked(&events);
            events
        };
        if !events.is_empty() {
            self.signal_progress();
            self.signal_launch_wake();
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
        let agents = self.inner.store.read(|store| {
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
        });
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
            .read(|snapshot| snapshot.model_hold_target(target, command.generation));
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
        if !self
            .read_snapshot(|store| store.has_provider_attention_notices())
            .await?
        {
            return Ok(());
        }
        let policy = self.secret_policy_snapshot();
        let notices = {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let notices = store.admit_provider_attention_notices(now_ms(), &policy)?;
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

    /// Give parked Tasks first claim on their exact Hold. Standalone
    /// probes use ordinary launch capacity and claim the Hold with the SEND.
    pub(crate) async fn maintain_provider_holds(
        &self,
        reactions_enabled: bool,
    ) -> Result<HashMap<RecoveryKey, ProviderRecovery>> {
        self.maintain_provider_holds_at(reactions_enabled, now_ms()).await
    }

    async fn maintain_provider_holds_at(
        &self,
        reactions_enabled: bool,
        now: i64,
    ) -> Result<HashMap<RecoveryKey, ProviderRecovery>> {
        // Keep COMMIT and ordered bus publication together, but yield the
        // writer between independent transactions, including each sweep page.
        let (expired, unresolved, retired) = self
            .read_snapshot(move |store| {
                let mut retired = Vec::new();
                for (harness, capabilities) in HarnessCapabilities::declarations() {
                    if capabilities.retired_text_quota_holds
                        && store.has_retired_text_quota_holds(harness)?
                    {
                        retired.push(harness);
                    }
                }
                Ok((
                    store.has_expired_provider_holds(now)?,
                    store.has_unresolved_launch_probes()?,
                    retired,
                ))
            })
            .await?;
        if expired {
            let mut store = self.inner.store.admission().await;
            let events = store.release_expired_provider_holds(now, 64)?;
            self.publish_locked(&events);
            drop(store);
            if !events.is_empty() {
                self.signal_progress();
                self.signal_launch_wake();
            }
        }
        if unresolved {
            let mut store = self.inner.store.admission().await;
            let paused = store.pause_unresolved_launch_probes(now)?;
            self.publish_locked(&paused);
            drop(store);
            if !paused.is_empty() {
                self.signal_progress();
            }
        }
        for harness in retired {
            let mut store = self.inner.store.admission().await;
            let cleared = store.clear_retired_text_quota_holds(harness, now)?;
            self.publish_locked(&cleared);
            drop(store);
            if !cleared.is_empty() {
                self.signal_progress();
                self.signal_launch_wake();
            }
        }
        if self
            .read_snapshot(|store| store.task_provider_maintenance_pending())
            .await?
        {
            let mut after = None;
            loop {
                let mut store = self.inner.store.admission().await;
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Ok(HashMap::new());
                }
                let page = store.maintain_task_provider_holds(now, after)?;
                self.publish_locked(&page.events);
                drop(store);
                if !page.events.is_empty() {
                    self.signal_progress();
                    self.signal_launch_wake();
                }
                after = page.value;
                if after.is_none() {
                    break;
                }
            }
        }
        let recovery = self
            .read_snapshot(move |store| store.provider_hold_recovery(now))
            .await?;
        if let Some(plan) = recovery {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(HashMap::new());
            }
            let recovery = store.prepare_provider_hold_recovery(&plan, now)?;
            self.publish_locked(&recovery);
            drop(store);
            if !recovery.is_empty() {
                self.signal_progress();
            }
        }
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(HashMap::new());
        }
        let (tasks, candidates, mut holds) = self
            .read_snapshot(move |store| {
                let tasks = store.due_provider_tasks(now)?;
                let candidates = if reactions_enabled {
                    store.due_provider_probes(now)?
                } else {
                    Vec::new()
                };
                let scopes = candidates
                    .iter()
                    .map(|candidate| candidate.scope.clone())
                    .collect::<Vec<_>>();
                let holds = store.provider_holds_for_scopes(&scopes)?;
                Ok((tasks, candidates, holds))
            })
            .await?;

        let mut due = HashMap::<_, ProviderRecovery>::new();
        for (task, scope) in tasks {
            let key = match scope {
                Some(scope) if reactions_enabled => RecoveryKey::Hold(scope),
                Some(_) => continue,
                None => RecoveryKey::Task(task.clone()),
            };
            due.entry(key).or_default().parked.push(task);
        }
        for candidate in candidates {
            if let Some(hold) = holds.remove(&candidate.scope) {
                let key = RecoveryKey::Hold(candidate.scope.clone());
                due.entry(key).or_default().standalone = Some((candidate, hold));
            }
        }
        Ok(due)
    }

    pub(crate) async fn run_provider_probe(
        &self,
        key: RecoveryKey,
        work: ProviderRecovery,
        reactions_enabled: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = match &key {
            RecoveryKey::Hold(scope) => Some(scope.as_str()),
            RecoveryKey::Task(_) => None,
        };
        for task in work.parked {
            let mut store = self.inner.store.admission().await;
            if *shutdown.borrow() || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let events =
                store.continue_due_provider_task(&task, scope, reactions_enabled, now_ms())?;
            if !events.is_empty() {
                self.publish_locked(&events);
                self.signal_progress();
                self.signal_launch_wake();
                return Ok(());
            }
        }
        let Some((candidate, hold)) = work.standalone else {
            return Ok(());
        };
        if *shutdown.borrow() || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        let reason = if hold.uses_passive_quota_readback() {
            match self.recheck_quota_hold(&hold).await {
                Ok(Some(true)) => return Ok(()),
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
            }
        } else if hold
            .source
            .as_ref()
            .is_some_and(|source| !HarnessCapabilities::of(&source.harness).provider_probe)
        {
            "probe_unsupported"
        } else {
            match self.start_provider_probe(&candidate, &hold).await {
                Ok(work) => return self.finish_provider_probe(work, shutdown).await,
                Err(error) => {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "provider.hold_probe_deferred",
                        &[("scope", candidate.scope.as_str())],
                        Some(&error),
                    );
                    match error.code.as_str() {
                        "not_found" | "unavailable" => "profile_unavailable",
                        "unsupported" => "probe_unsupported",
                        "not_allowed" | "secret_in_payload" | "invalid" => "unsafe_profile",
                        _ => "probe_admission_failed",
                    }
                }
            }
        };

        let deferred = self.inner.store.defer_provider_probe(&hold, reason).await?;
        self.publish_locked(&deferred);
        if !deferred.is_empty() {
            self.signal_progress();
        }
        Ok(())
    }

    /// None means the retained source no longer identifies a quota target.
    async fn recheck_quota_hold(&self, hold: &eliot_core::ProviderHold) -> Result<Option<bool>> {
        let Some(agent) = self
            .inner
            .store
            .read(|snapshot| snapshot.quota_hold_target(hold, now_ms()))?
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

        let released = self
            .inner
            .store
            .clear_observed_quota_hold(hold, projection.observed_at_ms, now)
            .await?;
        self.publish_locked(&released);
        if released.is_empty() {
            return Ok(Some(false));
        }
        self.signal_progress();
        self.signal_launch_wake();
        Ok(Some(true))
    }

    async fn start_provider_probe(
        &self,
        candidate: &ProviderProbeCandidate,
        hold: &eliot_core::ProviderHold,
    ) -> Result<ProviderProbeWork> {
        let profile_id = candidate.profile.as_str();
        let retained = if candidate.route.is_none()
            && let Some(source) = &hold.source
            && profile_id == crate::adhoc::adhoc_profile_name(&source.harness)
        {
            Some(
                self.inner
                    .store
                    .read(|snapshot| {
                        snapshot.retained_route_probe_profile(
                            &candidate.scope,
                            profile_id,
                            &source.harness,
                        )
                    })?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unavailable,
                            "ad hoc probe has no retained profile for the exact Hold scope",
                        )
                    })?,
            )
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
                .read(|snapshot| snapshot.selected_route(&binding.route_id))?;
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
                    .read(|snapshot| snapshot.check_route_qualification(&qualification))?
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
            let profile = self.task_process_profile(binding, executable)?;
            self.resolve_task_profile(binding, profile).await?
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
        let admission = self.admit_prepared_owner_submission(prepared).await?;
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

    pub(crate) async fn recover_ended_provider_probes(
        &self,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        self.recover_custody_pages(
            shutdown,
            eliot_store::Store::ended_provider_probes,
            |agent_id| async move {
                if let Err(error) = self.cleanup_ended_provider_probe(&agent_id).await
                    && !matches!(
                        error.code,
                        ErrorCode::NativeDeleteRefused | ErrorCode::ProviderProbeArtifactUnknown
                    )
                {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.provider_probe_recovery_failed",
                        &[("agent_id", &agent_id)],
                        Some(&error),
                    );
                }
            },
        )
        .await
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
            _ => self
                .inner
                .store
                .read(|snapshot| snapshot.get_command(command_id))?,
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
            let store = self.inner.store.readers().snapshot()?;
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
            let admission = self.admit_prepared_owner_submission(prepared).await?;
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
        use crate::rpc_latency::ProbeWrite;
        let key = agent_id.to_owned();
        let current = self
            .read_snapshot(move |store| store.get_agent(&key))
            .await?;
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
            native_subtree: false,
            native_subtree_generation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent_id.to_owned(),
        };
        request.validate()?;
        let agent = agent_id;
        let deadline = tokio::time::Instant::now() + PROBE_CLEANUP_WAIT;
        let tree = loop {
            // Inspection commits no effects. Wait for source/process custody
            // to drain before reserving the one real deletion.
            let inspected = async {
                let key = agent.to_owned();
                let (reconcile, git_generation) = self
                    .read_snapshot(move |store| store.ended_provider_probe_work(&key))
                    .await?;
                if reconcile {
                    let events = self.inner.store.apply(ProbeWrite::Reconcile(agent)).await?;
                    self.publish_locked(&events);
                }
                if let Some(generation) = git_generation {
                    let events = self
                        .inner
                        .store
                        .apply(ProbeWrite::CloseGit(agent, generation))
                        .await?;
                    self.publish_locked(&events);
                }
                let path = self.inner.data_root.join("eliot.db");
                let id = request.id.clone();
                let agent = agent.to_owned();
                tokio::task::spawn_blocking(move || {
                    eliot_store::Store::inspect_provider_probe_delete(&path, &id, &agent, now_ms())
                })
                .await
                .map_err(|_| Error::new(ErrorCode::Internal, "probe delete inspection failed"))?
            }
            .await;
            match inspected {
                Ok(tree) => break tree,
                // The shared native custody scan owns readback for probes too.
                // Do not start a second reader from the deletion retry loop.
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
        };
        let agents = match tree {
            Some(agents) => agents,
            None => {
                // Only the writer can finish a pending receipt.
                let (replay, agents) = self.inspect_agent_delete(&request.id, agent, None).await?;
                if replay.is_some() {
                    return Ok(());
                }
                agents
            }
        };
        self.delete_inspected_agents(request, agents).await?;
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
                let store = self.inner.store.readers().snapshot()?;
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

#[cfg(test)]
#[tokio::test]
async fn provider_maintenance_ignores_pending_clocks_until_exact_reset() {
    use crate::bus::Bus;
    use crate::rpc_latency::{RpcLatencies, StoreLock};
    use eliot_store::{ProjectionReaders, Store};
    use std::sync::Arc;

    crate::register_test_harness_metadata();
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let root = Scratch(std::env::temp_dir().join(format!(
        "swarm-provider-clocks-{}", ulid::Ulid::generate()
    )));
    std::fs::create_dir_all(&root.0).unwrap();
    let path = root.0.join("eliot.db");
    let mut store = Store::open(&path).unwrap();
    let (before, reset, future) = (10_000, 20_000, 30_000);
    let scopes: Vec<String> = ["account:codex.clock-future", "account:retained", "account:codex.clock-reset"]
        .into_iter().map(str::to_owned).collect();
    store.fixture_provider_hold_clocks(&scopes[0], "outage", None, Some(future)).unwrap();
    store.fixture_provider_hold_clocks(&scopes[1], "auth", None, None).unwrap();
    store.fixture_provider_hold_clocks(&scopes[2], "rate_limit", Some(reset), None).unwrap();
    let store = Arc::new(StoreLock::new(store, ProjectionReaders::new(path)));
    let bus = Bus::new(64);
    let mut events = bus.subscribe();
    let (router, _workspaces) = Router::new(
        root.0.clone(),
        ulid::Ulid::generate().to_string(),
        Arc::clone(&store),
        bus,
        crate::config::MailConfig::default(),
        &crate::config::DaemonConfig::default(),
        None,
    ).unwrap();
    let mut progress = router.progress_receiver();
    let mut launch = router.inner.launch_wake.subscribe();
    let hold_counts = || RpcLatencies::default().report(&store)
        .store_writer_holds.into_iter().map(|site| site.hold_us.count).sum::<u64>();
    assert!(!store.read(|s| s.has_expired_provider_holds(before)).unwrap());
    assert!(store.read(|s| s.has_expired_provider_holds(reset)).unwrap());
    let initial_holds = hold_counts();
    for _ in 0..3 {
        assert!(router.maintain_provider_holds_at(true, before).await.unwrap().is_empty());
    }
    assert_eq!(hold_counts(), initial_holds, "future/reset/NULL holds acquired a writer");
    assert!(!progress.has_changed().unwrap());
    assert!(!launch.has_changed().unwrap());
    assert!(matches!(events.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

    // Advance the observation clock, not the retained rows or writer.
    let before_due = hold_counts();
    assert!(router.maintain_provider_holds_at(true, reset).await.unwrap().is_empty());
    assert_eq!(hold_counts(), before_due + 1);
    assert!(progress.has_changed().unwrap());
    assert!(launch.has_changed().unwrap());
    progress.borrow_and_update();
    launch.borrow_and_update();
    let event = events.try_recv().unwrap();
    assert_eq!(event.kind, "provider.hold_cleared");
    assert_eq!(event.data["scope"].as_str(), Some(scopes[2].as_str()));
    assert_eq!(event.data["reason"], "provider_reset_elapsed");
    assert!(matches!(events.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

    let retained = store.read(|s| s.provider_holds_for_scopes(&scopes)).unwrap();
    assert_eq!(retained.len(), 2);
    assert_eq!(retained[&scopes[0]].next_probe_at, Some(future));
    assert_eq!(retained[&scopes[1]].retry_after, None);
    assert!(!retained.contains_key(&scopes[2]));
    assert!(router.maintain_provider_holds_at(true, reset + 1).await.unwrap().is_empty());
    assert_eq!(hold_counts(), before_due + 1, "settled reset reacquired writer");
    assert!(!progress.has_changed().unwrap());
    assert!(!launch.has_changed().unwrap());
}

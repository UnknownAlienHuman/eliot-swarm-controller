//! A bounded read-only plugin instance, independent of every Agent identity.
use super::native_reader::{READER_CLOSE_BUDGET, ReaderTransport};
use super::{
    AgentKey, PluginHost, build_process_environment, metadata_secret_snapshot, redact_native_error,
    require_proxy_capability, signal_progress,
};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result, SecretPolicy, StderrSource,
    api::{
        DiscoverPage, HarnessCapabilities, TurnResolveStatus, harness::NativeArchiveBinding,
        is_supported_harness,
    },
};
use eliot_plugin::protocol::{
    ModelCatalogue, ModelListParams, ModelListPart, NativeArchiveParams, NativeDeleteEvidence,
    NativeDeleteParams, NativeTurnEvidenceRequest, ProfileStoreParams, ProfileStoreResult,
    RetiredNativeStore,
};
use eliot_plugin::sync::LockExt;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, oneshot, watch},
    time::Instant,
};
use ulid::Ulid;

pub(super) const MAX_READERS: usize = 4;
// Launch preparation is independent of interactive discovery. Bound active
// read-only helpers while admitted commands wait fairly instead of refusing.
pub(super) const MAX_LAUNCH_READERS: usize = 32;
/// How long a catalogue or quota read waits for an interactive reader slot.
const DISCOVERY_SLOT_WAIT: Duration = Duration::from_secs(8);
const MAX_CURSOR_BYTES: usize = 16 * 1024;
const MAX_PAGE_BYTES: usize = 900 * 1024;

/// The interactive readers are at their in-flight bound.
fn readers_busy() -> Error {
    Error::new(
        ErrorCode::Busy,
        "metadata_readers in-flight bound reached (limit=4)",
    )
    .with_where("router.dispatch.discovery_readers")
    .with_origin(
        eliot_core::FailureOrigin::Swarm,
        "discovery readers at their in-flight bound",
    )
}

pub(super) struct Reader {
    _slot: OwnedSemaphorePermit,
    stop: watch::Sender<Option<Instant>>,
    done: watch::Receiver<ReaderCleanup>,
    quota_source: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReaderCleanup {
    Pending,
    Confirmed,
    Unknown,
}

type ReaderRegistration = (
    String,
    watch::Receiver<Option<Instant>>,
    watch::Sender<ReaderCleanup>,
);

struct MetadataRead<T> {
    result: Result<T>,
    cleanup: ReaderCleanup,
}

#[derive(Default)]
pub(super) struct TurnEvidence {
    pub(super) outcome: Option<TurnResolveStatus>,
    pub(super) matched_turn_id: Option<String>,
}

impl PluginHost {
    pub(crate) async fn probe_external_task_session(
        &self,
        profile: Value,
        workspace: &str,
        native: &eliot_core::TaskNativeSession,
        model: &str,
    ) -> Result<()> {
        let environment = Value::Object(build_process_environment(&profile)?);
        let payload = json!({
            "profile": profile,
            "target_environment": environment,
            "workspace": workspace,
            "native": native,
            "model": model,
        });
        let registration = self.register_metadata_reader()?;
        self.spawn_metadata_reader(registration, move |host, mut stop| async move {
            const METHOD: &str = "task.external_probe";
            let harness = profile["harness"].as_str().unwrap_or_default();
            let opened = host
                .open_discovery_reader(
                    &AgentKey {
                        id: "task-external-probe".to_owned(),
                        generation: 0,
                    },
                    harness,
                    &profile,
                    &environment,
                )
                .await;
            match opened.result {
                Ok(mut reader) => {
                    let read = async {
                        let manifest = reader.initialize(harness).await?;
                        require_proxy_capability(&profile, &manifest)?;
                        let expected = json!({"released": true, "native": payload["native"]});
                        let value = reader.client.call(METHOD, payload).await?;
                        if value != expected {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Muse returned an invalid custody response",
                            ));
                        }
                        Ok(())
                    };
                    let result = tokio::select! {
                        result = read => result,
                        _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "Muse custody probe was cancelled")),
                    };
                    let closure = reader
                        .close_until(&host, metadata_reader_close_deadline(&stop))
                        .await;
                    MetadataRead {
                        result: require_reader_cleanup(result, closure.closed, METHOD),
                        cleanup: cleanup_state(closure.closed),
                    }
                }
                Err(error) => failed_metadata_open(error, opened.cleanup_confirmed, METHOD),
            }
        })
            .await
            .map_err(|_| Error::new(ErrorCode::Unavailable, "Muse custody probe stopped"))?
    }

    /// Skip generations whose native history reader already refused support.
    pub(crate) async fn historical_turn_evidence(
        &self,
        turn: &eliot_store::HistoricalTurn,
    ) -> Option<Result<Option<TurnResolveStatus>>> {
        let key = (turn.agent.id.clone(), turn.generation);
        let refusals = &self.state.turn_history_unsupported;
        if refusals.lock_recover().contains_key(&key) {
            return None;
        }
        let request = NativeTurnEvidenceRequest {
            native_scope: turn.native_scope.clone(),
            native_ref: turn.native_ref.clone(),
            turn_id: turn.turn_id.clone(),
            target_environment: history_environment(&turn.profile),
            profile: turn.profile.clone(),
            detector_op_id: None,
        };
        let result = self
            .native_turn_evidence("native.turn_evidence", request)
            .await;
        if matches!(&result, Err(error) if error.code.as_str() == "stand_codex_login_unsupported") {
            refusals.lock_recover().insert(key);
        }
        Some(result.map(|evidence| evidence.outcome))
    }

    pub(super) async fn task_turn_evidence(
        &self,
        target: &eliot_store::TaskTerminalReadback,
        detector_op_id: Option<&str>,
    ) -> Result<TurnEvidence> {
        let capabilities = HarnessCapabilities::of(&target.harness);
        let Some(store) = capabilities.frozen_store_environment else {
            return Ok(TurnEvidence::default());
        };
        let mut profile = json!({"harness": target.harness, "pass_env": store.selectors});
        if let Some(executable) = &target.executable {
            profile["cmd"] = json!(executable.path);
        }
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.state.stand_store_root.as_deref(),
        )?;
        let request = NativeTurnEvidenceRequest {
            native_scope: target.native_scope.clone(),
            native_ref: target.native_ref.clone(),
            turn_id: target.turn_id.clone(),
            target_environment: history_environment(&profile),
            profile,
            detector_op_id: detector_op_id.map(str::to_owned),
        };
        self.native_turn_evidence("task.turn_evidence", request)
            .await
    }

    async fn native_turn_evidence(
        &self,
        method: &'static str,
        request: NativeTurnEvidenceRequest,
    ) -> Result<TurnEvidence> {
        let registration = self.register_metadata_reader()?;
        self.spawn_metadata_reader(registration, move |host, stop| async move {
            host.read_historical_turn(method, request, stop).await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Native history reader stopped"))?
    }

    async fn read_historical_turn(
        &self,
        method: &'static str,
        request: NativeTurnEvidenceRequest,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<TurnEvidence> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Ok(TurnEvidence::default()),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let harness = request.profile["harness"].as_str().unwrap_or_default();
        let key = AgentKey {
            id: "turn-evidence".to_owned(),
            generation: 0,
        };
        let opened = if method == "task.turn_evidence" {
            self.open_task_turn_reader(&key, harness, &request.profile, &request.target_environment)
                .await
        } else {
            self.open_reader_with_cleanup(
                &key,
                harness,
                &request.profile,
                &request.target_environment,
            )
            .await
        };
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => return failed_metadata_open(error, opened.cleanup_confirmed, method),
        };
        let read = async {
            reader.initialize(harness).await?;
            let payload = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Invalid, "Could not encode turn history binding")
            })?;
            let reply = reader.client.call(method, payload).await?;
            reject_reserved_metadata(&reply, &reader.metadata_secrets, method)?;
            if reply["native_scope"].as_str() != Some(request.native_scope.as_str())
                || reply["native_ref"].as_str() != Some(request.native_ref.as_str())
                || reply["turn_id"].as_str() != Some(request.turn_id.as_str())
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Native history reply changed its binding",
                ));
            }
            if let Some(op_id) = &request.detector_op_id {
                if reply["detector_op_id"].as_str() != Some(op_id.as_str()) {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Native history reply changed its detector operation",
                    ));
                }
                let matched_turn_id = match reply.get("matched_turn_id") {
                    Some(Value::Null) => None,
                    Some(Value::String(turn))
                        if eliot_plugin::turn_readback::is_native_uuid(turn)
                            && turn != &request.turn_id =>
                    {
                        Some(turn.clone())
                    }
                    _ => {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Native history returned an invalid detector turn",
                        ));
                    }
                };
                return Ok(TurnEvidence {
                    matched_turn_id,
                    ..TurnEvidence::default()
                });
            }
            let outcome = reply.get("outcome").ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Native history omitted its outcome",
                )
            })?;
            let outcome = serde_json::from_value(outcome.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Native history outcome is malformed",
                )
            })?;
            Ok(TurnEvidence {
                outcome,
                ..TurnEvidence::default()
            })
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "Native history reader was cancelled")),
        };
        let closure = reader
            .close_until(self, metadata_reader_close_deadline(&stop))
            .await;
        MetadataRead {
            result: require_reader_cleanup(result, closure.closed, method),
            cleanup: cleanup_state(closure.closed),
        }
    }

    pub(crate) fn close_discovery_admission(&self) {
        // Shares the registration lock, so shutdown cannot miss a reader that
        // passed the Router check immediately before its admission mode changed.
        let _readers = self.state.readers.lock_recover();
        self.state.discovery_closed.store(true, Ordering::SeqCst);
        self.state.reader_slots.close();
        self.state.launch_reader_slots.close();
    }

    pub(crate) fn reader_count(&self) -> usize {
        metadata_reader_count(&self.state.readers)
    }

    pub(crate) async fn cancel_discoveries(&self) -> bool {
        let close_until = Instant::now() + READER_CLOSE_BUDGET;
        let readers = {
            let readers = self.state.readers.lock_recover();
            self.state.discovery_closed.store(true, Ordering::SeqCst);
            self.state.reader_slots.close();
            self.state.launch_reader_slots.close();
            readers
                .values()
                .map(|reader| (reader.stop.clone(), reader.done.clone()))
                .collect()
        };
        cancel_metadata_readers(readers, close_until).await
    }

    pub(crate) async fn discover(
        &self,
        profile: Value,
        native_scope: Option<String>,
        cursor: Option<String>,
        archived: bool,
        limit: usize,
    ) -> Result<Value> {
        if !(1..=1_000).contains(&limit) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "discovery limit must be 1..=1000",
            ));
        }
        for (name, value, max) in [
            ("scope", native_scope.as_deref(), 512),
            ("cursor", cursor.as_deref(), MAX_CURSOR_BYTES),
        ] {
            if value.is_some_and(|value| {
                value.is_empty() || value.len() > max || value.chars().any(char::is_control)
            }) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("invalid discovery {name}"),
                ));
            }
        }
        if !HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default())
            .native_discovery
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "profile does not support discovery",
            ));
        }
        // Resolved values are transported only to this owned process. No Agent
        // credentials or Store rows are created by discovery.
        let environment = Value::Object(build_process_environment(&profile)?);
        let registration = self.register_metadata_reader()?;
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_subject_page(
                profile,
                environment,
                native_scope,
                cursor,
                archived,
                limit,
                stop_rx,
            )
            .await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "discovery reader stopped"))?
    }

    /// Archive one terminal native session through the harness's own
    /// documented method (Codex `thread/archive`, OpenCode
    /// `DELETE /api/session/{id}` on the retained per-Agent store). A
    /// dedicated metadata reader calls `native.archive` with no turn and no
    /// inference. Every other harness stays `unsupported` without spawning
    /// a reader, and the caller keeps the session. Never deletes raw native
    /// store files.
    pub(crate) async fn archive_native_session(
        &self,
        profile: Value,
        native_ref: &str,
        agent: &eliot_core::Agent,
    ) -> Result<()> {
        self.run_native_archive(profile, native_ref, agent, false)
            .await
            .map(|_| ())
    }

    pub(crate) async fn verify_retired_native_store(
        &self,
        agent: &eliot_core::Agent,
    ) -> Result<RetiredNativeStore> {
        let native_ref = agent.native_ref.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired session binding is missing",
            )
        })?;
        self.run_native_archive(agent.profile_snapshot.clone(), native_ref, agent, true)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "retired store proof is missing",
                )
            })
    }

    async fn run_native_archive(
        &self,
        profile: Value,
        native_ref: &str,
        agent: &eliot_core::Agent,
        verify_retired_store: bool,
    ) -> Result<Option<RetiredNativeStore>> {
        if HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default())
            .native_archive
            .is_none()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "native archive needs a codex or opencode profile",
            ));
        }
        if native_ref.is_empty()
            || native_ref.len() > 512
            || native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native session reference is invalid",
            ));
        }
        let environment = Value::Object(build_process_environment(&profile)?);
        let registration = self.register_metadata_reader()?;
        let native_ref = native_ref.to_owned();
        let agent = agent.clone();
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_archive(
                profile,
                environment,
                native_ref,
                &agent,
                verify_retired_store,
                stop_rx,
            )
            .await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "archive reader stopped"))?
    }

    /// Permanently delete one retained native session of a terminal
    /// Swarm-created Agent through the harness's own supported mechanism
    /// (Codex `thread/delete`, Antigravity `agy conversations clean`,
    /// OpenCode `DELETE /api/session/{id}`, Claude's retained transcript
    /// file). A dedicated metadata reader calls `native.delete` with no
    /// turn and no inference. Harnesses without a delete surface stay
    /// `unsupported` without spawning a reader, and the caller keeps the
    /// session. Never deletes raw native store files. The returned references
    /// prove effects only in the separately verified native scope.
    pub(crate) async fn delete_native_session(
        &self,
        profile: Value,
        native_scope: &str,
        native_ref: &str,
        agent: &eliot_core::Agent,
    ) -> Result<NativeDeleteEvidence> {
        self.run_native_delete(profile, native_scope, native_ref, agent)
            .await
    }

    async fn run_native_delete(
        &self,
        profile: Value,
        native_scope: &str,
        native_ref: &str,
        agent: &eliot_core::Agent,
    ) -> Result<NativeDeleteEvidence> {
        if !HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default()).native_delete {
            return Err(Error::new(
                ErrorCode::NoNativeDelete,
                "harness has no native delete method",
            ));
        }
        if native_ref.is_empty()
            || native_ref.len() > 512
            || native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native session reference is invalid",
            ));
        }
        let binding =
            HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default()).native_archive;
        let not_dispatched = |error: Error| {
            if binding == Some(NativeArchiveBinding::FrozenStore) {
                Error::new(ErrorCode::NativeDeleteRefused, *error.message)
            } else {
                error
            }
        };
        let environment =
            Value::Object(build_process_environment(&profile).map_err(not_dispatched)?);
        let registration = self.register_metadata_reader().map_err(not_dispatched)?;
        let native_scope = native_scope.to_owned();
        let native_ref = native_ref.to_owned();
        let agent = agent.clone();
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_delete(
                profile,
                environment,
                native_scope,
                native_ref,
                &agent,
                stop_rx,
            )
            .await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "delete reader stopped"))?
    }

    /// Reuse the native adapter's start-plan validator in a tracked reader.
    /// This advisory lane cannot publish Agent facts or dispatch a native start.
    /// Git roots are resolved only after the real start re-verifies its checkout.
    pub(crate) async fn validate_retained_start(
        &self,
        mut agent: eliot_core::Agent,
        source_state: Option<Value>,
    ) -> Result<()> {
        let is_resume = source_state.is_some();
        let caps = HarnessCapabilities::of(&agent.harness);
        let (overlay, rules_receipt) = {
            let store = self.state.store.lock().await;
            let overlay = if is_resume && caps.resume_config {
                store.get_agent_config_current(&agent.id, agent.generation)?
            } else {
                None
            };
            let delivery = caps.owner_rules_delivery;
            let rules = store
                .get_agent_owner_rules_delivery(&agent.id)?
                .filter(|receipt| {
                    delivery != eliot_core::api::OwnerRulesDeliveryMethod::FirstInput
                        && receipt.method == delivery
                });
            (overlay, rules)
        };
        let owner_rules = rules_receipt
            .map(|receipt| {
                let policy = SecretPolicy::new(self.state.secrets.lock_recover().iter());
                crate::config::settings::owner_rules_for_delivery(
                    &self.state.data_root,
                    &receipt.digest,
                    &policy,
                )
            })
            .transpose()?;
        if is_resume {
            agent.generation = agent.generation.checked_add(1).ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "no successor generation for readiness probe",
                )
            })?;
        }
        let (environment, mcp) = super::build_target_environment(
            &self.state.data_root,
            self.state.stand_store_root.as_deref(),
            &agent,
            &Ulid::generate().to_string(),
            false,
        )?;
        let mut params = eliot_core::AgentStartParams::new(
            &agent.id,
            agent.generation,
            Ulid::generate().to_string(),
        );
        params.profile = Some(super::start_wire_profile(&agent));
        params.workspace = agent.workspace.clone();
        params.target_environment = Some(environment.clone());
        params.mcp_environment = if caps.data_root_only_mcp {
            Some(super::data_root_only_mcp_environment(&mcp)?)
        } else {
            Some(mcp)
        };
        params.agent_mcp_url = self.state.agent_mcp_url.clone();
        params.owner_rules = owner_rules;
        params.pass_agent_identity_to_shell = Some(
            agent
                .profile_snapshot
                .get("pass_agent_identity_to_shell")
                .and_then(Value::as_bool)
                .unwrap_or(true),
        );
        if is_resume {
            params.resume_from =
                Some(json!({"native_scope":agent.native_scope,"native_ref":agent.native_ref}));
            params.source_state = source_state;
        }
        if let Some(overlay) = overlay {
            params.model_override = overlay.model;
            params.effort_override = if caps.effort { overlay.effort } else { None };
            params.config_revision = Some(overlay.revision);
        }
        let registration = self.wait_metadata_reader().await?;
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_start_plan(agent.harness, environment, params, is_resume, stop_rx)
                .await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "start-plan reader stopped"))?
    }

    async fn read_start_plan(
        &self,
        harness: String,
        environment: Value,
        mut params: eliot_core::AgentStartParams,
        is_resume: bool,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<()> {
        let method = "agent.validate_start";
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Unknown,
                    "start-plan reader cancelled before opening",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let profile = params.profile.clone().unwrap_or_default();
        let opened = self
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "update-plan".to_owned(),
                    generation: 0,
                },
                &harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => return failed_metadata_open(error, opened.cleanup_confirmed, method),
        };
        let result = tokio::select! {
            result = async {
                let manifest = reader.initialize(&harness).await?;
                require_proxy_capability(&profile, &manifest)?;
                let verb = if is_resume { "resume" } else { "launch" };
                if !manifest.verbs.iter().any(|value| value == verb) {
                    return Err(Error::new(ErrorCode::Unsupported, "adapter has no matching managed start verb"));
                }
                params.source_plan = manifest.sources.get("controlled").map(|plan| json!(plan));
                let wire = serde_json::to_value(params).map_err(|_| Error::new(ErrorCode::Unknown, "cannot encode start plan"))?;
                let reply = reader.client.call(method, wire).await?;
                if reply != json!({"validated":true}) {
                    return Err(Error::new(ErrorCode::Unknown, "adapter did not confirm startup validation"));
                }
                Ok(())
            } => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Unknown, "start-plan reader cancelled")),
        };
        let secrets = reader.secrets.clone();
        let closure = reader
            .close_until(self, metadata_reader_close_deadline(&stop))
            .await;
        let result = require_reader_cleanup(result, closure.closed, method)
            .map_err(|error| redact_native_error(error, &secrets));
        MetadataRead {
            result,
            cleanup: if closure.closed {
                ReaderCleanup::Confirmed
            } else {
                ReaderCleanup::Unknown
            },
        }
    }

    pub(crate) async fn profile_store(
        &self,
        profile: Value,
        workspace: &str,
    ) -> Result<ProfileStoreResult> {
        if HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default())
            .frozen_store_environment
            .is_none()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "profile.store requires a Codex profile",
            ));
        }
        if profile.get("pass_env_values").is_none() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "legacy native store inputs cannot be reselected",
            ));
        }
        if !std::path::Path::new(workspace).is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "profile.store requires the prepared workspace",
            ));
        }
        let environment = Value::Object(build_process_environment(&profile)?);
        let params = ProfileStoreParams {
            profile,
            target_environment: environment,
            workspace: workspace.to_owned(),
        };
        let registration = self.wait_metadata_reader().await?;
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_profile_store(params, stop_rx).await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "profile.store reader stopped"))?
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// metadata reader calls the harness's own `model.list` with no session,
    /// no turn and no inference. The caller supplies a frozen profile
    /// snapshot (ad-hoc or named) whose `cmd` names the native executable.
    pub(crate) async fn models(
        &self,
        profile: Value,
        environment: Value,
        workspace: Option<String>,
        deadline: Instant,
    ) -> Result<ModelCatalogue> {
        self.read_models(profile, environment, workspace, deadline, false)
            .await
    }

    pub(crate) async fn qualify_cyber_access_program(
        &self,
        profile: Value,
        environment: Value,
        deadline: Instant,
    ) -> Result<()> {
        self.read_models(profile, environment, None, deadline, true)
            .await?;
        Ok(())
    }

    pub(crate) async fn qualify_task_hook_config(
        &self,
        profile: Value,
        environment: Value,
        deadline: Instant,
    ) -> Result<Option<[u8; 32]>> {
        let slot = tokio::time::timeout_at(deadline, self.discovery_slot())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())??;
        let registration = self.register_metadata_reader_slot(slot, None)?;
        self.spawn_metadata_reader(registration, move |host, mut stop| async move {
            const METHOD: &str = "task.hooks.qualify";
            let harness = profile["harness"].as_str().unwrap_or_default();
            let opened = host
                .open_reader_with_cleanup(
                    &AgentKey {
                        id: "task-hook-qualification".into(),
                        generation: 0,
                    },
                    harness,
                    &profile,
                    &environment,
                )
                .await;
            match opened.result {
                Ok(mut reader) => {
                    let read = async {
                        let manifest = reader.initialize(harness).await?;
                        require_proxy_capability(&profile, &manifest)?;
                        let request =
                            json!({"profile": profile, "target_environment": environment});
                        let value = reader.client.call(METHOD, request).await?;
                        reject_reserved_metadata(&value, &reader.metadata_secrets, METHOD)?;
                        serde_json::from_value(value["configuration_digest"].clone()).map_err(
                            |_| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "Task hook proof is malformed",
                                )
                            },
                        )
                    };
                    let result = tokio::select! {
                        result = read => result,
                        _ = stop.changed() =>
                            Err(Error::new(ErrorCode::Cancelled, "Task hook qualification cancelled")),
                    };
                    host.close_metadata_reader(reader, &stop, result, METHOD)
                        .await
                }
                Err(error) => failed_metadata_open(error, opened.cleanup_confirmed, METHOD),
            }
        })
        .await.map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "Task hook qualification reader stopped",
            )
        })?
    }

    async fn read_models(
        &self,
        profile: Value,
        environment: Value,
        workspace: Option<String>,
        deadline: Instant,
        qualify_cyber_access_program: bool,
    ) -> Result<ModelCatalogue> {
        let Some(harness) = profile
            .get("harness")
            .and_then(Value::as_str)
            .filter(|harness| is_supported_harness(harness))
        else {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "harness.models needs a codex, claude, muse, opencode or antigravity profile",
            ));
        };
        let options = HarnessCapabilities::of(harness).model_reader;
        let request = ModelListParams {
            target_environment: Some(environment),
            profile,
            workspace,
            part: ModelListPart::Models,
            qualify_cyber_access_program,
        };
        let slot = tokio::time::timeout_at(deadline, self.discovery_slot())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())??;
        let registration = self.register_metadata_reader_slot(slot, None)?;
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_model_catalogue(request, stop_rx).await
        })
        .await
        .map_err(|_| {
            Error::new(
                options
                    .interruption_code
                    .cloned()
                    .unwrap_or(ErrorCode::Unavailable),
                "model.list reader stopped",
            )
        })?
    }

    /// Read-only native account quota for `harness.quota`. A dedicated
    /// metadata reader calls the harness's own `quota.read` with no session,
    /// no turn and no inference. Each adapter owns its native read and
    /// response translation.
    pub(crate) async fn quota(
        &self,
        profile: Value,
        environment: Value,
        quota_source: Option<String>,
        deadline: Instant,
    ) -> Result<Value> {
        if !profile
            .get("harness")
            .and_then(Value::as_str)
            .is_some_and(is_supported_harness)
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "harness.quota needs a supported native profile",
            ));
        }
        let conflict = || {
            quota_source.as_deref().and_then(|source| {
                quota_reader_conflict(&self.state.readers.lock_recover(), source)
            })
        };
        if let Some(error) = conflict() {
            return Err(error);
        }
        let slot = tokio::time::timeout_at(deadline, self.discovery_slot())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())
            .and_then(std::convert::identity)
            .map_err(|error| conflict().unwrap_or(error))?;
        let registration = self.register_metadata_reader_slot(slot, quota_source)?;
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_quota(profile, environment, deadline, stop_rx)
                .await
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "quota.read ended without a process closure receipt",
            )
        })?
    }

    async fn read_quota(
        &self,
        profile: Value,
        environment: Value,
        deadline: Instant,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<Value> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "quota.read was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        if let Err(error) = require_quota_read_time(deadline) {
            return MetadataRead {
                result: Err(error),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let harness = harness.to_owned();
        let checked = HarnessCapabilities::of(&harness)
            .quota_readback
            .map_or("quota.read", |readback| readback.method)
            .to_owned();
        let opened = self
            .open_quota_reader(&harness, &profile, &environment, deadline)
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "quota.read");
            }
        };
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets = metadata_secret_snapshot(&profile, &environment, known);
        let read = async {
            let manifest = reader.initialize(&harness).await?;
            require_proxy_capability(&profile, &manifest)?;
            let request = serde_json::to_value(eliot_plugin::protocol::QuotaReadParams {
                profile,
                environment,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "quota.read params encoding failed"))?;
            require_quota_read_time(deadline)?;
            let value = reader.client.call("quota.read", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "quota.read")?;
            let details = value
                .get("details")
                .filter(|details| details.is_object())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "quota.read details are malformed",
                    )
                })?;
            if serde_json::to_vec(details)
                .map(|bytes| bytes.len())
                .unwrap_or(usize::MAX)
                > 8192
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "quota.read details exceed 8192 encoded bytes",
                ));
            }
            Ok(value)
        };
        // Bound the native RPCs, not the opener or close: once a process
        // exists the reader still owns its cleanup and interactive slot.
        let result = bounded_quota_rpc(deadline, &mut stop, read).await;
        let result = result.map_err(|error| {
            let message = error.message.clone();
            if message.contains(&checked) {
                error
            } else {
                error.with_message(format!("{checked}: {message}"))
            }
        });
        self.close_metadata_reader(reader, &stop, result, "quota.read")
            .await
    }

    async fn read_archive(
        &self,
        profile: Value,
        environment: Value,
        native_ref: String,
        agent: &eliot_core::Agent,
        verify_retired_store: bool,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<Option<RetiredNativeStore>> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "native.archive was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let harness = harness.to_owned();
        let opened = self
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "native-archive".to_owned(),
                    generation: 0,
                },
                &harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "native.archive");
            }
        };
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets = metadata_secret_snapshot(&profile, &environment, known);
        let workspace_bound = HarnessCapabilities::of(&harness).native_archive
            == Some(NativeArchiveBinding::Workspace);
        let mut archive_dispatched = false;
        let read = async {
            let manifest = reader.initialize(&harness).await?;
            require_proxy_capability(&profile, &manifest)?;
            // The OpenCode reader proves its served store derives this exact
            // retained scope before the delete; the workspace binds the
            // server's directory context and the prepared environment allows
            // its native process to start. Codex pins its store through the
            // frozen binding inside the profile.
            let request = NativeArchiveParams {
                verify_retired_store,
                target_environment: Some(if workspace_bound {
                    environment
                } else {
                    history_environment(&profile)
                }),
                profile,
                native_ref,
                agent_id: workspace_bound.then(|| agent.id.clone()),
                native_scope: workspace_bound
                    .then(|| agent.native_scope.clone())
                    .flatten(),
                workspace: workspace_bound.then(|| agent.workspace.clone()).flatten(),
            };
            let request = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Invalid, "native.archive params cannot encode")
            })?;
            archive_dispatched = true;
            let value = reader.client.call("native.archive", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "native.archive")?;
            let archived = value
                .get("archived")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "native.archive result is malformed",
                    )
                })?;
            if !archived {
                return Err(Error::new(
                    ErrorCode::NativeArchiveFailed,
                    "native archive did not confirm the session",
                ));
            }
            if verify_retired_store {
                let proof = value.get("retired_store").cloned().ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "retired store proof is missing",
                    )
                })?;
                return serde_json::from_value(proof).map(Some).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "retired store proof is malformed",
                    )
                });
            }
            Ok(None)
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "native.archive was cancelled")),
        };
        let result = result.map_err(|error| {
            let refused = workspace_bound && error.code == ErrorCode::NativeArchiveRefused;
            let error = if archive_dispatched && !refused && !verify_retired_store {
                Error::new(
                    ErrorCode::Unknown,
                    "native.archive may have taken effect; no replay",
                )
            } else {
                error
            };
            let message = error.message.clone();
            if message.contains("native.archive") {
                error
            } else {
                error.with_message(format!("native.archive: {message}"))
            }
        });
        self.close_metadata_reader(reader, &stop, result, "native.archive")
            .await
    }

    async fn read_delete(
        &self,
        profile: Value,
        environment: Value,
        native_scope: String,
        native_ref: String,
        agent: &eliot_core::Agent,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<NativeDeleteEvidence> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "native.delete was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let harness = harness.to_owned();
        let opened = self
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "native-delete".to_owned(),
                    generation: 0,
                },
                &harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "native.delete");
            }
        };
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets = metadata_secret_snapshot(&profile, &environment, known);
        let native_binding = HarnessCapabilities::of(&harness).native_archive;
        let workspace_bound = native_binding == Some(NativeArchiveBinding::Workspace);
        let mut delete_dispatched = false;
        let read = async {
            let manifest = reader.initialize(&harness).await?;
            require_proxy_capability(&profile, &manifest)?;
            // Mirror the archive reader setup: a workspace-bound harness
            // gets the full environment with the Agent workspace as
            // directory context; every other harness resolves its ambient
            // store from history environment. Identity always travels so
            // each plugin can verify the retained scope before deleting.
            let request = NativeDeleteParams {
                target_environment: Some(if workspace_bound {
                    environment
                } else {
                    history_environment(&profile)
                }),
                profile,
                native_ref: native_ref.clone(),
                agent_id: Some(agent.id.clone()),
                native_scope: Some(native_scope),
                workspace: agent.workspace.clone(),
            };
            let request = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Invalid, "native.delete params cannot encode")
            })?;
            delete_dispatched = true;
            let value = reader.client.call("native.delete", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "native.delete")?;
            confirmed_deleted_references(native_binding, &native_ref, &value)
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "native.delete was cancelled")),
        };
        let result = result.map_err(|error| {
            // native.delete refuses only before any native mutation
            // (protocol guarantee), on every binding: a refusal proves no
            // effect, so it passes through instead of collapsing to Unknown.
            let refused = error.code == ErrorCode::NativeDeleteRefused;
            let error = if delete_dispatched && !refused {
                Error::new(
                    ErrorCode::Unknown,
                    "native.delete may have taken effect; no replay",
                )
            } else {
                error
            };
            let message = error.message.clone();
            if message.contains("native.delete") {
                error
            } else {
                error.with_message(format!("native.delete: {message}"))
            }
        });
        self.close_metadata_reader_with(reader, &stop, result, "native.delete", |result, closed| {
            if !closed
                && native_binding == Some(NativeArchiveBinding::FrozenStore)
                && let Ok(mut evidence) = result
            {
                evidence.deleted = false;
                return Ok(evidence);
            }
            require_reader_cleanup(result, closed, "native.delete")
        })
        .await
    }

    async fn read_model_catalogue(
        &self,
        mut request: ModelListParams,
        stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<ModelCatalogue> {
        // OpenCode's two CLI operations must never share a reader lifetime:
        // closing the first Job proves its standalone server is gone before
        // starting the metadata command. Retain one admission slot throughout.
        let separate_variant_reader = request.profile["harness"].as_str().is_some_and(|harness| {
            HarnessCapabilities::of(harness)
                .model_reader
                .separate_variant_reader
        });
        let mut catalogue = self
            .read_model_catalogue_part(request.clone(), stop.clone())
            .await;
        if !separate_variant_reader
            || catalogue.result.is_err()
            || catalogue.cleanup != ReaderCleanup::Confirmed
        {
            return catalogue;
        }
        request.part = ModelListPart::Variants;
        let metadata = self.read_model_catalogue_part(request, stop).await;
        // A missing optional inventory can degrade only after proven cleanup.
        // In particular a cancelled read or unknown family cannot become success.
        if metadata.cleanup != ReaderCleanup::Confirmed
            || metadata
                .result
                .as_ref()
                .is_err_and(|error| matches!(error.code.as_str(), "unknown" | "cancelled"))
        {
            return metadata;
        }
        if let (Ok(catalogue), Ok(metadata)) = (&mut catalogue.result, metadata.result) {
            catalogue.degraded |= metadata.degraded;
            overlay_model_metadata(catalogue, &metadata);
        }
        catalogue
    }

    async fn read_model_catalogue_part(
        &self,
        request: ModelListParams,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<ModelCatalogue> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "model.list was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let profile = &request.profile;
        let environment = request.target_environment.as_ref().unwrap_or(&Value::Null);
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let harness = harness.to_owned();
        let opened = self
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "model-list".to_owned(),
                    generation: 0,
                },
                &harness,
                profile,
                environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "model.list");
            }
        };
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets = metadata_secret_snapshot(profile, environment, known);
        let read = async {
            if HarnessCapabilities::of(&harness).models_preview_auth_integrations {
                reader.create_model_catalogue_dir()?;
            }
            let manifest = reader.initialize(&harness).await?;
            require_proxy_capability(profile, &manifest)?;
            let request = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Internal, "model.list params encoding failed")
            })?;
            let value = reader.client.call("model.list", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "model.list")?;
            ModelCatalogue::decode(value, None)
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "model.list was cancelled")),
        };
        self.close_metadata_reader(reader, &stop, result, "model.list")
            .await
    }

    async fn close_metadata_reader<T>(
        &self,
        reader: ReaderTransport,
        stop: &watch::Receiver<Option<Instant>>,
        result: Result<T>,
        operation: &str,
    ) -> MetadataRead<T> {
        self.close_metadata_reader_with(reader, stop, result, operation, |result, closed| {
            require_reader_cleanup(result, closed, operation)
        })
        .await
    }

    async fn close_metadata_reader_with<T>(
        &self,
        reader: ReaderTransport,
        stop: &watch::Receiver<Option<Instant>>,
        result: Result<T>,
        operation: &str,
        finish: impl FnOnce(Result<T>, bool) -> Result<T>,
    ) -> MetadataRead<T> {
        let secrets = reader.secrets.clone();
        let close_until = metadata_reader_close_deadline(stop);
        let closure = reader.close_until(self, close_until).await;
        let result = finish(result, closure.closed);
        let result = result.map_err(|error| {
            let error = redact_native_error(
                error.with_stderr(StderrSource::Plugin, closure.stderr),
                &secrets,
            );
            crate::logging::record(
                &SecretPolicy::new(secrets.iter()),
                error.code.as_str(),
                &[("operation", operation)],
                Some(&error),
            );
            error
        });
        MetadataRead {
            result,
            cleanup: cleanup_state(closure.closed),
        }
    }

    /// One interactive reader slot for a catalogue or quota read. The
    /// desktop asks every harness's quota and the unified catalogue together
    /// when it connects, so a read waits briefly for a slot within the
    /// four-reader bound instead of failing a transient full pool (the
    /// catalogue then lacked whole harnesses). After the wait it refuses
    /// `busy`, naming `metadata_readers` and its limit.
    async fn discovery_slot(&self) -> Result<OwnedSemaphorePermit> {
        match tokio::time::timeout(
            DISCOVERY_SLOT_WAIT,
            self.state.reader_slots.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(slot)) => Ok(slot),
            Ok(Err(_)) => Err(Error::new(
                ErrorCode::Unavailable,
                "discovery admission is closed",
            )),
            Err(_) => Err(readers_busy()),
        }
    }

    fn register_metadata_reader(&self) -> Result<ReaderRegistration> {
        let slot = self
            .state
            .reader_slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                tokio::sync::TryAcquireError::Closed => {
                    Error::new(ErrorCode::Unavailable, "discovery admission is closed")
                }
                tokio::sync::TryAcquireError::NoPermits => readers_busy(),
            })?;
        self.register_metadata_reader_slot(slot, None)
    }

    // Admitted launches wait fairly before opening any metadata process. The
    // permit stays with the reader until confirmed custody closure; unknown
    // cleanup never frees capacity. Closing admission wakes all queued waiters.
    async fn wait_metadata_reader(&self) -> Result<ReaderRegistration> {
        let slot = self
            .state
            .launch_reader_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::new(ErrorCode::Unavailable, "discovery admission is closed"))?;
        self.register_metadata_reader_slot(slot, None)
    }

    fn register_metadata_reader_slot(
        &self,
        slot: OwnedSemaphorePermit,
        quota_source: Option<String>,
    ) -> Result<ReaderRegistration> {
        let id = Ulid::generate().to_string();
        let (stop_tx, stop_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(ReaderCleanup::Pending);
        let mut readers = self.state.readers.lock_recover();
        if self.state.discovery_closed.load(Ordering::SeqCst) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "discovery admission is closed",
            ));
        }
        if let Some(error) = quota_source
            .as_deref()
            .and_then(|source| quota_reader_conflict(&readers, source))
        {
            return Err(error);
        }
        readers.insert(
            id.clone(),
            Reader {
                _slot: slot,
                stop: stop_tx,
                done: done_rx,
                quota_source,
            },
        );
        Ok((id, stop_rx, done_tx))
    }

    // Keep the reader task alive after an RPC disconnect so it can close
    // and reap its process and settle custody before replying. When the
    // caller future itself goes away (launch cancel, shutdown), fire the
    // reader stop so the read aborts instead of running unbounded, then
    // release the slot once its cleanup settles.
    fn spawn_metadata_reader<T, F>(
        &self,
        (id, stop_rx, done_tx): ReaderRegistration,
        read: impl FnOnce(Self, watch::Receiver<Option<Instant>>) -> F + Send + 'static,
    ) -> oneshot::Receiver<Result<T>>
    where
        T: Send + 'static,
        F: Future<Output = MetadataRead<T>> + Send + 'static,
    {
        let stop_tx = self.state.readers.lock_recover()[&id].stop.clone();
        let host = self.clone();
        let (mut reply, response) = oneshot::channel();
        tokio::spawn(async move {
            let read = read(host.clone(), stop_rx);
            tokio::pin!(read);
            let completion = tokio::select! {
                completion = &mut read => completion,
                _ = reply.closed() => {
                    stop_tx.send_if_modified(|stop| {
                        if stop.is_some() {
                            return false;
                        }
                        *stop = Some(Instant::now() + READER_CLOSE_BUDGET);
                        true
                    });
                    read.await
                }
            };
            host.finish_metadata_reader(&id, done_tx, completion.cleanup);
            let _ = reply.send(completion.result);
        });
        response
    }

    fn finish_metadata_reader(
        &self,
        id: &str,
        done: watch::Sender<ReaderCleanup>,
        cleanup: ReaderCleanup,
    ) {
        settle_metadata_reader(&self.state.readers, id, done, cleanup);
        signal_progress(&self.state);
    }

    async fn read_profile_store(
        &self,
        params: ProfileStoreParams,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<ProfileStoreResult> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "profile.store was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = params.profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let opened = self
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "profile-store".to_owned(),
                    generation: 0,
                },
                harness,
                &params.profile,
                &params.target_environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "profile.store");
            }
        };
        if stop.borrow().is_some() {
            return self
                .close_metadata_reader(
                    reader,
                    &stop,
                    Err(Error::new(
                        ErrorCode::Cancelled,
                        "profile.store was cancelled",
                    )),
                    "profile.store",
                )
                .await;
        }
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets =
            metadata_secret_snapshot(&params.profile, &params.target_environment, known);
        let read = async {
            let manifest = reader.initialize(harness).await?;
            require_proxy_capability(&params.profile, &manifest)?;
            let request = serde_json::to_value(&params).map_err(|_| {
                Error::new(ErrorCode::Internal, "cannot encode profile.store params")
            })?;
            let value = reader.client.call("profile.store", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "profile.store")?;
            let preparation: ProfileStoreResult = serde_json::from_value(value).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "profile.store binding is malformed",
                )
            })?;
            let binding = &preparation.binding;
            if [&binding.home, &binding.root, &binding.native_scope]
                .into_iter()
                .any(|value| value.is_empty() || value.chars().any(char::is_control))
                || !std::path::Path::new(&binding.home).is_absolute()
                || !std::path::Path::new(&binding.root).is_absolute()
                || preparation
                    .catalogue_digest
                    .as_deref()
                    .is_some_and(|digest| !eliot_core::is_lowercase_hex(digest, 64))
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "profile.store binding is unverified",
                ));
            }
            Ok(preparation)
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "profile.store was cancelled")),
        };
        self.close_metadata_reader(reader, &stop, result, "profile.store")
            .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    async fn read_subject_page(
        &self,
        profile: Value,
        environment: Value,
        native_scope: Option<String>,
        cursor: Option<String>,
        archived: bool,
        limit: usize,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<Value> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "discovery was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let opened = self
            .open_discovery_reader(
                &AgentKey {
                    id: "discovery".to_owned(),
                    generation: 0,
                },
                harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "discovery");
            }
        };
        let read = async {
            let manifest = reader.initialize(harness).await?;
            require_proxy_capability(&profile, &manifest)?;
            if !manifest.features.discover {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "plugin does not advertise discovery",
                ));
            }
            let value = reader
                .client
                .call(
                    "discover",
                    json!({
                        "profile": profile, "target_environment": environment,
                        "native_scope": native_scope, "cursor": cursor,
                        "archived": archived, "limit": limit,
                    }),
                )
                .await?;
            let page = validate_page(
                &value,
                harness,
                native_scope.as_deref(),
                cursor.as_deref(),
                limit,
            )?;
            serde_json::to_value(page).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "cannot encode discovery metadata",
                )
            })
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "discovery was cancelled")),
        };
        let secrets = reader.secrets.clone();
        let metadata_secrets = reader.metadata_secrets.clone();
        let close_until = metadata_reader_close_deadline(&stop);
        let closure = reader.close_until(self, close_until).await;
        let result = require_reader_cleanup(result, closure.closed, "discovery");
        let result = match result {
            Ok(mut value) => {
                if crate::redaction::redact_value(&mut value, &metadata_secrets) {
                    Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "discovery metadata contains reserved credentials",
                    ))
                } else {
                    Ok(value)
                }
            }
            Err(error) => {
                let error = redact_native_error(
                    error.with_stderr(StderrSource::Plugin, closure.stderr),
                    &secrets,
                );
                crate::logging::record(
                    &SecretPolicy::new(secrets.iter()),
                    error.code.as_str(),
                    &[("operation", "discover")],
                    Some(&error),
                );
                Err(error)
            }
        };
        MetadataRead {
            result,
            cleanup: cleanup_state(closure.closed),
        }
    }
}

fn overlay_model_metadata(catalogue: &mut ModelCatalogue, metadata: &ModelCatalogue) {
    let by_id: HashMap<_, _> = metadata
        .models
        .iter()
        .rev()
        .map(|row| (row.id.as_str(), row))
        .collect();
    for model in &mut catalogue.models {
        if let Some(row) = by_id.get(model.id.as_str()) {
            if row.efforts.is_some() {
                model.efforts.clone_from(&row.efforts);
            }
            if row.display_name.is_some() {
                model.display_name.clone_from(&row.display_name);
            }
        }
    }
}

/// Frozen-store operations can affect multiple references. A boolean-only
/// reply is not evidence for those effects. Existing non-frozen bindings
/// retain their single-target acknowledgement.
fn confirmed_deleted_references(
    binding: Option<NativeArchiveBinding>,
    requested: &str,
    value: &Value,
) -> Result<NativeDeleteEvidence> {
    let invalid = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native.delete result is malformed",
        )
    };
    if binding != Some(NativeArchiveBinding::FrozenStore) {
        if value.get("deleted").and_then(Value::as_bool) != Some(true) {
            return Err(invalid());
        }
        return Ok(NativeDeleteEvidence {
            deleted: true,
            deleted_native_refs: vec![requested.to_owned()],
        });
    }
    let evidence: NativeDeleteEvidence =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    let ids = &evidence.deleted_native_refs;
    let seen: HashSet<_> = ids.iter().map(String::as_str).collect();
    if ids.is_empty()
        || ids.len() > 512
        || seen.len() != ids.len()
        || (evidence.deleted && !seen.contains(requested))
        || seen
            .iter()
            .any(|id| id.is_empty() || id.len() > 512 || id.chars().any(char::is_control))
    {
        return Err(invalid());
    }
    Ok(evidence)
}

/// Refuse a metadata reply that echoes a reserved credential. Discovery
/// redacts instead of refusing, so it keeps its own `redact_value` path.
fn reject_reserved_metadata(value: &Value, secrets: &[String], method: &str) -> Result<()> {
    if SecretPolicy::new(secrets.iter()).contains_value(value) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            format!("{method} metadata contains reserved credentials"),
        ));
    }
    Ok(())
}

fn metadata_reader_close_deadline(stop: &watch::Receiver<Option<Instant>>) -> Instant {
    (*stop.borrow()).unwrap_or_else(|| Instant::now() + READER_CLOSE_BUDGET)
}

fn failed_metadata_open<T>(
    error: Error,
    cleanup_confirmed: bool,
    operation: &str,
) -> MetadataRead<T> {
    MetadataRead {
        result: require_reader_cleanup(Err(error), cleanup_confirmed, operation),
        cleanup: cleanup_state(cleanup_confirmed),
    }
}

fn require_reader_cleanup<T>(
    result: Result<T>,
    cleanup_confirmed: bool,
    operation: &str,
) -> Result<T> {
    if cleanup_confirmed {
        result
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            format!("{operation} reader cleanup is unconfirmed"),
        ))
    }
}

/// A historical read needs store selectors, never an inference credential or
/// a current provider route. The adapter rechecks the retained scope against
/// the resolved directories before it opens any history file.
fn history_environment(profile: &Value) -> Value {
    let capabilities = HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default());
    let native = capabilities.profile.environment;
    let names = ["HOME", "USERPROFILE"]
        .into_iter()
        .chain(
            capabilities
                .frozen_store_environment
                .into_iter()
                .flat_map(|store| store.selectors.iter().copied()),
        )
        .chain(native.store_paths.iter().copied())
        .chain(native.legacy_captured_paths.iter().copied())
        .chain(native.credential_directory);
    let mut environment = serde_json::Map::new();
    for name in names {
        let captured = profile["native_route_home"]
            .get(name)
            .or_else(|| profile["pass_env_values"].get(name));
        let admitted = matches!(name, "HOME" | "USERPROFILE")
            || profile["pass_env"].as_array().is_some_and(|names| {
                names
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|key| key == name || cfg!(windows) && key.eq_ignore_ascii_case(name))
            });
        let path = match captured {
            Some(value) => value.as_str().map(str::to_owned),
            None if admitted => std::env::var(name).ok(),
            None => None,
        };
        if let Some(path) = path.filter(|path| std::path::Path::new(path).is_absolute()) {
            environment.insert(name.to_owned(), Value::String(path));
        }
    }
    Value::Object(environment)
}

fn require_quota_read_time(deadline: Instant) -> Result<()> {
    (Instant::now() < deadline)
        .then_some(())
        .ok_or_else(crate::adhoc::discovery_timeout)
}

async fn bounded_quota_rpc(
    deadline: Instant,
    stop: &mut watch::Receiver<Option<Instant>>,
    read: impl Future<Output = Result<Value>>,
) -> Result<Value> {
    let read = async {
        require_quota_read_time(deadline)?;
        read.await
    };
    tokio::select! {
        biased;
        _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "quota.read was cancelled")),
        _ = tokio::time::sleep_until(deadline) => Err(crate::adhoc::discovery_timeout()),
        result = read => require_quota_read_time(deadline).and(result),
    }
}

fn cleanup_state(cleanup_confirmed: bool) -> ReaderCleanup {
    if cleanup_confirmed {
        ReaderCleanup::Confirmed
    } else {
        ReaderCleanup::Unknown
    }
}

// Registration owns the source through native cleanup, even after cache invalidation.
fn quota_reader_conflict(readers: &HashMap<String, Reader>, source: &str) -> Option<Error> {
    let reader = readers
        .values()
        .find(|reader| reader.quota_source.as_deref() == Some(source))?;
    let unconfirmed =
        *reader.done.borrow() == ReaderCleanup::Unknown || reader.done.has_changed().is_err();
    Some(if unconfirmed {
        Error::new(
            ErrorCode::Unknown,
            "quota reader cleanup is unconfirmed for this source",
        )
    } else {
        Error::new(ErrorCode::Busy, "quota source already has an owned reader")
    })
}

fn metadata_reader_count(readers: &Mutex<HashMap<String, Reader>>) -> usize {
    readers.lock_recover().len()
}

fn settle_metadata_reader(
    readers: &Mutex<HashMap<String, Reader>>,
    id: &str,
    done: watch::Sender<ReaderCleanup>,
    cleanup: ReaderCleanup,
) {
    if cleanup == ReaderCleanup::Confirmed {
        readers.lock_recover().remove(id);
    }
    done.send_replace(cleanup);
}

async fn cancel_metadata_readers(
    readers: Vec<(
        watch::Sender<Option<Instant>>,
        watch::Receiver<ReaderCleanup>,
    )>,
    close_until: Instant,
) -> bool {
    for (stop, _) in &readers {
        stop.send_replace(Some(close_until));
    }

    let mut all_confirmed = true;
    for (_, mut done) in readers {
        match tokio::time::timeout_at(
            close_until,
            done.wait_for(|cleanup| *cleanup != ReaderCleanup::Pending),
        )
        .await
        {
            Ok(Ok(cleanup)) if *cleanup == ReaderCleanup::Confirmed => {}
            _ => all_confirmed = false,
        }
    }
    all_confirmed
}

fn validate_page(
    value: &Value,
    harness: &str,
    scope: Option<&str>,
    cursor: Option<&str>,
    limit: usize,
) -> Result<DiscoverPage> {
    let page: DiscoverPage = serde_json::from_value(value.clone())
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "malformed discovery page"))?;
    if page.harness != harness
        || !valid_text(&page.native_scope, 512)
        || scope.is_some_and(|scope| scope != page.native_scope)
        || page.subjects.len() > limit
        || !valid_text(&page.coverage.kind, 128)
        || page.coverage.complete != page.next_cursor.is_none()
        || page
            .next_cursor
            .as_deref()
            .is_some_and(|next| !valid_text(next, MAX_CURSOR_BYTES) || Some(next) == cursor)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "discovery page binding or coverage is invalid",
        ));
    }
    let mut subjects = HashSet::new();
    for subject in &page.subjects {
        if !valid_text(&subject.native_ref, 512)
            || !valid_text(&subject.state, 128)
            || !subjects.insert(&subject.native_ref)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid or duplicate discovery subject",
            ));
        }
    }
    if serde_json::to_vec(&page)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "cannot encode discovery page"))?
        .len()
        > MAX_PAGE_BYTES
    {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "discovery page exceeds 900 KiB",
        ));
    }
    Ok(page)
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod quota_deadline_tests {
    use super::*;
    use std::future::{pending, ready};

    #[tokio::test]
    async fn quota_source_and_slot_remain_owned_after_unknown_cleanup() {
        use std::sync::Arc;
        use tokio::sync::Semaphore;

        let slots = Arc::new(Semaphore::new(2));
        let readers = Mutex::new(HashMap::new());
        let register = |source: &str| {
            let slot = slots.clone().try_acquire_owned().unwrap();
            let (stop, _) = watch::channel(None);
            let (done, seen) = watch::channel(ReaderCleanup::Pending);
            readers.lock_recover().insert(
                source.to_owned(),
                Reader {
                    _slot: slot,
                    stop,
                    done: seen,
                    quota_source: Some(source.to_owned()),
                },
            );
            done
        };
        let unknown = register("same");
        let confirmed = register("different");
        assert_eq!(
            quota_reader_conflict(&readers.lock_recover(), "same")
                .unwrap()
                .code,
            ErrorCode::Busy
        );
        assert!(quota_reader_conflict(&readers.lock_recover(), "unrelated").is_none());
        settle_metadata_reader(&readers, "same", unknown, ReaderCleanup::Unknown);
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(
            quota_reader_conflict(&readers.lock_recover(), "same")
                .unwrap()
                .code,
            ErrorCode::Unknown
        );
        settle_metadata_reader(&readers, "different", confirmed, ReaderCleanup::Confirmed);
        assert_eq!(slots.available_permits(), 1);
        assert!(quota_reader_conflict(&readers.lock_recover(), "different").is_none());
        assert!(quota_reader_conflict(&readers.lock_recover(), "same").is_some());
    }

    #[tokio::test]
    async fn native_quota_deadline_preserves_expiry_cancellation_and_timely_results() {
        let (cancel, mut stop) = watch::channel(None);
        let expired = Instant::now() - Duration::from_millis(1);
        let refusal = bounded_quota_rpc(expired, &mut stop, async {
            panic!("expired quota read was polled");
        })
        .await
        .unwrap_err();
        assert_eq!(refusal.code, ErrorCode::Timeout);

        let deadline = Instant::now() + Duration::from_millis(10);
        let stalled = bounded_quota_rpc(deadline, &mut stop, pending())
            .await
            .unwrap_err();
        assert_eq!(stalled.code, ErrorCode::Timeout);

        let deadline = Instant::now() + Duration::from_secs(5);
        let reply = json!({"fixture":true});
        assert_eq!(
            bounded_quota_rpc(deadline, &mut stop, ready(Ok(reply.clone())))
                .await
                .unwrap(),
            reply
        );
        cancel.send_replace(Some(deadline));
        let cancelled = bounded_quota_rpc(deadline, &mut stop, async {
            panic!("cancelled quota read was polled");
        })
        .await
        .unwrap_err();
        assert_eq!(cancelled.code, ErrorCode::Cancelled);
    }
}

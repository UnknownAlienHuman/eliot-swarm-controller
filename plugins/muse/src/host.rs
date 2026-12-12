mod catalogue;
mod start;
mod task;

use crate::{
    events::{
        EventHandle, EventStatus, ManualCompactionOutcome, SendAssociation, TurnFacts,
        turn_native_error,
    },
    native::{
        NativeClient, NativeLaunch, NativeProcess, native_error_code,
        requests::describe_request,
        types::{
            NativeApprovalListPendingParams, NativeApprovalListPendingResult,
            NativeClientCapabilities, NativeClientInfo, NativeInitializeParams,
            NativeItemCompletedNotification, NativeModelEffortVariants, NativeModelListParams,
            NativeModelListResult, NativeSession, NativeSessionCompactParams,
            NativeSessionCompactResult, NativeSessionReadParams, NativeSessionReadResult,
            NativeSessionReasoningEffortChangedNotification, NativeSessionResumeParams,
            NativeSessionResumeResult, NativeSessionSetModelParams, NativeSessionSetModelResult,
            NativeSessionStartParams, NativeSessionStartResult, NativeSettingsReadResult,
            NativeTurnCancelParams, NativeTurnCancelResult, NativeTurnCompletedNotification,
            NativeTurnInputPart, NativeTurnStartParams, NativeTurnStartResult,
            NativeTurnStartedNotification, NativeTurnSteerParams, NativeTurnSteerResult,
            NativeTurnTerminal, NativeUnframedViewEvent, NativeViewPageParams,
            NativeViewPageResult, is_contributor_model, is_reasoning_effort_tier,
        },
    },
};
use eliot_core::{
    ContextOutcome, Error, ExecutionScope, FailureOrigin, InjectArgs, InjectPoint, Result,
    SecretPolicy, StderrSnapshot, TaskAttemptStartParams,
};
use eliot_core::{ErrorCode, api::TurnResolveStatus};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    InitializeParams, MAX_TEXT_BYTES, Peer, PeerClient, PluginManifest, RpcRequest,
    peer::journal::{self, Binding, Journal},
    protocol::{NativeTurnEvidenceRequest, stream_sources},
    resume::ResumePreflight,
    session::{
        ModelSelection, attach_reply_diagnostics, begin_stop, decode, ensure_dedicated_reader,
        ensure_reader_harness, initialize_fields_valid, model_catalogue_profile, native_no_write,
        not_initialized, paths_equal, register_native_process, rejected_control, request_reply_ids,
        required_native_cmd, shutdown_session, stop_owned_session, target_environment,
        unknown_control, unknown_snapshot, validate_binding, validate_identity,
        with_claimed_context, with_context_points, with_model_catalogue_diagnostic,
    },
    start_classification::{StartPoint, is_proven_no_effect, start_failure},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    ffi::OsString,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};

const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
// Leave time to return the terminal result within the daemon's 180 s compact RPC.
const COMPACTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(175);

fn request_deadline(received_at: Instant) -> Instant {
    received_at + RPC_TIMEOUT
}
const STEER_READ_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

fn project_model_catalog(
    models: Vec<crate::native::types::NativeModelCatalogEntry>,
) -> (Vec<serde_json::Value>, Option<String>) {
    let default_id = models
        .iter()
        .find(|entry| entry.is_default == Some(true))
        .map(|entry| entry.model_id.clone());
    let projected = models
        .into_iter()
        .map(|entry| {
            let efforts = match entry.variants {
                Some(crate::native::types::NativeModelEffortVariants::Known(variants)) => {
                    Some(variants)
                }
                _ => None,
            };
            let is_default = entry.is_default == Some(true);
            let display_name = entry
                .model_id
                .strip_suffix("-contributor")
                .map(|id| format!("{id} (Contributor)"))
                .or(entry.display_label);
            serde_json::json!({
                "id": entry.model_id,
                "display_name": display_name.as_deref().and_then(eliot_core::api::harness::native_model_display_name),
                "default": is_default,
                "efforts": efforts,
            })
        })
        .collect();
    (projected, default_id)
}

/// A failed read is safe to refuse before input dispatch. It is never a
/// terminal verdict, and never permission to change or replay the input.
fn validate_steer_readback(readback: Result<Value>, session_id: &str, turn_id: &str) -> Result<()> {
    let refusal = || {
        Error::new(
            ErrorCode::NativeRejected,
            "Muse steer refused before dispatch: session/read did not prove a readable native log and the exact running turn; no turn/steer was sent",
        )
    };
    let value = readback.map_err(|_| refusal())?;
    let read: NativeSessionReadResult = serde_json::from_value(value).map_err(|_| refusal())?;
    if read.session.session_id != session_id
        || read.session.status != "running"
        || read.session.active_turn_id.as_deref() != Some(turn_id)
        || read.view_cursor.trim().is_empty()
        || read.history.unavailable_reason().is_some()
    {
        return Err(refusal());
    }
    Ok(())
}

/// Verdict of the post-steer absorption readback.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SteerAbsorption {
    Absorbed,
    NoExactMatch,
    Unreadable,
}

/// Settle wait before the absorption readback: native commits the steered
/// item asynchronously after the turn/steer ack (observed under concurrent
/// steers on 1.4.25), so an immediate read can miss a landed input.
const STEER_READBACK_SETTLE: std::time::Duration = std::time::Duration::from_millis(750);

/// A token-like native string (enum or opaque id) is safe to persist
/// verbatim; anything else is content-shaped and persists as its length.
fn steer_token(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn truncate_str(text: &str, max: usize) -> String {
    if text.len() <= max {
        text.to_owned()
    } else {
        text.chars().take(max).collect()
    }
}

/// Redacted shape of a turn/steer result for the command outcome: ids become
/// echo booleans, the admission status stays verbatim when token-like.
/// Bounded and content-free.
fn steer_result_shape(value: &Value, command_id: &str, turn_id: &str) -> Value {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default();
    json!({
        "status": if steer_token(status) {
            Value::String(status.to_owned())
        } else {
            json!({"non_token_len": status.len()})
        },
        "command_echo": value.get("commandId").and_then(Value::as_str) == Some(command_id),
        "turn_echo": value.get("turnId").and_then(Value::as_str) == Some(turn_id),
    })
}

/// Redacted shape of a turn/steer transport outcome: mapped code, location,
/// origin and bounded evidence. The native message itself is never persisted.
fn steer_error_shape(error: &Error) -> Value {
    json!({
        "error_code": error.code.as_str(),
        "where": error.failure_where.as_deref().unwrap_or_default(),
        "origin": format!("{:?}", error.origin_or_unknown()),
        "origin_evidence": truncate_str(
            error.origin_evidence.as_deref().unwrap_or_default(),
            160,
        ),
        "native_code": native_error_code(error),
    })
}

/// Match the submitted command to a turn item or a queue entry by native ID.
/// A snapshot without a match cannot prove that Muse refused the input.
fn steer_readback_verdict(read: &Value, command_id: &str) -> SteerAbsorption {
    let items = read
        .get("history")
        .filter(|history| history.get("mode").and_then(Value::as_str) == Some("inline"))
        .and_then(|history| history.get("items"))
        .and_then(Value::as_array);
    if let Some(items) = items
        && items
            .iter()
            .any(|item| item.get("commandId").and_then(Value::as_str) == Some(command_id))
    {
        return SteerAbsorption::Absorbed;
    }
    let queued_inputs = read.get("queuedInputs");
    let queued_entries = queued_inputs.and_then(Value::as_array);
    if queued_entries.is_some_and(|entries| {
        entries
            .iter()
            .any(|entry| entry["sourceCommandId"].as_str() == Some(command_id))
    }) {
        return SteerAbsorption::Absorbed;
    }
    if items.is_none() || (queued_inputs.is_some() && queued_entries.is_none()) {
        return SteerAbsorption::Unreadable;
    }
    SteerAbsorption::NoExactMatch
}

/// Read back whether one steered input reached the native log: one bounded
/// item read after a short settle wait. Read-only; never retries the input.
async fn steer_absorption_readback(
    client: &NativeClient,
    session_id: &str,
    command_id: &str,
) -> SteerAbsorption {
    eliot_plugin::retry::wait_until(Some(Instant::now() + STEER_READBACK_SETTLE)).await;
    let params = match serde_json::to_value(NativeSessionReadParams {
        session_id: session_id.to_owned(),
        exclude_items: Some(false),
    }) {
        Ok(params) => params,
        Err(_) => return SteerAbsorption::Unreadable,
    };
    match client
        .call("session/read", params, Instant::now() + STEER_READ_DEADLINE)
        .await
    {
        Ok(read) => steer_readback_verdict(&read, command_id),
        Err(_) => SteerAbsorption::Unreadable,
    }
}

/// Stamp one steer result with its evidence: whether the input provably
/// reached the native log (`absorbed`; null means unresolved), the bounded
/// native shape, and the readback verdict when one ran.
fn attach_steer_settlement(
    result: &mut Value,
    absorbed: Option<bool>,
    shape: Value,
    readback: Option<SteerAbsorption>,
) {
    result["absorbed"] = absorbed.map_or(Value::Null, Value::Bool);
    result["native_steer"] = shape;
    if let Some(verdict) = readback {
        result["readback"] = Value::String(
            match verdict {
                SteerAbsorption::Absorbed => "absorbed",
                SteerAbsorption::NoExactMatch => "absent",
                SteerAbsorption::Unreadable => "unreadable",
            }
            .to_owned(),
        );
    }
}

/// A steer refused before dispatch: nothing was sent, so the input provably
/// did not reach the native log.
fn predispatched_steer_rejection(reason: &str, stage: &str) -> Value {
    let mut result = rejected_control(reason);
    attach_steer_settlement(
        &mut result,
        Some(false),
        json!({"dispatched": false, "stage": stage}),
        None,
    );
    result
}

/// An unknown reached before dispatch: nothing was sent; the shape records
/// where the command stopped.
fn undispatched_steer_unknown(reason: &str, stage: &str) -> Value {
    let mut result = unknown_control(reason);
    attach_steer_settlement(
        &mut result,
        Some(false),
        json!({"dispatched": false, "stage": stage}),
        None,
    );
    result
}

/// Native `initialize` client identifier. The installed host requires a
/// machine identifier (`^[a-z0-9_]+$`); the launch path and the read-only
/// model.list reader send the same value through [`native_initialize_params`].
pub(super) const NATIVE_CLIENT_INFO_NAME: &str = "eliot";

/// Shared native `initialize` params for the launch path and the read-only
/// model.list reader: identical client identity on both paths.
pub(super) fn native_initialize_params(
    observe_models: bool,
    extra_capability: Option<&str>,
) -> NativeInitializeParams {
    NativeInitializeParams {
        client_info: NativeClientInfo {
            name: NATIVE_CLIENT_INFO_NAME.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            title: Some("Eliot".to_owned()),
        },
        // Eliot answers `userInput/request` through its answer/deny verbs;
        // `true` (the D-047 capable posture) has the host serve prompts
        // toward this client.
        capabilities: Some(NativeClientCapabilities {
            user_input_dialogs: Some(true),
            experimental_api: observe_models.then_some(true),
            requested_capabilities: observe_models.then(|| {
                std::iter::once("rawLog")
                    .chain(extra_capability)
                    .map(str::to_owned)
                    .collect()
            }),
        }),
    }
}
const STOP_SETTLEMENT_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);
const STOP_RESPONSE_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);
/// Time reserved at the end of an `agent.command` send budget to return
/// the typed rejection (k167b): proof reads share the request deadline
/// but must finish early enough that the rejection still settles
/// `rejected` instead of racing the daemon's 30 s `unknown`.
const SEND_REJECTION_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);
/// Typed follow-up rejection while the host-scoped MCP startup-audit
/// latch stands (E47): MCP is disabled for this host's lifetime, so only
/// an Agent restart on a fresh native host can continue.
const MCP_AUDIT_DISABLED_REJECTION: &str = "Muse MCP startup audit failed; MCP is disabled for this runtime. Restart the Agent on the same worktree to continue with a fresh native host; turn/start was not dispatched.";
pub(crate) const VIEW_PAGE_SIZE: i64 = 1000;
pub(crate) const MAX_VIEW_PAGES: usize = 4;

#[derive(Default)]
struct MusePlugin {
    initialized: Option<Initialized>,
    session: Option<AgentSession>,
    failed_start: Option<FailedStart>,
    binding: Option<Binding>,
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
    original_start: Option<[u8; 32]>,
    start_response: Option<Value>,
    task: Option<task::TaskSession>,
}

enum HostLoopEvent {
    Request(Option<(RpcRequest, PeerClient)>),
    NativeExit,
    ContainRuntime,
    DaemonLost(Result<()>),
}

struct Initialized {
    protocol: eliot_plugin::protocol::PluginProtocolVersion,
    credential: String,
    instance_dir: String,
    store_root: Option<String>,
}

struct RuntimeSource {
    journal: Journal,
    daemon: watch::Receiver<Option<PeerClient>>,
}

struct TaskStartup {
    params: TaskAttemptStartParams,
    source: RuntimeSource,
}

/// One start already settled failed: the daemon retires this plugin
/// process and never re-sends agent.start.
struct FailedStart;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionPhase {
    Ready,
    Unknown,
    Stopped,
}

struct AgentSession {
    agent_id: String,
    generation: i64,
    start_command_id: String,
    phase: SessionPhase,
    session_id: Option<String>,
    native_scope: String,
    selected_effort: Option<String>,
    /// Selector that the first and subsequent provider responses must match.
    expected_model: Option<String>,
    /// The startup flag is fixed for this owned host's lifetime.
    contributor_mode_forced: bool,
    secrets: Vec<String>,
    native: NativeProcess,
    native_client: NativeClient,
    events: EventHandle,
    current_turn: Option<(String, String)>,
    stop_command_id: Option<String>,
    /// Kept until the native host accepts a turn with the bundled skill pointer.
    skill_pointer: Option<String>,
    /// Last Eliot configure operation whose native setter ACK and fresh idle
    /// model readback were both verified. A later snapshot may use only this
    /// exact operation id to recover a daemon-side lost reply.
    configure_operation_id: Option<String>,
}

struct InitializedNative {
    effort: Option<String>,
    scope: String,
    fingerprint: String,
    catalogue_omits_model: bool,
}

pub async fn run_muse() -> Result<()> {
    let (request_tx, requests) = mpsc::channel(16);
    let reader = tokio::spawn(Peer::stdio().forward_requests(request_tx));
    let result = run_attached(None, requests, None).await;
    reader.abort();
    let _ = reader.await;
    result
}

pub(crate) async fn run_attached(
    binding: Option<Binding>,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
) -> Result<()> {
    let detached = binding.is_some();
    let outage = watch_muse_attachment(daemon.clone());
    tokio::pin!(outage);
    let mut plugin = MusePlugin {
        binding,
        daemon,
        ..MusePlugin::default()
    };
    let mut completed_shutdown = false;
    let mut native_endpoint_retired = false;
    let mut native_retirement = Ok(());
    let mut pending_request = None;
    loop {
        let mut carried_stop_deadline = None;
        let event = if let Some((request, stop_deadline)) = pending_request.take() {
            carried_stop_deadline = stop_deadline;
            HostLoopEvent::Request(Some(request))
        } else {
            let events = plugin
                .session
                .as_ref()
                .map(|session| session.events.clone());
            tokio::select! {
                biased;
                result = &mut outage => HostLoopEvent::DaemonLost(result),
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(
                    plugin.session.as_mut().map(|session| &mut session.native.transport)
                ) => HostLoopEvent::NativeExit,
                () = async {
                    if let Some(events) = events {
                        events.wait_for_containment().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => HostLoopEvent::ContainRuntime,
                request = requests.recv() => HostLoopEvent::Request(request),
            }
        };
        match event {
            HostLoopEvent::DaemonLost(result) => {
                if let Some(task) = &plugin.task {
                    let scope = task.scope.clone();
                    native_retirement = plugin.stop_task_session(&scope).await.map(|_| ());
                } else {
                    native_retirement = plugin.shutdown_paths(false).await.map(|_| ());
                }
                native_retirement = result.and(native_retirement);
                native_endpoint_retired = true;
                break;
            }
            HostLoopEvent::ContainRuntime => {
                native_retirement = plugin.shutdown_paths(false).await.map(|_| ());
                native_endpoint_retired = true;
                break;
            }
            HostLoopEvent::NativeExit => {
                if let Some(session) = plugin.session.as_mut() {
                    // Confirmed exit only: an unconfirmed wait error records
                    // nothing. Capture before the drain borrows the transport
                    // so the exit rides the event queue ahead of close.
                    let exit = session.native.transport.wait_for_process_exit().await;
                    let stderr = session.native.transport.stderr_snapshot();
                    let native_exit = exit
                        .ok()
                        .map(|status| native_exit_text(&status, &stderr, &session.secrets));
                    native_retirement = eliot_plugin::native_lifecycle::drain_native_exit(
                        &mut session.native.transport,
                        async {
                            session.events.drain_native().await?;
                            if let Some(text) = native_exit {
                                session.events.record_native_exit(text).await;
                            }
                            session.events.close().await;
                            Ok(())
                        },
                    )
                    .await;
                }
                native_endpoint_retired = true;
                break;
            }
            HostLoopEvent::Request(None) => break,
            HostLoopEvent::Request(Some((request, client))) => {
                let is_shutdown = request.method == "shutdown";
                let is_stop = request.method == "agent.stop";
                let deadline =
                    carried_stop_deadline.unwrap_or_else(|| request_deadline(Instant::now()));
                let result = if request.method == "agent.snapshot" {
                    match eliot_plugin::preemptible_snapshot(
                        &mut requests,
                        Box::pin(plugin.dispatch(&request, &client, deadline)),
                    )
                    .await
                    {
                        eliot_plugin::SnapshotDispatch::Ready(result) => result,
                        eliot_plugin::SnapshotDispatch::Preempted(next) => {
                            let stop_deadline = next
                                .as_ref()
                                .filter(|(next, _)| next.method == "agent.stop")
                                .map(|_| request_deadline(Instant::now()));
                            let preempted = client
                                .respond(
                                    request.id.clone(),
                                    Err(Error::new(
                                        ErrorCode::Busy,
                                        "status snapshot was preempted by a host request",
                                    )),
                                    stop_deadline.unwrap_or_else(|| Instant::now() + RPC_TIMEOUT),
                                )
                                .await;
                            if preempted.is_err() && !detached {
                                break;
                            }
                            let Some(next) = next else { break };
                            pending_request = Some((next, stop_deadline));
                            continue;
                        }
                    }
                } else {
                    Box::pin(plugin.dispatch(&request, &client, deadline)).await
                };
                let response_deadline = if is_stop {
                    deadline
                } else {
                    Instant::now() + RPC_TIMEOUT
                };
                let retired = is_shutdown && (result.is_ok() || !detached);
                let response = client.respond(request.id, result, response_deadline).await;
                if retired {
                    completed_shutdown = response.is_ok();
                    break;
                }
                if response.is_err() && !detached {
                    break;
                }
            }
        }
    }

    if !completed_shutdown && !native_endpoint_retired {
        let _ = plugin.shutdown_paths(true).await;
    }
    if native_endpoint_retired {
        native_retirement
    } else if completed_shutdown {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::TransportClosed,
            "Muse plugin input closed before shutdown completed",
        ))
    }
}

async fn watch_muse_attachment(
    attachment: Option<watch::Receiver<Option<PeerClient>>>,
) -> Result<()> {
    let Some(mut attachment) = attachment else {
        return std::future::pending().await;
    };
    let limit = eliot_core::api::LimitsDefinition::default()
        .daemon_lost_min
        .saturating_mul(60_000);
    loop {
        let online = attachment
            .borrow_and_update()
            .as_ref()
            .is_some_and(|peer| !peer.is_retired());
        if online {
            attachment.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Muse Runtime attachment monitor closed",
                )
            })?;
            continue;
        }
        let lost = crate::events::task::ActiveInstant::now()?;
        loop {
            let left = limit.saturating_sub(lost.elapsed_ms()?);
            if left == 0 {
                return Err(Error::new(
                    ErrorCode::TransportClosed,
                    "Muse Runtime daemon-loss deadline elapsed",
                ));
            }
            tokio::select! {
                changed = attachment.changed() => {
                    changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "Muse Runtime attachment monitor closed"))?;
                    if attachment.borrow_and_update().as_ref().is_some_and(|peer| !peer.is_retired()) {
                        break;
                    }
                }
                () = eliot_plugin::retry::wait_until(Some(Instant::now() + std::time::Duration::from_millis(left))) => {}
            }
        }
    }
}

impl MusePlugin {
    async fn dispatch(
        &mut self,
        request: &RpcRequest,
        client: &PeerClient,
        deadline: Instant,
    ) -> Result<Value> {
        if self
            .initialized
            .as_ref()
            .is_some_and(|instance| instance.credential.is_empty())
            && !matches!(
                request.method.as_str(),
                "discover.initialize" | "task.external_probe" | "native.turn_evidence" | "shutdown"
            )
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "The credentialless Muse reader only supports metadata probes and shutdown",
            ));
        }
        if self
            .binding
            .as_ref()
            .is_some_and(|binding| matches!(binding.scope, ExecutionScope::TaskAttempt { .. }))
            && request.method.starts_with("agent.")
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Agent RPC cannot address a Muse Task Attempt",
            ));
        }
        let result = match request.method.as_str() {
            "initialize" => self.initialize(&request.params, false),
            "discover.initialize" => self.initialize(&request.params, true),
            "model.list" => self.model_list(&request.params).await,
            "quota.read" => self.quota_read(&request.params).await,
            "agent.validate_start" => self.validate_start(&request.params),
            "agent.start" => Box::pin(self.start(&request.params, client)).await,
            "runtime.start_readback" => self.runtime_start_readback(&request.params),
            "agent.command" => self.command(&request.params, deadline).await,
            "agent.snapshot" => Box::pin(self.snapshot(&request.params)).await,
            "agent.stop" => self.stop(&request.params, deadline).await,
            "task.start" => Box::pin(self.task_start(&request.params, client)).await,
            "task.external_probe" => self.task_external_probe(&request.params).await,
            "native.turn_evidence" => self.historical_turn_evidence(&request.params).await,
            "task.start_readback"
            | "task.input_ready"
            | "task.initial_send"
            | "task.initial_readback"
            | "task.turn_control" => {
                self.task_dispatch(&request.method, &request.params, deadline)
                    .await
            }
            "shutdown" => self.shutdown(&request.params).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Muse plugin method is not implemented",
            )),
        };
        let Some(session) = self.session.as_ref() else {
            return result;
        };
        attach_reply_diagnostics(
            result,
            &request.method,
            "Muse",
            |error| session.native_client.diagnostic_error(error),
            |_| Error::new(ErrorCode::Unknown, ""),
        )
    }

    fn runtime_start_readback(&self, raw: &Value) -> Result<Value> {
        let binding: Binding = decode(raw, "Muse Runtime readback binding is invalid")?;
        if self.binding.as_ref() != Some(&binding) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Runtime readback differs from its original start binding",
            ));
        }
        let (Some(session), Some(initialized), Some(start)) =
            (&self.session, &self.initialized, &self.start_response)
        else {
            return Ok(Value::Null);
        };
        if session.phase == SessionPhase::Stopped {
            return Ok(Value::Null);
        }
        Ok(json!({
            "native_scope": start["native_scope"],
            "native_ref": start["native_ref"],
            "instance_dir": initialized.instance_dir,
            "manifest": muse_manifest().with_protocol(initialized.protocol),
        }))
    }

    async fn runtime_source(&self) -> Result<Option<RuntimeSource>> {
        let Some(binding) = &self.binding else {
            return Ok(None);
        };
        let Some((root, daemon)) = self
            .initialized
            .as_ref()
            .and_then(|initialized| initialized.store_root.as_deref())
            .zip(self.daemon.clone())
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime source binding is incomplete",
            ));
        };
        let journal = Journal::open(binding.path(Path::new(root))?, binding.clone(), false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Runtime source journal is missing",
                )
            })?;
        Ok(Some(RuntimeSource { journal, daemon }))
    }

    async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: TaskAttemptStartParams = decode(raw, "Muse Task start params are invalid")?;
        params.validate()?;
        if self.binding.as_ref() != Some(&Binding::from(&params.scope)) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task start differs from its Runtime binding",
            ));
        }
        let digest = journal::digest(raw)?;
        if let Some(original) = self.original_start {
            if digest != original {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Muse Task start ID was reused with different input",
                ));
            }
            return self.start_response.clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Original Muse Task start outcome is unresolved",
                )
            });
        }
        let source = self.runtime_source().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task Runtime journal is missing",
            )
        })?;
        let root = Path::new(&params.task_data_root);
        let workspace = Path::new(&params.workspace);
        if !workspace.is_absolute()
            || !root.is_absolute()
            || self
                .initialized
                .as_ref()
                .and_then(|value| value.store_root.as_deref())
                .is_none_or(|value| !paths_equal(Path::new(value), &root.join("plugins")))
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task workspace or data root differs from its Runtime",
            ));
        }
        let task_scope = &params.scope;
        let mut start =
            AgentStartParams::new(&task_scope.task, task_scope.r#gen, &task_scope.op_id);
        start.profile = Some(params.profile.clone());
        start.workspace = Some(params.workspace.clone());
        start.target_environment = Some(params.target_environment.clone());
        self.task = Some(task::TaskSession::new(task_scope.clone()));
        self.original_start = Some(digest);
        let peer = peer.clone().following(source.daemon.clone());
        let result = self
            .start_session(start, &peer, None, Some(TaskStartup { params, source }))
            .await?;
        if result["state"] != "ready" {
            let reason = result["reason"]
                .as_str()
                .unwrap_or("Muse Task start did not prove a ready native session");
            return Err(Error::new(ErrorCode::NativeReadback, reason));
        }
        let native =
            json!({"native_scope": result["native_scope"], "native_ref": result["native_ref"]});
        self.task
            .as_mut()
            .expect("Task scope was reserved before native start")
            .bind_native_session(
                native["native_scope"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                native["native_ref"].as_str().unwrap_or_default().to_owned(),
            );
        self.start_response = Some(native.clone());
        Ok(native)
    }

    fn initialize(&mut self, raw: &Value, reader: bool) -> Result<Value> {
        let params: InitializeParams = decode(raw, "Muse plugin initialize params are invalid")?;
        let protocol = params.select_protocol()?;
        let valid = if reader {
            params.credential.is_empty() && !params.instance_dir.trim().is_empty()
        } else {
            initialize_fields_valid(&params)
        };
        if !valid {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse plugin initialize requires a private instance directory and matching credential mode",
            ));
        }
        if let Some(existing) = &self.initialized {
            if existing.protocol != protocol
                || existing.credential != params.credential
                || existing.instance_dir != params.instance_dir
                || existing.store_root != params.store_root
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Muse plugin is already initialized for another instance",
                ));
            }
        } else {
            self.initialized = Some(Initialized {
                protocol,
                credential: params.credential,
                instance_dir: params.instance_dir,
                store_root: params.store_root,
            });
        }
        serde_json::to_value(muse_manifest().with_protocol(protocol)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse plugin manifest could not be encoded",
            )
        })
    }

    fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Muse agent.start params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        start::prepare_profile(&params, initialized, false)?;
        Ok(serde_json::json!({"validated": true}))
    }

    fn fail_session_start(
        &mut self,
        params: &AgentStartParams,
        session: AgentSession,
        point: StartPoint,
        phase: &str,
        error: Error,
    ) -> Result<Value> {
        self.failed_start = Some(FailedStart);
        let native_ref = if is_proven_no_effect(point) {
            None
        } else {
            session
                .session_id
                .clone()
                .or_else(|| session.events.status().session_id)
        };
        start_failure(
            params,
            "muse",
            phase,
            point,
            session.native_client.diagnostic_error(error),
            native_ref
                .as_deref()
                .map(|reference| (session.native_scope.as_str(), reference)),
            session.native.pid(),
        )
    }

    fn fail_start_preparation(
        &mut self,
        params: &AgentStartParams,
        phase: &str,
        error: Error,
        native_pid: Option<u32>,
    ) -> Result<Value> {
        self.failed_start = Some(FailedStart);
        let point = if native_pid.is_some() {
            StartPoint::BeforeSession
        } else {
            StartPoint::BeforeSpawn
        }
        .with_transport(&error);
        start_failure(params, "muse", phase, point, error, None, native_pid)
    }

    async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Muse agent.start params are invalid")?;
        if let Some(binding) = &self.binding {
            let offered = Binding {
                scope: ExecutionScope::AgentGeneration {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                },
                start_op_id: params.command_id.clone(),
                start_rev: None,
            };
            if binding != &offered {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse start differs from its Runtime binding",
                ));
            }
            let digest = journal::digest(raw)?;
            if let Some(original) = self.original_start {
                if original != digest {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Muse Runtime start ID was reused with different input",
                    ));
                }
                return self.start_response.clone().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Original Muse Runtime start outcome is unresolved",
                    )
                });
            }
            self.original_start = Some(digest);
        }
        let source = self.runtime_source().await?;
        let peer = self.daemon.as_ref().map_or_else(
            || peer.clone(),
            |daemon| peer.clone().following(daemon.clone()),
        );
        let result = self.start_session(params, &peer, source, None).await?;
        if result["state"] == "ready" {
            self.start_response = Some(result.clone());
        }
        Ok(result)
    }

    async fn start_session(
        &mut self,
        params: AgentStartParams,
        peer: &PeerClient,
        source: Option<RuntimeSource>,
        task: Option<TaskStartup>,
    ) -> Result<Value> {
        // The daemon sends agent.start exactly once per freshly spawned
        // plugin process: a bound or settled plugin never starts again.
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Muse plugin already received agent.start",
            ));
        }
        // Task Attempt generations can start at zero. `task_start` already
        // validates the exact Task scope before adapting it to these params.
        if task.is_none() {
            validate_identity(
                &params.agent_id,
                params.generation,
                &params.command_id,
                "Muse",
            )?;
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        // Profile validation runs before any spawn: zero native I/O exists,
        // so a refusal here is proven-no-effect (failed, never unknown).
        let start::PreparedStart {
            mut resume_subject,
            requested_model,
            requested_effort,
            requested_approval,
            requested_permissions,
            workspace,
            mut launch,
            mut secrets,
            model_hold_settings_path,
        } = match start::prepare_profile(&params, initialized, task.is_some()) {
            Ok(prepared) => prepared,
            Err(error) => {
                return self.fail_start_preparation(&params, "prepare", error, None);
            }
        };
        let skill_pointer = if let Some(task) = &task {
            // Inherit Muse's native MCP roster. The worker uses Swarm's CLI
            // with its explicit Attempt identity and issuing data directory.
            let attempt_environment = [
                ("ELIOT_HOME", task.params.task_data_root.as_str()),
                (
                    "ELIOT_TASK_CREDENTIAL",
                    task.params.task_credential.as_str(),
                ),
                (
                    "ELIOT_TASK_DATA_SCOPE",
                    task.params.task_data_scope.as_str(),
                ),
                ("ELIOT_SHELL_IDENTITY_DISABLED", "1"),
            ];
            launch
                .environment
                .extend(attempt_environment.map(|(key, value)| (key.into(), value.into())));
            secrets.push(task.params.task_credential.clone());
            resume_subject = task.params.native_session.as_ref().map(|session| {
                eliot_plugin::session::ResumeSubject {
                    native_scope: session.native_scope.clone(),
                    native_ref: session.native_ref.clone(),
                    retained_turn: None,
                    retained_turn_unknown: false,
                }
            });
            None
        } else {
            match start::skill_pointer(&params) {
                Ok(pointer) => Some(pointer),
                Err(error) => return self.fail_start_preparation(&params, "prepare", error, None),
            }
        };
        let policy = SecretPolicy::new(secrets.iter());
        let native = match NativeProcess::spawn_backpressured(launch.clone(), policy.clone()).await
        {
            Ok(native) => native,
            Err(error) => return self.fail_start_preparation(&params, "spawn", error, None),
        };
        let native_pid = native.pid();
        if task.is_none()
            && let Err(error) = register_native_process(
                peer,
                &initialized.credential,
                &params.agent_id,
                params.generation,
                native_pid,
                "Muse",
                "session host",
                "session",
                RPC_TIMEOUT,
            )
            .await
        {
            return self.fail_start_preparation(&params, "register", error, native_pid);
        }
        let workspace_proof = task
            .as_ref()
            .is_some_and(|task| task.params.verifies_adopted_workspace());
        let initialize = native_initialize_params(true, workspace_proof.then_some("userShell"));
        let mut host = match catalogue::CatalogueHost::from_started_native(native, initialize).await
        {
            Ok(host) => host,
            Err(error) => {
                return self.fail_start_preparation(&params, "catalogue", error, native_pid);
            }
        };
        if workspace_proof
            && !host
                .identity
                .granted_capabilities
                .iter()
                .any(|cap| cap == "userShell")
        {
            return self.fail_start_preparation(
                &params,
                "catalogue",
                Error::new(
                    ErrorCode::Unsupported,
                    "Muse did not grant the adopted workspace proof capability",
                ),
                native_pid,
            );
        }
        let mut refresh_pid = None;
        if task.is_none()
            && requested_model.is_none()
            && host.catalogue.models.is_empty()
            && let Err(error) = host
                .refresh_start_default(&launch, initialized, &params, peer, &mut refresh_pid)
                .await
        {
            return self.fail_start_preparation(
                &params,
                "catalogue_refresh",
                error,
                refresh_pid.or(native_pid),
            );
        }
        let initialized_native = match Self::validate_catalogue(
            &host,
            requested_model.as_deref(),
            requested_effort.as_deref(),
        ) {
            Ok(validated) => validated,
            Err(error) => {
                return self.fail_start_preparation(&params, "catalogue", error, native_pid);
            }
        };
        let resume_route = requested_model
            .as_deref()
            .filter(|model| resume_subject.is_some() && is_contributor_model(model))
            .map(|model| host.catalogue.selection(model));
        let task_source = task.as_ref().map(|task| {
            crate::events::task::TaskSource::new(
                task.params.scope.clone(),
                task.source.journal.clone(),
                task.source.daemon.clone(),
                peer.clone(),
                initialized.credential.clone(),
                policy.clone(),
            )
        });
        let mut session = match start::bind_owned_session(
            &params,
            host.native,
            crate::events::EventConfig {
                credential: initialized.credential.clone(),
                agent_id: params.agent_id.clone(),
                generation: params.generation,
                secrets,
                model_hold_settings_path,
                task: task_source,
            },
            skill_pointer,
            peer,
            source,
        ) {
            Ok(session) => session,
            Err(error) => return self.fail_start_preparation(&params, "bind", error, native_pid),
        };
        session.contributor_mode_forced =
            requested_model.as_deref().is_some_and(is_contributor_model);

        session.selected_effort = initialized_native.effort.clone();
        session.native_scope = initialized_native.scope;

        // A resume that continues a retained `unknown` turn replays that
        // turn's late native facts after the new host subscribes. Record
        // the turn id before any native read: turn-bearing frames buffer
        // until readiness, so those facts name expected history instead of
        // racing it.
        if let Some(turn_id) = resume_subject
            .as_ref()
            .filter(|subject| subject.retained_turn_unknown)
            .and_then(|subject| subject.retained_turn.clone())
        {
            session.events.retain_unknown_turn(turn_id).await;
        }

        if let Some(subject) = &resume_subject {
            if subject.native_scope != session.native_scope {
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::NativeRefusalBeforeDispatch,
                    "resume_preflight",
                    Error::new(
                        ErrorCode::ProfileError,
                        "Muse resume subject is outside the authenticated native scope",
                    ),
                );
            }
            session.session_id = Some(subject.native_ref.clone());
            let preflight = if task.is_some() {
                verify_task_resume_preflight(&session.native_client, &subject.native_ref).await
            } else {
                verify_resume_preflight(
                    &session.native_client,
                    &subject.native_ref,
                    subject.retained_turn.as_deref(),
                    subject.retained_turn_unknown,
                )
                .await
            };
            if let Err(error) = preflight {
                let message = format!(
                    "Muse resume preflight failed before session/resume dispatch: {}",
                    error.message
                );
                // Only prerequisite reads ran; native session effects were not dispatched.
                let error = if error.code == ErrorCode::ProfileError {
                    error
                } else {
                    error.with_code(ErrorCode::NativeReadback)
                }
                .with_message(message);
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::NativeRefusalBeforeDispatch,
                    "resume_preflight",
                    error,
                );
            }
        }

        // Params encoding runs before any dispatch: an (unreachable in
        // practice) encoding failure is still proven-no-effect.
        let native_operation = task
            .as_ref()
            .filter(|task| task.params.external_adoption && resume_subject.is_some())
            .map(|task| command_id_from_ulid(&task.params.scope.op_id))
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "Muse external adoption operation ID is not a ULID",
                )
            })?
            .unwrap_or_else(new_command_id);
        let adoption_workspace_root = task
            .as_ref()
            .filter(|_| workspace_proof && resume_subject.is_some())
            .map(|task| {
                Path::new(&task.params.workspace)
                    .canonicalize()
                    .map(|path| path.to_string_lossy().into_owned())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external Task workspace could not be canonicalized before resume",
                        )
                    })
            })
            .transpose()?;
        let fresh_native_ref = task
            .as_ref()
            .filter(|_| resume_subject.is_none())
            .map(|_| new_command_id());
        let (session_method, params_value) = if let Some(subject) = &resume_subject {
            let native_params = NativeSessionResumeParams {
                command_id: native_operation,
                session_id: subject.native_ref.clone(),
                workspace_roots: adoption_workspace_root.map(|root| vec![root]),
                model_id: requested_model.clone(),
                exclude_items: Some(true),
            };
            let encoded = serde_json::to_value(native_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/resume params could not be encoded",
                )
            });
            match encoded {
                Ok(value) => ("session/resume", value),
                Err(error) => {
                    return self.fail_session_start(
                        &params,
                        session,
                        StartPoint::NativeRefusalBeforeDispatch,
                        "encode",
                        error,
                    );
                }
            }
        } else {
            let native_params = NativeSessionStartParams {
                command_id: native_operation,
                session_id: fresh_native_ref.clone(),
                workspace_root: Some(workspace.to_string_lossy().into_owned()),
                approval_mode: requested_approval.clone(),
            };
            let encoded = serde_json::to_value(native_params).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/start params could not be encoded",
                )
            });
            match encoded {
                Ok(value) => ("session/start", value),
                Err(error) => {
                    return self.fail_session_start(
                        &params,
                        session,
                        StartPoint::NativeRefusalBeforeDispatch,
                        "encode",
                        error,
                    );
                }
            }
        };
        if let Some(task) = &task {
            task.source
                .journal
                .begin(
                    task.params.scope.op_id.clone(),
                    Some(task.params.scope.rev),
                    session_method,
                    &params_value,
                )
                .await?;
        }
        let response_value = match session
            .native_client
            .call(session_method, params_value, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                let point = if error.code == ErrorCode::NativeRejected
                    || native_no_write(error.code.as_str())
                {
                    StartPoint::NativeRefusalBeforeDispatch
                } else {
                    StartPoint::TransportLost
                };
                let message = format!("Muse {session_method}: {}", error.message);
                return self.fail_session_start(
                    &params,
                    session,
                    point,
                    "session",
                    error.with_message(message),
                );
            }
        };
        let configured = async {
        // A lost resume reply leaves the write unknown under the minted
        // command id; the resume is never dispatched a second time.
        let mut resume_pointers = Vec::new();
        let (native_session, view_cursor) = if resume_subject.is_some() {
            let mut resumed = match serde_json::from_value::<NativeSessionResumeResult>(
                response_value.clone(),
            ) {
                Ok(resumed)
                    if !resumed.session.session_id.trim().is_empty()
                        && resume_subject.as_ref().is_some_and(|subject| {
                            subject.native_ref == resumed.session.session_id
                        })
                        // excludeItems=true was requested: the served history
                        // must be excluded (mode "none"), never republished.
                        && resumed.history.mode == "none" =>
                {
                    resumed
                }
                _ => {
                    // The retained session id stays: a mismatched host
                    // identity (or served history) fails the resume without
                    // adopting the foreign identity.
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "Muse {session_method} returned without the exact retained session identity and excluded history"
                        ),
                    ));
                }
            };
            // Resume does not emit session/started. Bind only this verified
            // response identity before readiness, including early health pushes
            // queued behind requests belonging to the retained generation.
            session.session_id = Some(resumed.session.session_id.clone());
            session
                .events
                .view_readback(
                    resumed.session.session_id.clone(),
                    resumed.history.unavailable_reason(),
                )
                .await?;
            // Late-joiner pointers are pulled after readiness (below): the
            // full payloads arrive as re-issued server-to-client requests
            // right after this response, and the pull covers any re-issue the
            // stream loses. The re-issues buffer until a turn associates, so
            // adoption still registers before they apply.
            if !resumed.pending_requests.is_empty() {
                resume_pointers = std::mem::take(&mut resumed.pending_requests);
            }
            if resumed.session.status != "idle" {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse session/resume did not prove the resumed session idle; no input was sent",
                ));
            }
            if let Some(task) = task
                .as_ref()
                .filter(|_| workspace_proof)
            {
                let target = Path::new(&task.params.workspace).canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external Task workspace could not be canonicalized after resume",
                    )
                })?;
                verify_task_workspace_user_shell(
                    &session.native_client,
                    &resumed.session.session_id,
                    &target,
                )
                .await?;
            }
            (resumed.session, resumed.view_cursor)
        } else {
            let started = match serde_json::from_value::<NativeSessionStartResult>(
                response_value.clone(),
            ) {
                Ok(started) if !started.session.session_id.trim().is_empty() => started,
                _ => {
                    if let Some(session_id) = response_value
                        .get("session")
                        .and_then(|session| session.get("sessionId"))
                        .and_then(Value::as_str)
                        && !session_id.trim().is_empty()
                    {
                        session.session_id = Some(session_id.to_owned());
                    }
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "Muse {session_method} returned without the exact expected session identity"
                        ),
                    ));
                }
            };
            if started.session.status != "idle" {
                session.session_id = Some(started.session.session_id.clone());
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse session/start did not prove the new session idle; no input was sent",
                ));
            }
            (started.session, started.view_cursor)
        };
        session.session_id = Some(native_session.session_id.clone());
        let effective_effort = Self::apply_start_effort(
                &session,
                &native_session,
                &view_cursor,
                initialized_native.effort.as_deref(),
            )
            .await?;
        // The exact setter acknowledgement proves durable admission. A view
        // page may omit the change, but a fresh conflicting report still fails.
        let effort_matches =
            effective_effort.is_none() || effective_effort == initialized_native.effort;
        let effort_verified = initialized_native.effort.is_some() && effort_matches;
        // Repair an already-selected contributor route retained by an older
        // generation. A refused resume override still fails the selector
        // check below without sending input.
        let resume_route = resume_route.filter(|route| {
            route.profile_id.is_some()
                && native_session.model_id.as_deref() == Some(route.model_id.as_str())
                && native_session.provider_id.as_deref() == Some(route.provider_id.as_str())
        });
        let model_set = Self::align_resume_model(&session, &native_session, resume_route)
            .await?;
        let approval_set = Self::align_resume_approval(
                &session,
                &native_session,
                resume_subject.is_some(),
                requested_approval.as_deref(),
            )
            .await?;
        let setters_ran = model_set || approval_set;
        // Effective readback: one `session/read` confirms both aligned values
        // (the `Session` object carries `modelId` and `approvalMode`); when
        // no setter ran, the start/resume result already states them.
        let (effective_model, effective_approval) =
            if setters_ran {
                let reread =
                    match read_owned_session(&session.native_client, &native_session.session_id)
                        .await
                    {
                        Ok(reread) => {
                            if let Some(reason) = reread.history.unavailable_reason() {
                                let loss = session
                                    .events
                                    .view_readback(reread.session.session_id.clone(), Some(reason))
                                    .await;
                                loss?;
                                return Err(Error::new(
                                    ErrorCode::Unknown,
                                    "Muse settings readback view is unavailable",
                                ));
                            }
                            reread.session
                        }
                        Err(error) => return Err(error),
                    };
                (
                    reread.model_id.clone(),
                    reread.approval_mode.map(|state| state.mode),
                )
            } else {
                (
                    native_session.model_id.clone(),
                    native_session
                        .approval_mode
                        .as_ref()
                        .map(|state| state.mode.clone()),
                )
            };
        // This proves selector admission. Only the response observer can
        // verify the serving model.
        session.expected_model = effective_model.clone();
        let model_selected = match requested_model.as_deref() {
            None => effective_model
                .as_deref()
                .is_some_and(|model| !model.trim().is_empty()),
            Some(requested) => effective_model.as_deref() == Some(requested),
        };
        let approval_verified = requested_approval
            .as_deref()
            .is_some_and(|approval| effective_approval.as_deref() == Some(approval));
        let workspace_text = workspace.to_string_lossy();
        let effective_root = if workspace_proof {
            // The native working-directory proof has already settled this resume.
            Some(workspace_text.as_ref())
        } else {
            native_session.workspace_root.as_deref()
        };
        let effective = json!({
            "model": effective_model.clone(),
            "model_provider": native_session.provider_id.clone(),
            "model_verified": false,
            "cwd": effective_root,
            "effort": initialized_native.effort.clone(),
            "effort_verified": effort_verified,
            "approval": effective_approval.clone(),
            "approval_verified": approval_verified,
            "permissions": Value::Null,
            "permissions_verified": false,
            "schema_fingerprint": initialized_native.fingerprint.clone(),
        });
        let effective =
            with_model_catalogue_diagnostic(effective, initialized_native.catalogue_omits_model);
        let effective = with_context_points(
            effective,
            &[InjectPoint::NextInput, InjectPoint::ActiveTurn],
        );
        // The effective settings are checked BEFORE readiness: on any
        // mismatch no `session.ready` is published.
        let checks = [
            (
                model_selected,
                "model",
                requested_model.as_deref(),
                effective_model.as_deref(),
            ),
            (
                effective_root.is_some_and(|root| paths_equal(Path::new(root), &workspace)),
                "workspace root",
                Some(workspace_text.as_ref()),
                effective_root,
            ),
            (
                effort_matches,
                "reasoning effort",
                initialized_native.effort.as_deref(),
                effective_effort.as_deref(),
            ),
            (
                requested_approval.is_none() || approval_verified,
                "approval mode",
                requested_approval.as_deref(),
                effective_approval.as_deref(),
            ),
        ];
        if let Some((_, field, requested, reported)) = checks.into_iter().find(|check| !check.0) {
            let describe = |value: Option<&str>| match value {
                Some(value) => format!("{:?}", policy.redact_bounded(value, 512)),
                None => "<absent>".to_owned(),
            };
            return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "Muse {field} did not match the frozen profile (expected {}, reported {})",
                        describe(requested),
                        describe(reported)
                    ),
                ));
        }
        Ok((native_session, effective, resume_pointers))
        }.await;
        let (native_session, effective, resume_pointers) = match configured {
            Ok(configured) => configured,
            Err(error) => {
                return self.fail_session_start(
                    &params,
                    session,
                    StartPoint::AfterDispatch,
                    "settings",
                    error,
                );
            }
        };
        if fresh_native_ref
            .as_ref()
            .is_some_and(|expected| expected != &native_session.session_id)
        {
            return self.fail_session_start(
                &params,
                session,
                StartPoint::AfterDispatch,
                "session",
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse Task session did not echo its requested identity",
                ),
            );
        }
        if let Err(error) =
            Self::publish_start_ready(&mut session, &native_session, &effective).await
        {
            return self.fail_session_start(
                &params,
                session,
                StartPoint::AfterDispatch,
                "ready",
                error,
            );
        }
        let mut snapshot_pull: Option<bool> = None;
        // Adoption is best-effort and never fails the resume: entries that
        // bind to a live turn open, the dead generation's orphans drop. It
        // runs after readiness so a corrupt snapshot entry gaps the source
        // without failing the resume itself.
        if !resume_pointers.is_empty() {
            snapshot_pull = Some(
                adopt_resume_snapshot(
                    &session.native_client,
                    &session.events,
                    native_session.session_id.as_str(),
                    &resume_pointers,
                )
                .await,
            );
        }
        let mut result = json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": "ready",
            "native_scope": session.native_scope.clone(),
            "native_ref": native_session.session_id,
            "requested": {
                "model": requested_model,
                "effort": initialized_native.effort,
                "approval": requested_approval,
                "permissions": requested_permissions,
                "cwd": workspace.to_string_lossy(),
            },
            "effective": effective,
        });
        // Whether the resume late-joiner pull landed. `failed` is visible but
        // never fatal: the re-issued stream requests still adopt the pointers.
        if let Some(pulled) = snapshot_pull
            && let Some(fields) = result.as_object_mut()
        {
            fields.insert(
                "snapshot_pull".to_owned(),
                Value::String(if pulled {
                    "ok".to_owned()
                } else {
                    "failed".to_owned()
                }),
            );
        }
        self.session = Some(session);
        Ok(result)
    }

    async fn command(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let params: AgentCommandParams = decode(raw, "Muse agent.command params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        match &params.verb {
            AgentCommandVerb::Send => self.send_command(params, None, deadline).await,
            AgentCommandVerb::Configure => self.configure_command(params).await,
            AgentCommandVerb::Compact => self.compact_command(params, deadline).await,
            AgentCommandVerb::Steer => self.steer_command(params).await,
            AgentCommandVerb::Inject => self.inject_active_turn(params).await,
            AgentCommandVerb::Interrupt => self.interrupt_command(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_request(params).await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Muse plugin command verb is not implemented",
            )),
        }
    }

    async fn compact_command(
        &self,
        params: AgentCommandParams,
        deadline: Instant,
    ) -> Result<Value> {
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "compact requires an idle session binding",
            ));
        }
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        let status = session.events.status();
        if session.phase != SessionPhase::Ready
            || !status.ready
            || status.active_command_id.is_some()
            || status.active_turn_id.is_some()
            || status.send_queued
            || status.source_unknown
            || status.needs_idle_proof
        {
            return Ok(rejected_control(
                "Muse compact requires a confirmed idle session",
            ));
        }
        let (Some(session_id), Some(turn)) =
            (session.session_id.as_deref(), status.last_turn.as_ref())
        else {
            return Ok(rejected_control(
                "Muse compact requires a completed native turn",
            ));
        };
        let native_command_id = new_command_id();
        let encoded = serde_json::to_value(NativeSessionCompactParams {
            command_id: &native_command_id,
            session_id,
            turn_id: &turn.turn_id,
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse session/compact params could not be encoded",
            )
        })?;
        let terminal_deadline = Instant::now() + COMPACTION_TIMEOUT;
        let value = match session
            .native_client
            .call("session/compact", encoded, deadline)
            .await
        {
            Ok(value) => value,
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected =>
            {
                return Ok(rejected_control(&error.message));
            }
            Err(error) => return Err(error),
        };
        let ack: NativeSessionCompactResult = serde_json::from_value(value).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Muse session/compact response was invalid",
            )
        })?;
        match (ack.command_id == native_command_id, ack.status.as_str()) {
            (true, "accepted") => {}
            (true, "noop") => return Ok(rejected_control("Muse reported no compactable history")),
            _ => {
                return Ok(unknown_control(
                    "Muse session/compact admission was not confirmed",
                ));
            }
        }
        // The idle command lane admits one compact. MSP binds its terminal item
        // to the owning turn and manual trigger, with an item ID independent of the ACK.
        let Some(fact) = session
            .events
            .wait_manual_compaction(
                &turn.turn_id,
                status.last_manual_compaction.as_ref(),
                terminal_deadline,
            )
            .await
        else {
            return Ok(unknown_control(
                "Muse did not report the exact compaction outcome",
            ));
        };
        match fact.outcome {
            ManualCompactionOutcome::Compacted => Ok(json!({
                "state": "applied",
                "command_id": params.command_id,
                "compaction": {"completed": true, "receipt_id": fact.receipt_id},
            })),
            ManualCompactionOutcome::Noop => Ok(rejected_control("Muse reported no compaction")),
            outcome => Ok(json!({
                "state": "failed",
                "reason": match outcome {
                    ManualCompactionOutcome::Cancelled => "Muse cancelled compaction",
                    _ => "Muse reported compaction failure",
                },
            })),
        }
    }

    /// Build one native `turn/start` request from the effective reasoning
    /// effort: the retained `configure` overlay or the frozen session
    /// value. The installed 1.4 schema carries effort per turn; the model
    /// switches live through `session/setModel` at configure time, and the
    /// association below reports the session-verified model so the readback
    /// follows the switch.
    fn turn_start_params(
        command_id: String,
        session_id: String,
        input: Vec<NativeTurnInputPart>,
        reasoning_effort: Option<String>,
    ) -> NativeTurnStartParams {
        NativeTurnStartParams {
            command_id,
            session_id,
            input,
            if_busy: "queue".to_owned(),
            reasoning_effort,
        }
    }

    /// Switch the live session model through `session/setModel` (and the
    /// standing reasoning effort through `session/setReasoningEffort` when
    /// requested), between turns only. The switch runs only when no turn
    /// is active, so a mid-turn configure refuses before any write with
    /// proof of no effect. Each setter ack is verified
    /// against its readback (`session/read` for the model, the durable
    /// `session/reasoningEffortChanged` view event for the effort); a
    /// refusal or a provably-undispatched write refuses with its reason,
    /// and a lost or ambiguous outcome keeps the original operation
    /// available for exact readback without replaying the setter.
    async fn configure_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse session or event source outcome is unresolved",
            ));
        }
        let session_id = session
            .session_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Muse session identity is unresolved"))?;
        let requested = match parse_configure_request(&params.args) {
            Ok(request) => request,
            Err(error) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": error.message,
                }));
            }
        };
        let Some(requested_model) = requested.model else {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse configure needs a model; an effort-only change applies per turn without a native switch",
            }));
        };
        // Busy gate before any native write: an exact active turn means a
        // model call is in flight. The native would admit the selection
        // for the next model-call boundary; Eliot refuses instead so the
        // outcome stays exact.
        let event_status = match session.events.view_readback(session_id.clone(), None).await {
            Ok(status) => status,
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse native observation is unresolved; session/setModel was not dispatched",
                }));
            }
        };
        if let Some(reason) = event_status.failure {
            return Ok(json!({
                "state": "rejected",
                "reason": format!("{reason}; session/setModel was not dispatched"),
            }));
        }
        if event_status.active_turn_id.is_some() {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse already has an active turn; configure the model between turns",
            }));
        }
        if event_status.send_queued {
            return Ok(json!({
                "state": "rejected",
                "reason": "Muse has a send queued for its next turn; configure the model between turns",
            }));
        }
        let deadline = Instant::now() + RPC_TIMEOUT;
        if let Err(error) = check_model_mode(session, &requested_model, deadline).await {
            return Ok(rejected_control(&error.message));
        }
        // The exact catalogue row supplies effort variants when available.
        let catalog: NativeModelListResult = match session
            .native_client
            .call(
                "model/list",
                serde_json::to_value(NativeModelListParams {
                    session_id: Some(session_id.clone()),
                })
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse model/list params could not be encoded",
                    )
                })?,
                deadline,
            )
            .await
        {
            Ok(response) => match serde_json::from_value(response) {
                Ok(catalog) => catalog,
                Err(_) => {
                    return Ok(json!({
                        "state": "rejected",
                        "reason": "Muse model/list result did not match the installed schema; session/setModel was not dispatched",
                    }));
                }
            },
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse configure catalogue readback failed; session/setModel was not dispatched",
                }));
            }
        };
        let selection = ModelSelection::new(
            &requested_model,
            catalog
                .models
                .iter()
                .find(|model| model.model_id == requested_model),
        );
        if let Some(effort) = requested.effort.as_deref()
            && !is_contributor_model(selection.id)
            && !selection.allows_effort(|entry| match entry.variants.as_ref() {
                Some(NativeModelEffortVariants::Known(variants)) => {
                    variants.iter().any(|variant| variant == effort)
                }
                _ => true,
            })
        {
            return Ok(json!({
                "state": "rejected",
                "reason": format!("Muse effort {effort} is not a variant of model {requested_model}"),
            }));
        }
        let model_command = new_command_id();
        let model_params = serde_json::to_value(NativeSessionSetModelParams {
            command_id: model_command.clone(),
            session_id: session_id.clone(),
            model: catalog.selection(selection.id),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse session/setModel params could not be encoded",
            )
        })?;
        // The retained Runtime must recognize this operation even if
        // the native acknowledgement never reaches this client.
        let previous_operation = session.configure_operation_id.replace(params.command_id);
        let model_response = match session
            .native_client
            .call("session/setModel", model_params, deadline)
            .await
        {
            Ok(value) => value,
            Err(error) if error.code == ErrorCode::NativeRejected => {
                session.configure_operation_id = previous_operation;
                return Ok(with_model_catalogue_diagnostic(
                    json!({
                        "state": "rejected",
                        "reason": error.message,
                        "origin": FailureOrigin::Harness,
                        "origin_evidence": "Muse session/setModel returned a native error",
                        "where": "plugin.muse.configure.set_model",
                    }),
                    selection.catalogue_omits_model(),
                ));
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                session.configure_operation_id = previous_operation;
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Muse session/setModel was not dispatched",
                }));
            }
            Err(error) => {
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    "Muse session/setModel may have changed native state; it will not be repeated",
                ));
            }
        };
        check_configure_model_ack(model_response, &model_command)?;
        // Verify the switch against the owned session before reporting it:
        // the ack admits the selection for subsequent model calls, and the
        // readback proves which model the session now carries.
        let reread = read_owned_session(&session.native_client, &session_id)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "Muse session/read did not prove the model switch ({})",
                        error.message
                    ),
                )
            })?;
        if reread.session.model_id.as_deref() != Some(requested_model.as_str()) {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("Muse session/read did not prove the model switch to {requested_model}"),
            ));
        }
        if reread.session.status != "idle" || reread.session.active_turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse session/read did not prove the owned session is idle after configure",
            ));
        }
        session.expected_model = Some(requested_model.clone());
        session
            .events
            .remember_expected_model(requested_model.clone())
            .await?;
        Ok(with_model_catalogue_diagnostic(
            json!({
                "state": "applied",
                "accepted_model": requested_model,
                "model_verified": false,
            }),
            selection.catalogue_omits_model(),
        ))
    }

    /// Re-prove an idle send gate with a fresh exact `session/read` (k167b):
    /// the exact session, status `idle`, an explicitly null `activeTurnId`
    /// (#427), and a healthy history envelope. On proof the actor latch is
    /// cleared and re-read. Returns the fresh actor status only when every
    /// step proved; any failure is not idle, so the caller rejects instead
    /// of dispatching. All three reads share `proof_deadline`.
    async fn reprove_idle_send_gate(
        session: &mut AgentSession,
        proof_deadline: Instant,
    ) -> Option<EventStatus> {
        let owned = session.session_id.clone()?;
        if !session_read_proves_owned_idle(&session.native_client, &owned, proof_deadline).await {
            return None;
        }
        if !session
            .events
            .reestablish_idle_at(owned.clone(), proof_deadline)
            .await
            .unwrap_or(false)
        {
            return None;
        }
        session
            .events
            .view_readback_at(owned, None, proof_deadline)
            .await
            .ok()
    }

    async fn send_command(
        &mut self,
        params: AgentCommandParams,
        task_send: Option<task::TaskInputSend<'_>>,
        deadline: Instant,
    ) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse session or event source outcome is unresolved",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Muse send requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Muse input exceeds 512 KiB",
            ));
        }
        // One request budget (k167b): every proof read below shares the
        // dispatch `deadline`, and proof reads stop at `proof_deadline`
        // so the typed rejection still returns before any native write.
        let proof_deadline = deadline
            .checked_sub(SEND_REJECTION_RESERVE)
            .unwrap_or(deadline);
        // Host-scoped MCP posture (E47): the owned host failed its MCP
        // startup audit, so MCP stays disabled for that host's lifetime.
        // Reject before any readback or dispatch; only a fresh host (an
        // Agent restart) clears the latch.
        if session.events.status().mcp_startup_audit_failed {
            return Ok(rejected_control(MCP_AUDIT_DISABLED_REJECTION));
        }
        if let Some(reason) = active_model_mismatch(&session.events.status()) {
            return Ok(rejected_control(reason));
        }
        // A fresh send has no native effect yet. Serialize this check behind
        // the event actor's queued facts/terminal commit, rather than using
        // its potentially older watch snapshot. A durable terminal recovered
        // after projection loss does not restore the live source.
        let session_id = session
            .session_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Muse session identity is unresolved"))?;
        let mut event_status = match session
            .events
            .view_readback_at(session_id, None, proof_deadline)
            .await
        {
            Ok(status) => status,
            Err(_) => match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(status) => status,
                None => {
                    return Ok(rejected_control(
                        "Muse native observation is unresolved; turn/start was not dispatched. Restart the Agent on the same worktree to continue.",
                    ));
                }
            },
        };
        if let Some(reason) = active_model_mismatch(&event_status) {
            return Ok(rejected_control(reason));
        }
        // k167b: a readback-settled terminal keeps the send gate until the
        // owned session proves idle with a fresh `session/read`, even when
        // the actor readback itself succeeded.
        if event_status.needs_idle_proof {
            match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(fresh)
                    if !fresh.needs_idle_proof
                        && fresh.failure.is_none()
                        && !fresh.view_unavailable =>
                {
                    event_status = fresh;
                }
                _ => {
                    return Ok(rejected_control(
                        "Muse native observation is unresolved after a terminal; turn/start was not dispatched. Restart the Agent on the same worktree to continue.",
                    ));
                }
            }
        }
        if let Some(reason) = event_status.failure.clone() {
            if !crate::events::is_view_related_failure(&reason) {
                return Ok(rejected_control(&format!(
                    "{reason}; turn/start was not dispatched. Restart the Agent on the same worktree to continue when the source stays unresolved."
                )));
            }
            match Self::reprove_idle_send_gate(session, proof_deadline).await {
                Some(fresh)
                    if fresh.failure.is_none()
                        && !fresh.view_unavailable
                        && !fresh.needs_idle_proof =>
                {
                    event_status = fresh;
                }
                _ => {
                    return Ok(rejected_control(&format!(
                        "{reason}; turn/start was not dispatched. Restart the Agent on the same worktree to continue when the source stays unresolved."
                    )));
                }
            }
        }
        if event_status.active_command_id.is_some()
            && Self::reprove_idle_send_gate(session, proof_deadline)
                .await
                .is_none()
        {
            return Ok(rejected_control(
                "Muse could not prove the native session idle; turn/start was not dispatched.",
            ));
        }
        // Never dispatch once the rejection reserve is spent: without room
        // to return the outcome the caller settles `unknown` past a
        // dispatch it cannot observe.
        if Instant::now() >= proof_deadline {
            return Ok(rejected_control(
                "Muse send budget elapsed before turn/start; turn/start was not dispatched. Retry the send.",
            ));
        }
        let send_text = match &session.skill_pointer {
            Some(pointer) => format!("{pointer}\n\n{text}"),
            None => text.to_owned(),
        };
        let combined = with_claimed_context(&send_text, &params.context, "Muse")?;
        let command_id = params.command_id.clone();
        // Mint the caller-selected idempotency handle before the write: for a
        // fresh turn this derives the turn id, and the ack authoritatively
        // confirms it. A lost reply leaves the outcome unknown; the input is
        // never written a second time under another id.
        let (native_command_id, corrections, correction_texts, input_scope) = match task_send {
            Some(send) => (
                send.input.native_command_id.clone(),
                send.input.corrections.clone(),
                send.correction_texts,
                Some(send.input.scope.clone()),
            ),
            None => (new_command_id(), None, Vec::new(), None),
        };
        // A retained `configure` effort overlay rides the per-turn field
        // the installed schema accepts; without one the frozen session
        // value applies unchanged. The retained selector is the expected
        // provider model, including after Store settles an ambiguous
        // configure through exact native readback.
        let expected_model = params
            .model_override
            .clone()
            .or_else(|| session.expected_model.clone());
        if let Some(model) = expected_model.as_deref()
            && let Err(error) = check_model_mode(session, model, proof_deadline).await
        {
            return Ok(rejected_control(&error.message));
        }
        if let Some(model) = expected_model.as_deref()
            && session.expected_model.as_deref() != Some(model)
        {
            // Store can resolve a configure through readback after the
            // setter's reply was lost. Refresh our session selector from
            // that same native evidence before admitting another input.
            let selected = read_owned_session_value(
                &session.native_client,
                session.session_id.as_deref().unwrap_or_default(),
                proof_deadline,
            )
            .await;
            if selected
                .as_ref()
                .ok()
                .and_then(|session| session.pointer("/session/modelId"))
                .and_then(Value::as_str)
                != Some(model)
            {
                return Ok(rejected_control(
                    "Muse session/read did not confirm the accepted model for this input",
                ));
            }
            if session
                .events
                .remember_expected_model(model.to_owned())
                .await
                .is_err()
            {
                return Ok(rejected_control(
                    "Muse could not record the confirmed model before turn/start",
                ));
            }
            session.expected_model = Some(model.to_owned());
        }
        let effort = params
            .effort_override
            .clone()
            .or_else(|| session.selected_effort.clone());
        // What the native turn request actually carries, reported through
        // the turn association only under a `configure` overlay; plain
        // sends keep their exact event shape.
        let sent_effort = params
            .config_revision
            .is_some()
            .then(|| effort.clone())
            .flatten();
        let turn_params = Self::turn_start_params(
            native_command_id.clone(),
            session.session_id.clone().ok_or_else(|| {
                Error::new(ErrorCode::Unknown, "Muse session identity is unresolved")
            })?,
            std::iter::once(combined)
                .chain(correction_texts)
                .map(|text| NativeTurnInputPart {
                    part_type: "text".to_owned(),
                    text: Some(text),
                })
                .collect(),
            effort.clone(),
        );
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse turn/start params could not be encoded",
            )
        })?;
        if session
            .events
            .expect_turn_start(command_id.clone(), native_command_id.clone())
            .await
            .is_err()
        {
            return Ok(rejected_control(
                "Muse turn/start was not dispatched because its exact event binding could not be fenced",
            ));
        }
        // Keep a small part of the original budget for exact readback if the
        // native acknowledgement is lost.
        let response = session
            .native_client
            .call(
                "turn/start",
                encoded,
                deadline - std::time::Duration::from_secs(3),
            )
            .await;
        let response = match response {
            Ok(value) => value,
            Err(error) if native_no_write(error.code.as_str()) => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control("Muse turn/start was not dispatched"));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control("Muse rejected turn/start"));
            }
            Err(error) if error.code == ErrorCode::FrameTooLarge => {
                let _ = session
                    .events
                    .reject_turn_start(native_command_id.clone())
                    .await;
                return Ok(rejected_control(
                    "Muse turn/start frame exceeded the native transport bound before dispatch",
                ));
            }
            Err(error) => {
                let observed = match session.session_id.as_deref() {
                    Some(session_id) => {
                        read_start_by_command(
                            &session.native_client,
                            session_id,
                            &native_command_id,
                            deadline,
                        )
                        .await
                    }
                    None => None,
                };
                if let Some(turn) = observed {
                    return Self::associate_sent_turn(
                        session,
                        SendAssociation {
                            command_id,
                            native_command_id,
                            turn_id: turn,
                            context: params.context,
                            effort: sent_effort,
                            corrections,
                            input_scope,
                        },
                        false,
                        params.config_revision,
                        effort,
                    )
                    .await;
                }
                let _ = session
                    .events
                    .unknown_turn_start(native_command_id.clone())
                    .await;
                session.phase = SessionPhase::Unknown;
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    "Muse turn/start may have applied; exact readback could not prove it and the input will not be repeated",
                ));
            }
        };
        // The ack is authoritative: take the turn id from it, verify it echoes
        // the exact submitted command, and accept only a started or queued
        // disposition.
        let started: NativeTurnStartResult =
            match serde_json::from_value::<NativeTurnStartResult>(response) {
                Ok(started)
                    if started.command_id == native_command_id
                        && !started.turn_id.trim().is_empty()
                        && matches!(started.disposition.as_str(), "started" | "queued")
                        && started.status == "accepted" =>
                {
                    started
                }
                Ok(steered)
                    if steered.command_id == native_command_id
                        && steered.disposition.as_str() == "steered" =>
                {
                    // A steered disposition means this input joined a live turn
                    // it did not create. PR1 holds single-flight and cannot
                    // associate that input exactly, so the command and the
                    // session latch unknown; the input is never resubmitted.
                    let _ = session
                        .events
                        .unknown_turn_start(native_command_id.clone())
                        .await;
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Muse turn/start steered the input into a turn it did not create",
                    ));
                }
                _ => {
                    let _ = session
                        .events
                        .unknown_turn_start(native_command_id.clone())
                        .await;
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Muse turn/start returned no exact turn identity",
                    ));
                }
            };
        Self::associate_sent_turn(
            session,
            SendAssociation {
                command_id,
                native_command_id,
                turn_id: started.turn_id,
                context: params.context,
                effort: sent_effort,
                corrections,
                input_scope,
            },
            started.disposition == "queued",
            params.config_revision,
            effort,
        )
        .await
    }

    async fn associate_sent_turn(
        session: &mut AgentSession,
        send: SendAssociation,
        native_queued: bool,
        config_revision: Option<i64>,
        effort: Option<String>,
    ) -> Result<Value> {
        let native_command_id = send.native_command_id.clone();
        let turn_id = send.turn_id.clone();
        session.current_turn = Some((send.command_id.clone(), turn_id.clone()));
        let associated = match session.events.associate_turn(send, native_queued).await {
            Ok(associated) => associated,
            Err(_) => {
                let _ = session.events.unknown_turn_start(native_command_id).await;
                session.phase = SessionPhase::Unknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse turn was accepted but its exact turn association was not retained",
                ));
            }
        };
        // The first turn carrying the skill text is now accepted and
        // acknowledged: later turns send plain input.
        session.skill_pointer = None;
        // Echo what the native request carried when a `configure` overlay
        // applied, so the settled outcome reads back the effective values
        // alongside the native turn association. Unchanged without one.
        let state = if associated { "applied" } else { "queued" };
        let mut result = json!({"state": state, "turn_id": turn_id});
        if let Some(revision) = config_revision {
            result["config_revision"] = json!(revision);
            result["effort"] = json!(effort);
        }
        Ok(result)
    }

    async fn steer_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/steer does not accept request_id",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleTurn,
                    "turn/steer requires a captured turn id",
                )
            })?;
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Muse steer requires args.text"))?;
        if params.verb != AgentCommandVerb::Inject && text.len() > MAX_TEXT_BYTES {
            return Ok(predispatched_steer_rejection(
                "Muse steer input exceeds 512 KiB",
                "oversize",
            ));
        }
        if session.secrets.iter().any(|secret| text.contains(secret)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Muse steer contains a known credential",
            ));
        }
        if session.phase != SessionPhase::Ready || session.events.status().source_unknown {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: native source is unavailable; no turn/steer was sent",
                "source",
            ));
        }
        let Some(native_session) = session.session_id.clone() else {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: session identity is unresolved",
                "session",
            ));
        };
        // A healthy local turn binding cannot prove that Muse can still read
        // its origin log. Long-log origin failures can be admitted by steer
        // and then fail the native turn. Probe the read-only lane first; a
        // failed probe has no input effect and must never be sent as a steer.
        let readback = session
            .native_client
            .call(
                "session/read",
                serde_json::to_value(NativeSessionReadParams {
                    session_id: native_session.clone(),
                    exclude_items: Some(true),
                })
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse steer read params could not be encoded",
                    )
                })?,
                Instant::now() + STEER_READ_DEADLINE,
            )
            .await;
        if let Ok(value) = &readback
            && let Ok(read) = serde_json::from_value::<NativeSessionReadResult>(value.clone())
            && read.session.session_id == native_session
            && let Some(reason) = read.history.unavailable_reason()
        {
            let _ = session
                .events
                .view_readback(native_session.clone(), Some(reason))
                .await;
        }
        if let Err(error) = validate_steer_readback(readback, &native_session, turn_id) {
            return Ok(predispatched_steer_rejection(&error.message, "readback"));
        }
        // The turn itself is gated authoritatively: the event task owns the
        // active turn and answers behind the terminal commit, so a steer
        // that arrives after the terminal batch never writes to a dead turn.
        let live = match session.events.check_turn(turn_id).await {
            Ok(live) => live,
            Err(error) => {
                return Ok(undispatched_steer_unknown(&error.message, "turn_gate"));
            }
        };
        if let Some((_, reason)) = session.events.status().model_mismatch {
            return Ok(predispatched_steer_rejection(&reason, "model"));
        }
        if !live {
            return Ok(predispatched_steer_rejection(
                "Muse turn/steer does not match the exact active turn",
                "exact_turn",
            ));
        }
        if session.events.status().source_unknown {
            return Ok(predispatched_steer_rejection(
                "Muse steer refused before dispatch: native source became unavailable during readback",
                "source",
            ));
        }
        // `expectedTurnId` always carries the exact active turn: input meant
        // for turn A can never leak into turn B, and the ack must confirm the
        // same turn absorbed it.
        let native_command_id = new_command_id();
        let steer_params = NativeTurnSteerParams {
            command_id: native_command_id.clone(),
            expected_turn_id: turn_id.to_owned(),
            input: vec![NativeTurnInputPart {
                part_type: "text".to_owned(),
                text: Some(text.to_owned()),
            }],
            session_id: native_session.clone(),
        };
        let encoded = match serde_json::to_value(steer_params) {
            Ok(encoded) => encoded,
            Err(_) => {
                return Ok(undispatched_steer_unknown(
                    "Muse turn/steer params could not be encoded",
                    "encode",
                ));
            }
        };
        let response = session
            .native_client
            .call("turn/steer", encoded, Instant::now() + RPC_TIMEOUT)
            .await;
        match response {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected
                    || error.code == ErrorCode::FrameTooLarge =>
            {
                // Proven no effect: native refused admission (1.4.25 answers
                // a dead turn with commandRejected and lands nothing).
                let mut result = rejected_control("Muse turn/steer was not applied");
                attach_steer_settlement(&mut result, Some(false), steer_error_shape(&error), None);
                eliot_plugin::session::attach_failure_origin(
                    &mut result,
                    "muse",
                    error.origin_or_unknown(),
                    error
                        .origin_evidence
                        .as_deref()
                        .unwrap_or("native refusal lacks an origin signal"),
                    &eliot_core::SecretPolicy::new(session.secrets.iter()),
                );
                Ok(result)
            }
            Err(error) => {
                // Uncertain effect: a timeout, transport fault, or native
                // error that leaves admission unruled-out. Read back before
                // concluding; only a proven absorption settles applied.
                let shape = steer_error_shape(&error);
                let verdict = steer_absorption_readback(
                    &session.native_client,
                    &native_session,
                    &native_command_id,
                )
                .await;
                if verdict == SteerAbsorption::Absorbed {
                    let mut result = json!({
                        "state": "applied",
                        "command_id": params.command_id.clone(),
                        "turn_id": turn_id,
                    });
                    attach_steer_settlement(&mut result, Some(true), shape, Some(verdict));
                    return Ok(result);
                }
                let mut result = unknown_control("Muse turn/steer outcome is unknown");
                attach_steer_settlement(&mut result, None, shape, Some(verdict));
                Ok(result)
            }
            Ok(value) => {
                let shape = steer_result_shape(&value, &native_command_id, turn_id);
                let admitted = serde_json::from_value::<NativeTurnSteerResult>(value)
                    .ok()
                    .filter(|steered| {
                        steered.command_id == native_command_id
                            && steered.turn_id == turn_id
                            && steered.status == "accepted"
                    });
                if admitted.is_some() {
                    // Native owns the input now (an accepted steer also queues
                    // for model delivery): never submit it again. Any other
                    // echo-clean status (e.g. an undocumented `queued`) has no
                    // measured landing evidence, so it reads back below instead
                    // of settling applied unseen.
                    let mut result = json!({
                        "state": "applied",
                        "command_id": params.command_id.clone(),
                        "turn_id": turn_id,
                    });
                    attach_steer_settlement(&mut result, Some(true), shape.clone(), None);
                    return Ok(result);
                }
                // Read back a contradictory or malformed response. Muse can
                // publish the input later, so only an exact match settles it.
                let verdict = steer_absorption_readback(
                    &session.native_client,
                    &native_session,
                    &native_command_id,
                )
                .await;
                match verdict {
                    SteerAbsorption::Absorbed => {
                        let mut result = json!({
                            "state": "applied",
                            "command_id": params.command_id.clone(),
                            "turn_id": turn_id,
                        });
                        attach_steer_settlement(&mut result, Some(true), shape, Some(verdict));
                        Ok(result)
                    }
                    SteerAbsorption::NoExactMatch | SteerAbsorption::Unreadable => {
                        let mut result =
                            unknown_control("Muse turn/steer absorption could not be confirmed");
                        attach_steer_settlement(&mut result, None, shape, Some(verdict));
                        eliot_plugin::session::attach_failure_origin(
                            &mut result,
                            "muse",
                            eliot_core::FailureOrigin::HarnessContractMismatch,
                            "docs/harnesses/muse.md#native-mapping: turn/steer result contradicts the submitted command, expected turn or accepted status",
                            &eliot_core::SecretPolicy::new(session.secrets.iter()),
                        );
                        Ok(result)
                    }
                }
            }
        }
    }

    /// Direct `active_turn` inject: one command is one native turn/steer
    /// effect on the captured exact turn. The applied ack carries the typed
    /// context outcome; rejected/unknown results settle unchanged.
    async fn inject_active_turn(&mut self, params: AgentCommandParams) -> Result<Value> {
        let args: InjectArgs = serde_json::from_value(params.args.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "inject args are malformed"))?;
        if args.point != InjectPoint::ActiveTurn {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Muse inject point is not available on the active turn",
            ));
        }
        let consumer_id = params.command_id.clone();
        let mut result = self.steer_command(params).await?;
        if result.get("state").and_then(Value::as_str) == Some("applied") {
            result["context_outcome"] = serde_json::to_value(ContextOutcome {
                mechanism: "muse.turn/steer".to_owned(),
                application_point: InjectPoint::ActiveTurn,
                consumer_id,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "context outcome could not be encoded"))?;
        }
        Ok(result)
    }

    async fn interrupt_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        let turn_id = params.turn_id.as_deref().filter(|id| !id.is_empty());
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/cancel does not accept request_id",
            ));
        }
        if session.phase == SessionPhase::Stopped {
            return Err(Error::new(
                ErrorCode::BadState,
                "Muse plugin is stopping; no further input is accepted",
            ));
        }
        let event_status = session.events.status();
        if !params.owner_control
            && (session.phase != SessionPhase::Ready || event_status.source_unknown)
        {
            let reason = if event_status.view_unavailable {
                format!(
                    "Muse interrupt refused: native view unavailable ({}); the recorded source gap leaves the turn outcome unknown",
                    event_status
                        .view_unavailable_reason
                        .unwrap_or(crate::native::types::NativeHistoryNoneReason::Other)
                        .label(),
                )
            } else {
                "Muse interrupt does not match a healthy active turn".to_owned()
            };
            let result = rejected_control(&reason);
            return Ok(result);
        }
        let Some(turn_id) = turn_id else {
            return eliot_plugin::session::idle_interrupt_result(
                &params.command_id,
                params.owner_control
                    && event_status.ready
                    && !event_status.stopped
                    && event_status.active_turn_id.is_none()
                    && event_status.active_command_id.is_none()
                    && !event_status.send_queued
                    && !event_status.source_unknown
                    && !event_status.batch_unknown
                    && !event_status.needs_idle_proof
                    && !event_status.view_unavailable
                    && event_status.failure.is_none(),
            );
        };
        // The turn itself is gated authoritatively: the event task owns the
        // active turn and answers behind the terminal commit, so an interrupt
        // that arrives after the terminal batch sees `stale_turn` instead of
        // sending a second native cancel.
        if !params.owner_control {
            match session.events.check_turn(turn_id).await {
                Ok(true) => {}
                Ok(false) => {
                    return Ok(rejected_control(
                        "Muse turn/cancel does not match the exact active turn",
                    ));
                }
                Err(error) => return Ok(unknown_control(&error.message)),
            }
        }
        let Some(native_session) = session.session_id.clone() else {
            let result = unknown_control("Muse session identity is unresolved");
            return Ok(result);
        };
        // Name the captured turn when known: halt running,
        // keep queue — queued submits are a different object (`turn/unqueue`)
        // and are never touched here. Admission is not the stop: the turn
        // ends when its `turn/completed` with terminal `cancelled` folds on
        // the stream.
        let native_command_id = new_command_id();
        let cancel_params = NativeTurnCancelParams {
            command_id: native_command_id.clone(),
            session_id: native_session,
            turn_id: Some(turn_id.to_owned()),
        };
        let encoded = match serde_json::to_value(cancel_params) {
            Ok(encoded) => encoded,
            Err(_) => {
                let result = unknown_control("Muse turn/cancel params could not be encoded");
                return Ok(result);
            }
        };
        let response = session
            .native_client
            .call("turn/cancel", encoded, Instant::now() + RPC_TIMEOUT)
            .await;
        match response {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected
                    || error.code == ErrorCode::FrameTooLarge =>
            {
                let result = rejected_control(&format!(
                    "Muse turn/cancel was not applied: {}",
                    error.message
                ));
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Muse turn/cancel outcome is unknown");
                Ok(result)
            }
            Ok(value) => {
                let cancelled: NativeTurnCancelResult = match serde_json::from_value(value) {
                    Ok(cancelled) => cancelled,
                    Err(_) => {
                        let result = unknown_control("Muse turn/cancel response was invalid");
                        return Ok(result);
                    }
                };
                if cancelled.command_id != native_command_id
                    || cancelled.status != "accepted"
                    || cancelled.turn_id != turn_id
                {
                    let result = unknown_control("Muse turn/cancel did not stop its exact turn");
                    return Ok(result);
                }
                let result = json!({
                    "state": "applied",
                    "command_id": params.command_id,
                    "turn_id": params.turn_id,
                });
                Ok(result)
            }
        }
    }

    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Muse Agent session has not started"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        let (turn_id, request_id) = request_reply_ids(&params, "Muse")?;
        match session
            .events
            .reply_request(
                params.command_id.clone(),
                request_id.to_owned(),
                turn_id.to_owned(),
                params.verb.as_str().to_owned(),
                params.args.clone(),
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) if native_no_write(error.code.as_str()) => {
                let result = rejected_control("Muse request reply was not dispatched");
                Ok(result)
            }
            Err(error) if error.code == ErrorCode::Unknown => {
                Ok(unknown_control("Muse request reply outcome is unknown"))
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "invalid" | "unsupported" | "secret_in_payload" | "stale_turn" | "not_found"
                ) =>
            {
                let result = rejected_control(&error.message);
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }

    async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentSnapshotParams = decode(raw, "Muse agent.snapshot params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Muse Agent session is not retained"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        if session.stop_command_id.as_deref() == Some(params.command_id.as_str())
            && session.phase == SessionPhase::Stopped
            && params.turn_id.is_none()
        {
            let event_status = session.events.status();
            let native_ref = session
                .session_id
                .clone()
                .or_else(|| event_status.session_id.clone());
            return Ok(json!({
                "agent_id": params.agent_id,
                "generation": params.generation,
                "command_id": params.command_id,
                "state": "stopped",
                "native_scope": session.native_scope,
                "native_ref": native_ref,
                "active_turn": null,
                "last_turn": event_status.last_turn,
                "turn_evidence": null,
                "batch_unknown": event_status.batch_unknown,
                "source_unknown": event_status.source_unknown,
            }));
        }
        let event_status = session.events.status();
        // Store binds an explicit turn. The one current native binding
        // covers readback if the association acknowledgement was lost.
        let turn_id = params.turn_id.clone().or_else(|| {
            session
                .current_turn
                .as_ref()
                .filter(|(command, _)| command == &params.command_id)
                .map(|(_, turn)| turn.clone())
        });
        if turn_id.is_none()
            && session.start_command_id != params.command_id
            && session.stop_command_id.as_deref() != Some(params.command_id.as_str())
            && session.configure_operation_id.as_deref() != Some(params.command_id.as_str())
        {
            return unknown_snapshot(&params, "Muse command identity is not retained");
        }
        if session.phase == SessionPhase::Stopped {
            return unknown_snapshot(
                &params,
                "Muse native process is stopped; native readback is unavailable",
            );
        }
        let Some(session_id) = session
            .session_id
            .as_deref()
            .or(event_status.session_id.as_deref())
        else {
            return unknown_snapshot(&params, "Muse session identity was not acknowledged");
        };
        read_live_snapshot(session, &params, session_id, turn_id.as_deref()).await
    }

    async fn stop(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let params: AgentStopParams = decode(raw, "Muse agent.stop params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Muse",
        )?;
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Muse Agent session is not retained"))?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Muse",
        )?;
        // Latch once before native I/O. The router owns interrupt/wait and
        // daemon force custody; this adapter only performs the graceful
        // native close and verifies the event/source drain.
        if begin_stop(
            &mut session.stop_command_id,
            session.phase == SessionPhase::Stopped,
            &params.command_id,
            "Muse",
        )? {
            return Ok(json!({"state": "applied"}));
        }
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::Unknown, "stop lost its retained native session")
        })?;
        terminate_session(session, false, deadline).await?;
        Ok(json!({"state": "applied"}))
    }

    async fn shutdown_paths(&mut self, best_effort: bool) -> Result<Value> {
        shutdown_session(
            self.session.as_mut(),
            best_effort,
            async |session| {
                if session.phase != SessionPhase::Stopped {
                    terminate_session(session, true, Instant::now() + RPC_TIMEOUT).await
                } else {
                    Ok(())
                }
            },
            async |session| session.events.close().await,
        )
        .await
    }

    async fn shutdown(&mut self, raw: &Value) -> Result<Value> {
        if self
            .binding
            .as_ref()
            .is_some_and(|binding| matches!(binding.scope, ExecutionScope::TaskAttempt { .. }))
        {
            let scope: eliot_core::CommandScope = decode(raw, "Muse Task Stop scope is invalid")?;
            let binding = self
                .binding
                .as_ref()
                .expect("Task Runtime has an authenticated binding");
            scope.validate()?;
            if scope.execution_scope() != binding.scope || Some(scope.rev) != binding.start_rev {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse Task Stop names a different Attempt revision",
                ));
            }
            return self.stop_task_session(&scope).await;
        }
        self.shutdown_paths(false).await
    }

    async fn stop_task_session(&mut self, scope: &eliot_core::CommandScope) -> Result<Value> {
        if let Some(session) = self.session.as_ref()
            && let Some(turn) = session.events.status().active_turn_id
        {
            let source = self.runtime_source().await?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Task Stop journal is missing",
                )
            })?;
            let session_id = session.session_id.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task Stop has no exact native session",
                )
            })?;
            // Shared runtime journal schema ({threadId, turnId}); see task.rs.
            let offered = json!({"threadId": session_id, "turnId": turn});
            let events = session.events.clone();
            // Retain the shutdown receipt first (like Codex): restore
            // requires a task_shutdown_interrupt notice naming this Stop
            // scope alongside the journaled native interrupt.
            events
                .retain_task_event(
                    "turn.notice",
                    scope.op_id.clone(),
                    json!({"code": "task_shutdown_interrupt", "turn_id": turn.clone(), "stop": scope}),
                )
                .await?;
            if source
                .journal
                .begin_task_interrupt(scope.op_id.clone(), scope.rev, &offered)
                .await?
            {
                let _ = self
                    .interrupt_command(AgentCommandParams {
                        agent_id: scope.task.clone(),
                        generation: scope.r#gen,
                        command_id: scope.op_id.clone(),
                        verb: AgentCommandVerb::Interrupt,
                        owner_control: true,
                        args: json!({}),
                        turn_id: Some(turn.clone()),
                        request_id: None,
                        context: Vec::new(),
                        model_override: None,
                        effort_override: None,
                        config_revision: None,
                    })
                    .await?;
            }
            if !events
                .wait_for_terminal(&turn, Instant::now() + std::time::Duration::from_secs(10))
                .await
            {
                // Shared custody closes the family, but lack of a terminal
                // fact cannot be reported as an interruption acknowledgement.
                self.shutdown_paths(false).await?;
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task Stop could not prove the captured turn terminal",
                ));
            }
        }
        self.shutdown_paths(false).await
    }
}

/// Endpoint-scoped native exit text for the snapshot readback: the confirmed
/// exit code plus the bounded redacted harness stderr tail when it says
/// anything. Never a turn verdict; an unknown turn next to this text names
/// the crash that ended observation.
fn native_exit_text(
    status: &std::process::ExitStatus,
    stderr: &StderrSnapshot,
    secrets: &[String],
) -> String {
    const MAX_TAIL_BYTES: usize = 2 * 1024;
    let mut text = match status.code() {
        Some(code) => format!("Muse native exited (code {code})"),
        None => "Muse native exited (code unknown)".to_owned(),
    };
    let policy = SecretPolicy::new(secrets.iter().cloned());
    let tail = policy.redact_text(stderr.text.trim());
    if !tail.is_empty() {
        let mut end = tail.len().min(MAX_TAIL_BYTES);
        while !tail.is_char_boundary(end) {
            end -= 1;
        }
        text.push_str("; stderr tail: ");
        text.push_str(&tail[..end]);
        if tail.len() > MAX_TAIL_BYTES || stderr.truncated {
            text.push('\u{2026}');
        }
    }
    text
}

async fn terminate_session(
    session: &mut AgentSession,
    force: bool,
    deadline: Instant,
) -> Result<()> {
    let settlement_deadline = deadline - STOP_RESPONSE_RESERVE;
    let native_deadline = settlement_deadline - STOP_SETTLEMENT_RESERVE;
    let result = {
        let events = &session.events;
        let native = &mut session.native;
        let begin = events.begin_stop();
        let native = async move {
            let process_exit = if force {
                native
                    .transport
                    .terminate_dropping_input(true, native_deadline)
                    .await
            } else {
                native
                    .transport
                    .close_gracefully(native_deadline, true)
                    .await
            };
            let drained = native.await_output_drained(native_deadline).await;
            (process_exit, drained)
        };
        let end = events.end_stop();
        stop_owned_session(
            "Muse",
            Some((native_deadline, settlement_deadline)),
            begin,
            native,
            end,
        )
        .await
    };
    session.phase = if result.is_ok() {
        SessionPhase::Stopped
    } else {
        SessionPhase::Unknown
    };
    result
}

/// A `configure` model and/or effort request. Admission already gated the
/// fields against `ConfigureSupport`; this re-checks shape so a malformed
/// dispatch refuses before any native write.
fn parse_configure_request(args: &Value) -> Result<eliot_core::ConfigureCommandArgs> {
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.trim().is_empty())
        .map(str::to_owned);
    let effort = args
        .get("effort")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(effort) = effort.as_deref()
        && !is_reasoning_effort_tier(effort)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("Muse effort {effort} is not a supported reasoning tier"),
        ));
    }
    if model.is_none() && effort.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Muse configure needs a model or an effort",
        ));
    }
    Ok(eliot_core::ConfigureCommandArgs { model, effort })
}

impl MusePlugin {
    /// Recover only a terminal record for the retained native session and run.
    /// A fresh metadata host never resumes the session or sends a turn.
    async fn historical_turn_evidence(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Muse",
            "native.turn_evidence",
        )?;
        let request: NativeTurnEvidenceRequest =
            decode(raw, "Muse native turn evidence binding is invalid")?;
        ensure_reader_harness(&request.profile, "muse", "Muse", "native.turn_evidence")?;
        if request.detector_op_id.is_some()
            || !eliot_plugin::turn_readback::is_native_uuid(&request.native_ref)
            || !eliot_plugin::turn_readback::is_native_uuid(&request.turn_id)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse historical turn requires native session and run IDs",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        let program = required_native_cmd(
            &request.profile,
            "Muse native turn evidence requires a discovered native cmd",
        )?;
        let environment = target_environment(
            Some(&request.target_environment),
            request.profile.get("pass_env"),
            "Muse",
        )?;
        let launch = NativeLaunch {
            program: OsString::from(program),
            args: vec![OsString::from("serve")],
            cwd: Path::new(&initialized.instance_dir).to_path_buf(),
            environment: environment.variables,
        };
        let policy = SecretPolicy::new(environment.secrets.iter());
        let mut native = NativeProcess::spawn(launch, policy).await?;
        let client = native.client();
        let deadline = Instant::now() + std::time::Duration::from_secs(20);
        let read = async {
            let identity_value = client
                .call(
                    "initialize",
                    serde_json::to_value(native_initialize_params(true, None)).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Muse initialize params could not be encoded",
                        )
                    })?,
                    deadline,
                )
                .await?;
            let identity: crate::native::types::NativeInitializeResult =
                serde_json::from_value(identity_value.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse initialize response was invalid",
                    )
                })?;
            if identity.schema.fingerprint.trim().is_empty()
                || identity_value
                    .pointer("/serverInfo/version")
                    .and_then(Value::as_str)
                    != Some("1.4.25")
                || identity_value
                    .get("sessionDurability")
                    .and_then(Value::as_str)
                    != Some("durable")
                || muse_scope(&identity.muse_home) != request.native_scope
            {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "Muse history reader did not prove the retained native scope and durable protocol",
                ));
            }
            client.notify("initialized", None, deadline).await?;
            // A persisted view can synthesize a failed completion from an
            // unfinished run prefix. Only the raw durable run terminal is
            // sufficient for historical settlement.
            let home = PathBuf::from(identity.muse_home);
            let session_id = request.native_ref.clone();
            let run_id = request.turn_id.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                read_durable_muse_terminal(&home, &session_id, &run_id, deadline)
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse history reader stopped unexpectedly",
                )
            })??;
            Ok(json!({"native_scope":request.native_scope,
                "native_ref":request.native_ref,"turn_id":request.turn_id,"outcome":outcome}))
        };
        let result = tokio::time::timeout_at(deadline, read)
            .await
            .unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorCode::Unavailable,
                    "Muse history reader exceeded its deadline",
                ))
            });
        let close = native
            .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
            .await;
        close?;
        result
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// reader instance queries `model/list` on a transient `muse serve`
    /// and refreshes only an empty snapshot. No session, no turn, no input
    /// and no inference. The native `isDefault` marker (when the installed
    /// host supplies it) projects as the catalogue default; absent or
    /// all-false stays unknown and is never invented by list order.
    async fn model_list(&self, raw: &Value) -> Result<Value> {
        let snapshot = model_catalogue_profile(
            raw,
            self.session.is_some() || self.failed_start.is_some(),
            "muse",
            "Muse",
            false,
        )?;
        let program =
            required_native_cmd(snapshot, "Muse model.list requires a discovered native cmd")?;
        let cwd = std::env::current_dir().map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse model.list could not read its cwd",
            )
        })?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        let environment = target_environment(
            raw.get("target_environment"),
            snapshot.get("pass_env"),
            "Muse",
        )?;
        let launch = NativeLaunch {
            program: OsString::from(program),
            args: vec![OsString::from("serve")],
            cwd,
            environment: environment.variables,
        };
        let policy = SecretPolicy::new(environment.secrets.iter().chain([&initialized.credential]));
        let mut host = catalogue::CatalogueHost::open(
            &launch,
            Path::new(&initialized.instance_dir),
            &policy,
            false,
            true,
        )
        .await?;
        host.close().await?;
        if host.catalogue.models.is_empty() && host.refresh_failed() {
            return Err(host.catalogue_error(Error::new(
                ErrorCode::NativeModelUnavailable,
                "Muse model/list still returned an empty catalogue",
            )));
        }
        catalogue::include_cached_contributors(
            &mut host.catalogue,
            Path::new(&host.identity.muse_home),
        );
        let (models, default_id) = project_model_catalog(host.catalogue.models);
        Ok(json!({"models": models, "default": default_id}))
    }

    /// Read-only proof of the exact external session and its released native lease.
    async fn task_external_probe(&self, raw: &Value) -> Result<Value> {
        #[cfg(not(windows))]
        {
            let _ = raw;
            Err(Error::new(
                ErrorCode::Unsupported,
                "Muse external Task adoption is supported only on Windows",
            ))
        }
        #[cfg(windows)]
        {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Probe {
                profile: Value,
                target_environment: Value,
                workspace: String,
                native: eliot_core::TaskNativeSession,
                model: String,
            }
            let probe: Probe = decode(raw, "Muse external Task probe params are invalid")?;
            probe.native.validate()?;
            let initialized = self
                .initialized
                .as_ref()
                .filter(|instance| instance.credential.is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "Muse external Task probe requires a credentialless reader",
                    )
                })?;
            let workspace = Path::new(&probe.workspace).canonicalize().map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse external Task workspace could not be canonicalized",
                )
            })?;
            if !workspace.is_dir() {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse external Task workspace is not a directory",
                ));
            }
            let snapshot = model_catalogue_profile(&probe.profile, false, "muse", "Muse", false)?;
            let program = required_native_cmd(
                snapshot,
                "Muse external Task probe requires a discovered native cmd",
            )?;
            let environment = target_environment(
                Some(&probe.target_environment),
                snapshot.get("pass_env"),
                "Muse",
            )?;
            let policy =
                SecretPolicy::new(environment.secrets.iter().chain([&initialized.credential]));
            let launch = NativeLaunch {
                program: OsString::from(program),
                args: vec![OsString::from("serve")],
                cwd: workspace.clone(),
                environment: environment.variables,
            };
            let mut native = NativeProcess::spawn(launch, policy).await?;
            let client = native.client();
            let deadline = Instant::now() + RPC_TIMEOUT;
            let result = async {
                let identity_value = client
                    .call(
                        "initialize",
                        serde_json::to_value(native_initialize_params(true, Some("userShell"))).map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Muse initialize params could not be encoded",
                            )
                        })?,
                        deadline,
                    )
                    .await?;
                let identity: crate::native::types::NativeInitializeResult =
                    serde_json::from_value(identity_value.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse initialize response was invalid",
                        )
                    })?;
                if identity.schema.fingerprint.trim().is_empty()
                    || identity_value
                        .pointer("/serverInfo/version")
                        .and_then(Value::as_str)
                        != Some("1.4.25")
                    || identity_value
                        .get("experimentalApi")
                        .and_then(Value::as_bool)
                        != Some(true)
                    || identity_value
                        .get("sessionDurability")
                        .and_then(Value::as_str)
                        != Some("durable")
                    || !identity
                        .granted_capabilities
                        .iter()
                        .any(|capability| capability == "userShell")
                {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "Muse did not negotiate the qualified external adoption protocol and capabilities",
                    ));
                }
                if probe.native.native_scope != muse_scope(&identity.muse_home) {
                    return Err(Error::new(ErrorCode::NativeScopeUnverified, "Muse external session scope differs from the qualified route's native store"));
                }
                client.notify("initialized", None, deadline).await?;
                let read_value =
                    read_owned_session_value(&client, &probe.native.native_ref, deadline).await?;
                let session_path = read_value
                    .pointer("/session/path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse session/read omitted the durable session path",
                        )
                    })?;
                let reported_session_path = Path::new(session_path);
                let session_path = reported_session_path.canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path could not be canonicalized",
                    )
                })?;
                let muse_home = Path::new(&identity.muse_home).canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse native data root could not be canonicalized",
                    )
                })?;
                if !session_path.starts_with(&muse_home) || !session_path.is_file() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path is outside the native data root",
                    ));
                }
                if path_has_reparse_component(reported_session_path, &muse_home) {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path contains a reparse point",
                    ));
                }
                let reported_lease_path = session_path.with_file_name(".session.lock");
                let lease_path = reported_lease_path.canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session lease path could not be canonicalized",
                    )
                })?;
                if !lease_path.starts_with(&muse_home)
                    || !lease_path.is_file()
                    || path_has_reparse_component(&reported_lease_path, &muse_home)
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session lease path is outside the trusted native data root",
                    ));
                }
                let lease = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&lease_path)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session lease file could not be opened",
                        )
                    })?;
                lease.try_lock().map_err(|error| {
                    let detail = match error {
                        std::fs::TryLockError::WouldBlock => {
                            "Muse external session writer lease is still held"
                        }
                        _ => "Muse external session writer lease could not be verified",
                    };
                    Error::new(ErrorCode::CustodyUnproven, detail)
                })?;
                let locked_view = read_owned_session_value(&client, &probe.native.native_ref, deadline).await?;
                if locked_view.pointer("/session/path").and_then(Value::as_str)
                    .is_none_or(|path| Path::new(path) != reported_session_path)
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path changed during the lease probe",
                    ));
                }
                let read: NativeSessionReadResult =
                    serde_json::from_value(locked_view).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session readback was invalid",
                        )
                    })?;
                if read.session.session_id != probe.native.native_ref
                    || !matches!(read.session.provider_id.as_deref(), Some("meta" | "muse"))
                    || read.session.model_id.as_deref() != Some(probe.model.as_str())
                    || !read
                        .session
                        .workspace_root
                        .as_deref()
                        .is_some_and(|root| paths_equal(Path::new(root), &workspace))
                    || read.history.unavailable_reason().is_some()
                    || !matches!(read.session.status.as_str(), "idle" | "notLoaded")
                    || read.session.active_turn_id.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session does not match the exact idle Workspace and model",
                    ));
                }
                if read.session.turn_count != Some(0) {
                    let page = read_backward_page(&client, &probe.native.native_ref, None).await?;
                    if !latest_native_turn_in_events(&page.events, &probe.native.native_ref)?
                        .is_some_and(|(_, terminal)| terminal)
                    {
                        return Err(Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session has no proven terminal turn",
                        ));
                    }
                }
                let pending: NativeApprovalListPendingResult = serde_json::from_value(
                    client
                        .call(
                            "approval/listPending",
                            serde_json::to_value(NativeApprovalListPendingParams {
                                session_id: probe.native.native_ref.clone(),
                            })
                            .map_err(|_| {
                                Error::new(
                                    ErrorCode::Internal,
                                    "Muse pending request params could not be encoded",
                                )
                            })?,
                            deadline,
                        )
                        .await?,
                )
                .map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse pending request readback was invalid",
                    )
                })?;
                if !pending.approvals.is_empty() || !pending.user_inputs.is_empty() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session has pending native requests",
                    ));
                }
                Ok(Value::Null)
            }
            .await;
            let close = native
                .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
                .await;
            result?;
            close?;
            Ok(json!({"released": true, "native": probe.native}))
        }
    }

    /// Read the subscription allowance through the dedicated metadata reader.
    async fn quota_read(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Muse",
            "quota.read",
        )?;
        let params = eliot_plugin::quota::decode(raw)?;
        ensure_reader_harness(&params.profile, "muse", "Muse", "quota.read")?;
        crate::quota::read(params).await
    }
}

async fn read_live_snapshot(
    session: &AgentSession,
    params: &AgentSnapshotParams,
    session_id: &str,
    turn_id: Option<&str>,
) -> Result<Value> {
    let raw = match read_owned_session_value(
        &session.native_client,
        session_id,
        Instant::now() + RPC_TIMEOUT,
    )
    .await
    {
        Ok(raw) => raw,
        Err(_) => {
            return view_unknown_snapshot(
                session,
                params,
                "Muse session/read did not prove the exact owned session",
            );
        }
    };
    let explicit_idle = raw.pointer("/session/activeTurnId") == Some(&Value::Null);
    let readback: NativeSessionReadResult = serde_json::from_value(raw).map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse session/read response was invalid",
        )
    })?;
    let event_status = session.events.status();
    let mut last_turn = if let Some(turn_id) = turn_id {
        let exact_running = readback.session.status == "running"
            && readback.session.active_turn_id.as_deref() == Some(turn_id);
        if !(exact_running || (readback.session.status == "idle" && explicit_idle)) {
            return view_unknown_snapshot(
                session,
                params,
                "Muse session/read did not prove the exact turn was idle or active",
            );
        }
        let retained_command_id = if event_status.active_turn_id.as_deref() == Some(turn_id) {
            Some(event_status.active_command_id.clone())
        } else if let Some(last_turn) = event_status
            .last_turn
            .as_ref()
            .filter(|last_turn| last_turn.turn_id == turn_id)
        {
            Some(last_turn.command_id.clone())
        } else {
            session
                .current_turn
                .as_ref()
                .filter(|(_, retained_turn_id)| retained_turn_id == turn_id)
                .map(|(command_id, _)| Some(command_id.clone()))
        };
        let command_id = match retained_command_id {
            Some(Some(command_id)) if command_id == params.command_id => Some(command_id),
            Some(None) if params.command_id == session.start_command_id => None,
            Some(_) => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse snapshot command did not match the exact retained turn binding",
                );
            }
            None if params.command_id != session.start_command_id => {
                Some(params.command_id.clone())
            }
            None => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse native turn binding is not retained for commandless readback",
                );
            }
        };
        match read_owned_turn(
            &session.native_client,
            session_id,
            turn_id,
            command_id,
            readback.session.active_turn_id.as_deref(),
            &session.secrets,
        )
        .await
        {
            Ok(Some(facts)) => Some(facts),
            _ => {
                return view_unknown_snapshot(
                    session,
                    params,
                    "Muse readback did not prove the exact requested turn",
                );
            }
        }
    } else {
        None
    };
    let event_status = session.events.status();
    if let Some(facts) = &mut last_turn
        && let Some((_, reason)) = event_status
            .model_mismatch
            .as_ref()
            .filter(|(turn, _)| turn == &facts.turn_id)
    {
        facts.final_text = None;
        facts.native_error = Some(reason.clone());
        if facts.terminal {
            facts.status = Some("failed".to_owned());
        }
    }
    let result_known = last_turn
        .as_ref()
        .is_some_and(|turn| turn.final_text.is_some());
    let turn_evidence = last_turn.as_ref().map(|turn| {
        if turn.terminal {
            "session/read+view/page"
        } else {
            "session/read"
        }
    });
    Ok(json!({
        "agent_id": params.agent_id, "generation": params.generation,
        "command_id": params.command_id, "state": session_state(&readback.session),
        "native_scope": session.native_scope, "native_ref": session_id,
        "native_model": readback.session.model_id,
        "active_turn": readback.session.active_turn_id,
        "last_turn": last_turn, "turn_evidence": turn_evidence,
        "native_exit": event_status.native_exit,
        "batch_unknown": event_status.batch_unknown,
        "source_unknown": event_status.source_unknown || readback.history.unavailable_reason().is_some(),
        "result_known": result_known,
    }))
}

fn view_unknown_snapshot(
    session: &AgentSession,
    params: &AgentSnapshotParams,
    reason: &str,
) -> Result<Value> {
    let mut snapshot = unknown_snapshot(params, reason)?;
    snapshot["native_scope"] = json!(session.native_scope);
    snapshot["native_ref"] = json!(session.session_id);
    snapshot["active_turn"] = json!(session.events.status().active_turn_id);
    snapshot["turn_evidence"] = Value::Null;
    snapshot["native_exit"] = json!(session.events.status().native_exit);
    snapshot["batch_unknown"] = json!(session.events.status().batch_unknown);
    Ok(snapshot)
}

fn active_model_mismatch(status: &EventStatus) -> Option<&str> {
    status
        .model_mismatch
        .as_ref()
        .filter(|(turn, _)| status.active_turn_id.as_deref() == Some(turn))
        .map(|(_, reason)| reason.as_str())
}

/// Fresh exact idle proof for the send gate (k167b): one raw
/// `session/read`, checked with #427's exact rule (exact session, status
/// `idle`, explicitly null `activeTurnId`, healthy history). Any failure —
/// transport, schema, or unproven state — is not idle: the caller rejects
/// instead of dispatching.
async fn session_read_proves_owned_idle(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> bool {
    if Instant::now() >= deadline {
        return false;
    }
    match read_owned_session_value(client, session_id, deadline).await {
        Ok(value) => crate::events::session_read_proves_idle(&value, session_id),
        Err(_) => false,
    }
}

async fn read_owned_session_value(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> Result<Value> {
    let value = client
        .call(
            "session/read",
            serde_json::to_value(NativeSessionReadParams {
                session_id: session_id.to_owned(),
                exclude_items: Some(true),
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/read params could not be encoded",
                )
            })?,
            deadline,
        )
        .await?;
    let owned = value
        .get("session")
        .and_then(|session| session.get("sessionId"))
        .and_then(Value::as_str);
    if owned != Some(session_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse session/read returned another native session",
        ));
    }
    Ok(value)
}

async fn read_owned_session_at(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> Result<NativeSessionReadResult> {
    let value = read_owned_session_value(client, session_id, deadline).await?;
    serde_json::from_value(value).map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse session/read response was invalid",
        )
    })
}

async fn read_owned_session(
    client: &NativeClient,
    session_id: &str,
) -> Result<NativeSessionReadResult> {
    read_owned_session_at(client, session_id, Instant::now() + RPC_TIMEOUT).await
}

/// Prove Muse actually relocated an adopted session before the Task's first
/// business input. The userShell request is a fixed read-only path query; its
/// durable completion must bind to this command and session exactly.
async fn verify_task_workspace_user_shell(
    client: &NativeClient,
    session_id: &str,
    workspace: &Path,
) -> Result<()> {
    const COMMAND: &str = "(Get-Location).ProviderPath";
    const OUTPUT_LIMIT: usize = 4096;
    let command_id = new_command_id();
    let acknowledgement = client
        .call(
            "session/userShell",
            json!({
                "commandId": command_id,
                "sessionId": session_id,
                "commandText": COMMAND,
            }),
            Instant::now() + RPC_TIMEOUT,
        )
        .await?;
    if acknowledgement.get("commandId").and_then(Value::as_str) != Some(command_id.as_str())
        || acknowledgement.get("status").and_then(Value::as_str) != Some("accepted")
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse did not acknowledge the exact external workspace proof command",
        ));
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let page: NativeViewPageResult = serde_json::from_value(
            client
                .call(
                    "view/page",
                    serde_json::to_value(NativeViewPageParams {
                        session_id: session_id.to_owned(),
                        limit: 64,
                        direction: Some("backward".to_owned()),
                        cursor: None,
                    })
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Muse workspace proof page params could not be encoded",
                        )
                    })?,
                    deadline,
                )
                .await?,
        )
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Muse workspace proof page was invalid",
            )
        })?;
        for event in page
            .events
            .iter()
            .filter(|event| event.method == "item/completed")
        {
            let params = &event.params;
            if params.get("sessionId").and_then(Value::as_str) != Some(session_id)
                || params.pointer("/item/commandId").and_then(Value::as_str)
                    != Some(command_id.as_str())
            {
                continue;
            }
            let item = params.get("item").ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse workspace proof completion omitted its item",
                )
            })?;
            let output = item
                .get("visibleOutput")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse workspace proof completion omitted its output",
                    )
                })?;
            if item.get("kind").and_then(Value::as_str) != Some("userShell")
                || item.get("status").and_then(Value::as_str) != Some("completed")
                || item.get("turnId") != Some(&Value::Null)
                || item.get("commandText").and_then(Value::as_str) != Some(COMMAND)
                || item.get("exitCode").and_then(Value::as_i64) != Some(0)
                || output.len() > OUTPUT_LIMIT
                || !paths_equal(Path::new(output.trim()), workspace)
            {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse did not prove the adopted session working directory",
                ));
            }
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Muse workspace proof command did not complete before its deadline",
            ));
        }
        eliot_plugin::retry::wait_until(Some(
            Instant::now() + std::time::Duration::from_millis(100),
        ))
        .await;
    }
}

/// One backward `view/page` fetch. The page itself is in ascending order.
async fn read_backward_page(
    client: &NativeClient,
    session_id: &str,
    cursor: Option<String>,
) -> Result<NativeViewPageResult> {
    read_view_page(client, session_id, "backward", cursor, None).await
}

async fn read_start_by_command(
    client: &NativeClient,
    session_id: &str,
    command_id: &str,
    deadline: Instant,
) -> Option<String> {
    if Instant::now() >= deadline {
        return None;
    }
    let page = read_view_page(client, session_id, "backward", None, Some(deadline))
        .await
        .ok()?;
    let turn = page
        .events
        .into_iter()
        .filter(|event| event.method == "turn/started")
        .filter_map(|event| {
            serde_json::from_value::<NativeTurnStartedNotification>(event.params).ok()
        })
        .find(|event| {
            event.session_id == session_id
                && event.command_id == command_id
                && !event.turn_id.trim().is_empty()
        })
        .map(|event| event.turn_id);
    // A matching frame observed after the current readback deadline cannot
    // settle this attempt.
    if Instant::now() >= deadline {
        None
    } else {
        turn
    }
}

async fn read_view_page(
    client: &NativeClient,
    session_id: &str,
    direction: &str,
    cursor: Option<String>,
    deadline: Option<Instant>,
) -> Result<NativeViewPageResult> {
    let params = NativeViewPageParams {
        session_id: session_id.to_owned(),
        limit: VIEW_PAGE_SIZE,
        direction: Some(direction.to_owned()),
        cursor,
    };
    let page_deadline = Instant::now() + RPC_TIMEOUT;
    let deadline = deadline.map_or(page_deadline, |deadline| deadline.min(page_deadline));
    serde_json::from_value(
        client
            .call(
                "view/page",
                serde_json::to_value(params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse view/page params could not be encoded",
                    )
                })?,
                deadline,
            )
            .await?,
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse view/page response was invalid",
        )
    })
}

fn check_configure_model_ack(response: Value, command_id: &str) -> Result<()> {
    let ack: NativeSessionSetModelResult = serde_json::from_value(response).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "Muse session/setModel ack did not match the installed schema",
        )
    })?;
    if ack.command_id != command_id || ack.status != "accepted" {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Muse session/setModel did not acknowledge the exact submitted command",
        ));
    }
    Ok(())
}

/// Read the newest effort report after the start or resume reply's view head.
/// An older setting in the retained history cannot contradict the new setter.
async fn read_effective_reasoning_effort(
    client: &NativeClient,
    session_id: &str,
    start_cursor: &str,
) -> Result<Option<String>> {
    let response = read_view_page(
        client,
        session_id,
        "forward",
        Some(start_cursor.to_owned()),
        None,
    )
    .await?;
    for event in response.events.iter().rev() {
        if event.method.as_str() != "session/reasoningEffortChanged" {
            continue;
        }
        let changed: NativeSessionReasoningEffortChangedNotification =
            serde_json::from_value(event.params.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse view session/reasoningEffortChanged did not match the 1.4 schema",
                )
            })?;
        if changed.session_id != session_id {
            continue;
        }
        return Ok(Some(changed.reasoning_effort));
    }
    Ok(None)
}

/// Accepting `idle`/`notLoaded` here is NOT proof the generation-1 host is
/// gone (muse.md: "`notLoaded` alone does not prove session closure"). Eliot
/// guarantees the old generation is terminal before this plugin ever runs:
/// the Store admits resume only for a Stopped/Failed/Lost generation with no
/// active turn (`crates/eliot-store/src/admission.rs`, resume arm), rechecks
/// that gate at dispatch (`crates/eliot-store/src/dispatch.rs`, resume arm),
/// and refuses while a stop is still in flight. The preflight only checks the
/// retained session is resumable by this new generation.
async fn verify_resume_preflight(
    client: &NativeClient,
    session_id: &str,
    retained_turn: Option<&str>,
    retained_unknown: bool,
) -> Result<()> {
    let readback = read_owned_session(client, session_id).await?;
    if let Some(reason) = readback.history.unavailable_reason() {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            format!("Muse retained view is unavailable ({})", reason.label()),
        ));
    }
    let session = readback.session;
    // The newest turn lives at the view head, so one backward page proves
    // it; the retained no-turn case needs no scan because the session turn
    // counter proves absence exactly.
    let newest_turn = match retained_turn {
        Some(retained_turn) => read_resume_turn_status(client, session_id, retained_turn).await?,
        None => None,
    };
    ResumePreflight {
        vendor: "Muse",
        subject: "session",
        runtime_resumable: matches!(session.status.as_str(), "idle" | "notLoaded"),
        retained_turn,
        retained_unknown,
        newest_turn: newest_turn
            .as_ref()
            .map(|(id, terminal)| (id.as_str(), *terminal)),
        active_turn: session
            .active_turn_id
            .is_some_and(|turn| !turn.trim().is_empty()),
        proves_no_turn: session.turn_count == Some(0),
    }
    .verify()?;
    Ok(())
}

/// Latest applicable resume turn. A terminal native turn created only to
/// consume a visible background-terminal inbox item is not a Swarm work turn;
/// skip exactly that proved cancelled tail, matching Codex's standalone
/// compaction treatment. Any additional or ambiguous turn stays the readback.
async fn read_resume_turn_status(
    client: &NativeClient,
    session_id: &str,
    retained_turn: &str,
) -> Result<Option<(String, bool)>> {
    let response = read_backward_page(client, session_id, None).await?;
    let newest = latest_native_turn_in_events(&response.events, session_id)?;
    if let Some((newest_id, true)) = newest.as_ref()
        && newest_id != retained_turn
        && prove_cancelled_background_wake_tail(
            &response.events,
            session_id,
            retained_turn,
            newest_id,
        )
    {
        return Ok(Some((retained_turn.to_owned(), true)));
    }
    Ok(newest)
}

async fn verify_task_resume_preflight(client: &NativeClient, session_id: &str) -> Result<()> {
    let retained = read_owned_session(client, session_id).await?;
    let session = retained.session;
    if retained.history.unavailable_reason().is_some()
        || !matches!(session.status.as_str(), "idle" | "notLoaded")
        || session.active_turn_id.is_some()
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse Task retained session is not proven idle with readable history",
        ));
    }
    if session.turn_count != Some(0) {
        let page = read_backward_page(client, session_id, None).await?;
        let latest = latest_native_turn_in_events(&page.events, session_id)?;
        let terminal = latest.is_some_and(|(turn_id, terminal)| {
            terminal
                // Preserve the exact known summary fallback, also used
                // when 1.4.25 omits a cancelled completion from the page.
                || retained.last_turn.as_ref().is_some_and(|last| {
                    last.turn_id == turn_id && last.terminal != NativeTurnTerminal::Other
                })
        });
        if !terminal {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Muse Task retained session has no proven terminal turn",
            ));
        }
    }
    Ok(())
}

/// Newest scoped turn, with terminal proof only from an exact, complete
/// `turn/completed` event. A start without its terminal is not proof.
fn latest_native_turn_in_events(
    events: &[NativeUnframedViewEvent],
    session_id: &str,
) -> Result<Option<(String, bool)>> {
    for event in events.iter().rev() {
        match event.method.as_str() {
            "turn/completed" => {
                if let Some(completed) = view_terminal(event, session_id, None)? {
                    return Ok(Some((completed.turn_id, true)));
                }
            }
            "turn/started" => {
                let started: NativeTurnStartedNotification =
                    serde_json::from_value(event.params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse view turn/started did not match the 1.4 schema",
                        )
                    })?;
                if started.session_id != session_id {
                    continue;
                }
                if started.turn_id.trim().is_empty() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse view turn/started omitted its exact turn",
                    ));
                }
                return Ok(Some((started.turn_id, false)));
            }
            _ => {}
        }
    }
    Ok(None)
}

/// View callers share the live DTO checks plus exact correlation. A newer
/// open enum member can prove terminality without becoming a known result.
fn view_terminal(
    event: &NativeUnframedViewEvent,
    session_id: &str,
    turn_id: Option<&str>,
) -> Result<Option<NativeTurnCompletedNotification>> {
    let observed_id = |field: &str| {
        event.params[field]
            .as_str()
            .filter(|id| !id.trim().is_empty())
    };
    if observed_id("sessionId").is_some_and(|observed| observed != session_id)
        || turn_id.is_some_and(|turn| observed_id("turnId").is_some_and(|id| id != turn))
    {
        return Ok(None);
    }
    let completed =
        NativeTurnCompletedNotification::decode(&event.params, ErrorCode::NativeReadback)?;
    if !completed.has_terminal_proof() {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse failed view terminal omitted its structured error",
        ));
    }
    Ok(Some(completed))
}

/// A native wake during shutdown can append a cancelled turn after the
/// Store's last work turn. Recognize only a complete background-terminal
/// wake in the same page, with no intervening input or tool work.
fn prove_cancelled_background_wake_tail(
    events: &[NativeUnframedViewEvent],
    session_id: &str,
    retained_turn: &str,
    newest_turn: &str,
) -> bool {
    let [prefix @ .., started, drained, attempt, completed] = events else {
        return false;
    };
    let owned_session =
        |event: &NativeUnframedViewEvent| event.params["sessionId"].as_str() == Some(session_id);
    let wake_event = |event: &NativeUnframedViewEvent, method: &str| {
        event.method == method
            && owned_session(event)
            && event.params["turnId"].as_str() == Some(newest_turn)
    };
    // The native receipt names the specific run that drained the background
    // completion item. It must appear between start and the model attempt.
    if !wake_event(started, "turn/started")
        || started.params["commandId"].as_str() != Some(newest_turn)
        || drained.method != "backgroundTerminal/inboxItemDrained"
        || !owned_session(drained)
        || drained.params["deliveryVisible"].as_bool() != Some(true)
        || !drained.params["itemId"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty())
        || drained
            .params
            .pointer("/drainTargetRunStream/kind")
            .and_then(Value::as_str)
            != Some("run")
        || drained
            .params
            .pointer("/drainTargetRunStream/id")
            .and_then(Value::as_str)
            != Some(newest_turn)
        || !wake_event(attempt, "turn/modelAttemptStarted")
        || !wake_event(completed, "turn/completed")
        || !view_terminal(completed, session_id, Some(newest_turn)).is_ok_and(|terminal| {
            terminal.is_some_and(|terminal| terminal.terminal == NativeTurnTerminal::Cancelled)
        })
    {
        return false;
    }

    // The final revisions of items from the retained turn can arrive after
    // its terminal. Require that anchor directly before the wake and revisions.
    let Some(anchor) = prefix.iter().rev().find(|event| {
        !(matches!(event.method.as_str(), "item/updated" | "item/completed")
            && owned_session(event)
            && event.params.pointer("/item/turnId").and_then(Value::as_str) == Some(retained_turn))
    }) else {
        return false;
    };
    anchor.method == "turn/completed"
        && view_terminal(anchor, session_id, Some(retained_turn))
            .is_ok_and(|terminal| terminal.is_some())
}

async fn read_owned_turn(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    command_id: Option<String>,
    active_turn_id: Option<&str>,
    secrets: &[String],
) -> Result<Option<TurnFacts>> {
    if active_turn_id == Some(turn_id) {
        return Ok(Some(TurnFacts {
            command_id,
            turn_id: turn_id.to_owned(),
            status: Some("inProgress".to_owned()),
            final_text: None,
            native_error: None,
            terminal: false,
        }));
    }
    read_owned_turn_history(client, session_id, turn_id, command_id, secrets, true).await
}

pub(crate) async fn prove_owned_terminal_turn(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    secrets: &[String],
) -> Result<bool> {
    Ok(
        read_owned_turn_history(client, session_id, turn_id, None, secrets, false)
            .await?
            .is_some(),
    )
}

async fn read_owned_turn_history(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    command_id: Option<String>,
    secrets: &[String],
    needs_final_text: bool,
) -> Result<Option<TurnFacts>> {
    // Late item admission needs only the exact terminal receipt. Snapshot
    // readback also looks for final text, including on earlier view pages.
    let policy = SecretPolicy::new(secrets.iter().cloned());
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    let mut terminal: Option<String> = None;
    let mut final_text: Option<String> = None;
    let mut native_error: Option<String> = None;
    'pages: for _ in 0..MAX_VIEW_PAGES {
        let response = read_backward_page(client, session_id, cursor.clone()).await?;
        for event in response.events.iter().rev() {
            if !needs_final_text && event.method != "turn/completed" {
                continue;
            }
            observe_view_event(
                event,
                session_id,
                turn_id,
                &policy,
                &mut terminal,
                &mut final_text,
                &mut native_error,
            )?;
            if terminal.is_some() && (!needs_final_text || final_text.is_some()) {
                break 'pages;
            }
        }
        match response.next_cursor {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.clone()) => {
                cursor = Some(next);
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse view cursor repeated",
                ));
            }
            None => break,
        }
    }
    let Some(status) = terminal else {
        return Ok(None);
    };
    Ok(Some(TurnFacts {
        command_id,
        turn_id: turn_id.to_owned(),
        status: Some(status),
        final_text,
        native_error,
        terminal: true,
    }))
}

/// Fold one durable-sourced view record into the turn readback. Records for
/// other sessions or turns are skipped; a malformed record for the exact
/// requested turn fails the readback instead of guessing.
fn observe_view_event(
    event: &NativeUnframedViewEvent,
    session_id: &str,
    turn_id: &str,
    policy: &SecretPolicy,
    terminal: &mut Option<String>,
    final_text: &mut Option<String>,
    native_error: &mut Option<String>,
) -> Result<()> {
    match event.method.as_str() {
        "turn/completed" => {
            if let Some(completed) = view_terminal(event, session_id, Some(turn_id))?
                && terminal.is_none()
            {
                *terminal = Some(completed.terminal.projection().0.to_owned());
                // Keep the same bounded and redacted native error as live.
                if native_error.is_none() {
                    *native_error = turn_native_error(&completed, policy);
                }
            }
        }
        "item/completed" => {
            let completed: NativeItemCompletedNotification =
                serde_json::from_value(event.params.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse view item/completed did not match the 1.4 schema",
                    )
                })?;
            if completed.session_id != session_id
                || completed.item.kind != "agentMessage"
                || completed.item.turn_id.as_deref() != Some(turn_id)
            {
                return Ok(());
            }
            if final_text.is_none()
                && let Some(text) = completed.item.text.as_deref()
                && text.len() <= eliot_plugin::MAX_EVENT_BYTES
            {
                *final_text = Some(policy.redact_text(text));
            }
        }
        _ => {}
    }
    Ok(())
}

fn session_state(session: &NativeSession) -> &'static str {
    match session.status.as_str() {
        "idle" => "idle",
        "running" => "busy",
        _ => "unknown",
    }
}

/// Adopt a resume late-joiner pointer set. The observation counter is
/// captured before the pull, the pulled full params are described
/// (shape-validated; turn liveness is checked when the event path applies
/// them), and the event path adopts what still binds — guarded so a newer
/// stream resolution always wins over this stale snapshot. Returns whether
/// the pull itself landed; adoption never fails the resume either way.
async fn adopt_resume_snapshot(
    client: &NativeClient,
    events: &EventHandle,
    session_id: &str,
    pointers: &[crate::native::types::NativePendingRequestPointer],
) -> bool {
    let capture = events.status().observation;
    let expected = pointers
        .iter()
        .filter_map(|pointer| pointer.request_id())
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let params = NativeApprovalListPendingParams {
        session_id: session_id.to_owned(),
    };
    let encoded = serde_json::to_value(params).unwrap_or(Value::Null);
    let pulled: Option<NativeApprovalListPendingResult> = client
        .call(
            "approval/listPending",
            encoded,
            Instant::now() + RPC_TIMEOUT,
        )
        .await
        .ok()
        .and_then(|value| serde_json::from_value(value).ok());
    let Some(pulled) = pulled else {
        let _ = events
            .adopt_pulled(Vec::new(), expected, capture, false)
            .await;
        return false;
    };
    let wanted = expected
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut entries = Vec::new();
    let mut snapshot_had_undecodable = false;
    for approval in &pulled.approvals {
        if !wanted.contains(approval.approval_id.as_str()) {
            continue;
        }
        let raw = serde_json::to_value(approval).unwrap_or(Value::Null);
        // The pull is session-scoped but the binding is still verified: a
        // foreign-session entry fails describe and is skipped, never adopted.
        // Skipped entries are reported (the event path gaps them) instead of
        // silently dropped; adoption still never fails the resume.
        match describe_request("approval/request", &raw, session_id, &approval.turn_id) {
            Ok(entry) => entries.push(entry),
            Err(_) => snapshot_had_undecodable = true,
        }
    }
    for prompt in &pulled.user_inputs {
        if !wanted.contains(prompt.user_input_id.as_str()) {
            continue;
        }
        let raw = serde_json::to_value(prompt).unwrap_or(Value::Null);
        match describe_request("userInput/request", &raw, session_id, &prompt.turn_id) {
            Ok(entry) => entries.push(entry),
            Err(_) => snapshot_had_undecodable = true,
        }
    }
    let _ = events
        .adopt_pulled(entries, expected, capture, snapshot_had_undecodable)
        .await;
    true
}

/// Shared contextual error, kept under the local path for the
/// `native::client` test that pins `crate::host::contextual_error`.
pub(crate) use eliot_plugin::session::contextual_error;

pub(crate) fn muse_scope(muse_home: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    let canonical_home = if cfg!(windows) {
        muse_home.to_lowercase()
    } else {
        muse_home.to_owned()
    };
    for byte in canonical_home.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("muse-home:{hash:016x}")
}

/// Read only the exact durable run terminal in Muse's retained session log.
/// The projected view is deliberately excluded: it can synthesize failure.
fn read_durable_muse_terminal(
    home: &Path,
    session_id: &str,
    run_id: &str,
    deadline: Instant,
) -> Result<Option<TurnResolveStatus>> {
    const MAX_BYTES: u64 = 128 * 1024 * 1024;
    const MAX_LINE: u64 = 4 * 1024 * 1024;
    const MAX_LINES: usize = 100_000;
    let unavailable = || {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse durable history could not be verified",
        )
    };
    let bytes = session_id.as_bytes();
    if bytes.get(14) != Some(&b'7') {
        return Err(unavailable());
    }
    let prefix = format!("{}{}", &session_id[..8], &session_id[9..13]);
    let milliseconds = u64::from_str_radix(&prefix, 16).map_err(|_| unavailable())?;
    let date = time::OffsetDateTime::from_unix_timestamp((milliseconds / 1000) as i64)
        .map_err(|_| unavailable())?
        .date();
    let canonical_home = home.canonicalize().map_err(|_| unavailable())?;
    let mut found = None;
    for candidate_date in [date.previous_day(), Some(date), date.next_day()]
        .into_iter()
        .flatten()
    {
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        let path = home
            .join("sessions")
            .join(format!("{:04}", candidate_date.year()))
            .join(format!("{:02}", u8::from(candidate_date.month())))
            .join(format!("{:02}", candidate_date.day()))
            .join(session_id)
            .join("session.jsonl");
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(unavailable()),
        };
        if !metadata.is_file() || found.replace(path).is_some() {
            return Err(unavailable());
        }
    }
    let Some(path) = found else {
        return Ok(None);
    };
    #[cfg(windows)]
    if path_has_reparse_component(&path, &canonical_home) {
        return Err(unavailable());
    }
    #[cfg(not(windows))]
    {
        let mut component = path.as_path();
        while component != canonical_home {
            if std::fs::symlink_metadata(component)
                .map_err(|_| unavailable())?
                .file_type()
                .is_symlink()
            {
                return Err(unavailable());
            }
            component = component.parent().ok_or_else(unavailable)?;
        }
    }
    let file = std::fs::File::open(&path).map_err(|_| unavailable())?;
    let metadata = file.metadata().map_err(|_| unavailable())?;
    let final_path = eliot_plugin::file_final_path(&file).map_err(|_| unavailable())?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES || !final_path.starts_with(&canonical_home)
    {
        return Err(unavailable());
    }
    let mut reader = BufReader::new((&file).take(metadata.len()));
    let mut line = Vec::new();
    let mut outcome = None;
    for _ in 0..MAX_LINES {
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        line.clear();
        let size = (&mut reader)
            .take(MAX_LINE + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| unavailable())?;
        if size == 0 {
            let latest = file.metadata().map_err(|_| unavailable())?;
            if latest.len() != metadata.len() || latest.modified().ok() != metadata.modified().ok()
            {
                return Err(unavailable());
            }
            return Ok(outcome);
        }
        if size as u64 > MAX_LINE || !line.ends_with(b"\n") {
            return Err(unavailable());
        }
        if !line
            .windows(run_id.len())
            .any(|part| part == run_id.as_bytes())
        {
            continue;
        }
        let value: Value = serde_json::from_slice(&line).map_err(|_| unavailable())?;
        if value.get("record_type").and_then(Value::as_str) != Some("event")
            || value.get("durability").and_then(Value::as_str) != Some("durable")
            || value.pointer("/stream/kind").and_then(Value::as_str) != Some("session")
            || value.pointer("/stream/id").and_then(Value::as_str) != Some(session_id)
            || value.get("payload_type").and_then(Value::as_str) != Some("runtime.session")
            || value.pointer("/payload/kind").and_then(Value::as_str) != Some("run")
            || value.pointer("/payload/run_id").and_then(Value::as_str) != Some(run_id)
            || value.pointer("/payload/event/kind").and_then(Value::as_str) != Some("terminal")
        {
            continue;
        }
        let terminal = match value
            .pointer("/payload/event/terminal")
            .and_then(Value::as_str)
        {
            Some("completed") => TurnResolveStatus::Completed,
            Some("failed") => TurnResolveStatus::Failed,
            Some("cancelled") => TurnResolveStatus::Interrupted,
            _ => return Err(unavailable()),
        };
        if outcome.replace(terminal).is_some() {
            return Err(unavailable());
        }
    }
    Err(unavailable())
}

#[cfg(windows)]
fn path_has_reparse_component(path: &Path, root: &Path) -> bool {
    use std::os::windows::fs::MetadataExt;
    let mut current = Some(path);
    while let Some(component) = current {
        let Ok(metadata) = std::fs::symlink_metadata(component) else {
            return true;
        };
        if metadata.file_attributes() & 0x400 != 0 {
            return true;
        }
        if component.canonicalize().ok().as_deref() == Some(root) {
            return false;
        }
        current = component.parent();
    }
    true
}

/// Mint a caller-selected SS3.1.1 idempotency handle. A ULID and a UUIDv7
/// share the same 48-bit unix-millisecond prefix, so setting the version and
/// variant bits on fresh ULID bytes yields a valid UUIDv7 without a new
/// dependency; the randomness comes from the ULID generator.
pub(crate) fn new_command_id() -> String {
    let mut bytes = ulid::Ulid::generate().0.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0F) | 0x70;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn command_id_from_ulid(value: &str) -> std::result::Result<String, ulid::DecodeError> {
    let mut bytes = ulid::Ulid::from_string(value)?.0.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0F) | 0x70;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32],
    ))
}

fn muse_manifest() -> PluginManifest {
    PluginManifest::per_agent(
        "muse",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "configure",
            "compact",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "answer",
            "inject",
            "stop",
        ],
        eliot_plugin::protocol::ManifestFeatures {
            discover: false,
            observe: false,
            start_requires_input: false,
            native_children: false,
            task_live_edits: true,
        },
        BTreeMap::from([(
            "controlled".to_owned(),
            stream_sources(&["message", "request", "session", "tool", "turn"]),
        )]),
        "none",
    )
}

/// Native arguments for `muse serve`. Full access passes `--disable-sandbox`
/// at host startup; default/workspace-write retains host-default sandboxing.
fn muse_serve_args(permissions: &str, model: Option<&str>) -> Vec<OsString> {
    let mut args = vec![OsString::from("serve")];
    if let Some(model) = model {
        args.extend([OsString::from("--model"), OsString::from(model)]);
        if is_contributor_model(model) {
            args.extend([OsString::from("--contributor-mode"), OsString::from("on")]);
        }
    }
    if permissions == "danger-full-access" {
        args.push(OsString::from("--disable-sandbox"));
    }
    args
}

async fn check_model_mode(session: &AgentSession, model: &str, deadline: Instant) -> Result<()> {
    let contributor = is_contributor_model(model);
    if session.contributor_mode_forced {
        return if contributor {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Contributor mode is fixed on for this host. Start a new Muse Agent with an ordinary model to use that selector.",
            ))
        };
    }
    if !contributor {
        return Ok(());
    }
    // A host started without an override can use the Owner's native
    // Contributor mode. MSP's settings writes would persist native settings.
    let response = session
        .native_client
        .call("settings/read", json!({}), deadline)
        .await;
    if response
        .ok()
        .and_then(|value| serde_json::from_value::<NativeSettingsReadResult>(value).ok())
        .is_some_and(|settings| settings.values.contributor_mode_enabled)
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Unsupported,
        "Muse Contributor mode is unconfirmed for this host. Enable it in Muse or start a new Agent with a Contributor profile.",
    ))
}

// Unix fixture: the existing NDJSON client talks to an inert local process,
// not to Muse or an account.
#[cfg(all(test, unix))]
mod deadline_readback_tests {
    use super::*;

    #[tokio::test]
    async fn start_readback_ignores_an_expired_or_late_reply_and_correlates_next_read() {
        let script = r#"
while IFS= read -r line; do
  case "$line" in *'"method":"view/page"'*) ;; *) exit 22;; esac
  case "$line" in
    *'"sessionId":"expired"'*) exit 23;;
    *'"sessionId":"late"'*) /bin/sleep 0.3; session=late; turn=too-late;;
    *'"sessionId":"next"'*) session=next; turn=accepted;;
    *) exit 24;;
  esac
  id=${line#*'"id":"'}
  id=${id%%'"'*}
  printf '{"jsonrpc":"2.0","id":"%s","result":{"events":[{"method":"turn/started","params":{"sessionId":"wrong","commandId":"command","turnId":"wrong","viewCursor":"1"}},{"method":"turn/started","params":{"sessionId":"%s","commandId":"wrong","turnId":"wrong-command","viewCursor":"2"}},{"method":"turn/started","params":{"sessionId":"%s","commandId":"command","turnId":"%s","viewCursor":"3"}}]}}\n' "$id" "$session" "$session" "$turn"
done
"#;
        let launch = NativeLaunch {
            program: OsString::from("/bin/sh"),
            args: vec![OsString::from("-c"), OsString::from(script)],
            cwd: std::env::temp_dir(),
            environment: vec![],
        };
        let mut process = NativeProcess::spawn(launch, SecretPolicy::new([] as [&str; 0]))
            .await
            .unwrap();
        let client = process.client();
        assert_eq!(
            read_start_by_command(&client, "expired", "command", Instant::now()).await,
            None
        );
        assert_eq!(
            read_start_by_command(
                &client,
                "late",
                "command",
                Instant::now() + std::time::Duration::from_millis(100)
            )
            .await,
            None
        );
        assert_eq!(
            read_start_by_command(
                &client,
                "next",
                "command",
                Instant::now() + std::time::Duration::from_secs(3)
            )
            .await
            .as_deref(),
            Some("accepted")
        );
        assert!(
            process
                .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
                .await
                .unwrap()
                .success()
        );
    }
}

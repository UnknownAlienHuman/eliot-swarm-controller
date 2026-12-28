mod handle;
mod items;
mod notifications;
mod observations;
mod replies;
mod requests;
mod source;
mod stream;
mod tools;
mod turns;

use super::{model, task};
use handle::Control;
pub(crate) use handle::{EventConfig, EventHandle, InputBinding, SendAssociation, spawn};
pub(crate) use turns::turn_native_error;

use eliot_core::ErrorCode;
use eliot_core::api::{NativeNotice, NativeNoticeKind};
use eliot_core::{
    CommandScope, ContextItem, Error, PendingRequest, ProviderRestriction, Result, SecretPolicy,
    SessionUsage, SourceHealthUpdate,
};
use eliot_plugin::{
    CommitSink, MAX_EVENT_BYTES, PeerClient,
    event_actor::{EventActor, StopDrain, StopRequest},
    event_buffer::{BufferedRpcFrame as BufferedNativeFrame, EarlyEventBuffer},
    native_data::{UNCLASSIFIED_NATIVE_EVENT, unclassified},
    native_lifecycle::{cancellation_deadline, stop_after_cancel, wait_for_containment_stop},
    native_transport::NativeFrameReceiver,
    protocol::{MAX_COMMAND_ID_BYTES, MAX_TEXT_BYTES},
    session::{
        EVENT_DEADLINE, MessageCommit, StreamSource, attach_final_text, attach_native_error,
        attach_provider_restriction, event_id as shared_event_id, native_no_write,
        next_input_outcomes, rejected_control, request_event_id, request_reply_applied,
        request_settlement_event, unknown_control,
    },
    settle::{ModelDisposition, model_disposition},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::{future::Future, path::PathBuf, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};

use crate::native::{
    NativeClient, NativeFrame, StreamState, cancel_exact_turn, native_error_code,
    requests::{
        describe_request, is_newer_approval_requirement, public_request_view,
        refresh_offer_from_raw, reply_for, same_approval_offer,
    },
    types::{
        NativeApprovalDecideResult, NativeApprovalResolvedNotification,
        NativeApprovalUpdatedNotification, NativeHistoryNoneReason, NativeItem,
        NativeItemCompletedNotification, NativeItemReadOutputParams, NativeItemReadOutputResult,
        NativeItemStartedNotification, NativePatchRef, NativeSessionClosedNotification,
        NativeSessionContextUsageNotification, NativeSessionReadResult,
        NativeSessionStartedNotification, NativeSessionTokenUsageNotification,
        NativeSessionViewHealthChangedNotification, NativeTurnCompletedNotification,
        NativeTurnModelAttemptStartedNotification, NativeTurnModelRetryScheduledNotification,
        NativeTurnStartedNotification, NativeTurnTerminal, NativeTurnUnqueuedNotification,
        NativeUserInputAnswerResult, NativeUserInputCancelResult,
        NativeUserInputSettledNotification, NativeViewHealth, NativeWorkflowItemNotification,
        session_usage_from_context_usage, session_usage_from_token_usage, turn_usage,
        turn_usage_from_native,
    },
};

/// Bound on remembered already-applied live view cursors. `view/subscribe`
/// replays `(after, head]` after live facts already queued past `after`, so a
/// replayed cursor must skip normalization instead of committing a second
/// time (the Store rejects the repeated native id and the source latches).
/// The bound covers the replay window; eviction only risks a repeat commit
/// for cursors older than a very long turn, which gaps the same way.
const APPLIED_VIEW_HISTORY: usize = 512;

/// Bounded identities retained by this event actor, newest last.
#[derive(Default)]
struct RecentIds {
    seen: HashSet<String>,
    order: VecDeque<String>,
}

impl RecentIds {
    fn contains(&self, id: &str) -> bool {
        self.seen.contains(id)
    }

    fn insert(&mut self, id: String) {
        if self.seen.insert(id.clone()) {
            self.order.push_back(id);
            while self.order.len() > APPLIED_VIEW_HISTORY {
                if let Some(expired) = self.order.pop_front() {
                    self.seen.remove(&expired);
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct EventStatus {
    pub native_drained: bool,
    pub ready: bool,
    pub session_id: Option<String>,
    pub active_command_id: Option<String>,
    pub active_turn_id: Option<String>,
    /// Latest MSP association. Only source intake can fill in a started turn.
    pub input: Option<InputBinding>,
    /// The last started Task input still owns a steer continuation while
    /// `input` may already describe the next queued SEND.
    pub task_input_scope: Option<CommandScope>,
    /// A queued or unconfirmed write occupies the single native input slot.
    pub send_queued: bool,
    /// The retained generation's `unknown` turn id, when a resume continues
    /// it. Its late native facts name expected history: they are gapped,
    /// never replayed or associated, and never fail readiness. The turn
    /// itself stays unknown for Owner resolution.
    pub retained_unknown_turn: Option<String>,
    pub last_turn: Option<TurnFacts>,
    pub last_manual_compaction: Option<ManualCompaction>,
    pub provider_model_turn: Option<String>,
    pub model_mismatch: Option<(String, String)>,
    /// An exact terminal for the active turn clears the containment deadline.
    turn_stop_at: Option<Instant>,
    /// Confirmed native endpoint exit observed after the last event drain:
    /// exit code plus bounded stderr tail. Endpoint-scoped, never a turn
    /// verdict: an unknown turn next to a recorded exit names the crash
    /// that ended observation instead of proving nothing.
    pub native_exit: Option<String>,
    pub failure: Option<String>,
    pub batch_unknown: bool,
    pub source_unknown: bool,
    /// Lost live view; a private history read cannot re-arm that producer.
    pub view_unavailable: bool,
    /// A turn settled from a bounded durable-view readback while the live
    /// projection was unavailable (k167b): the live source is still
    /// unproven, so the next send keeps its gate until the owned session
    /// proves idle with a fresh `session/read`, even when the actor
    /// readback itself succeeds. Set at terminal commit, cleared by a live
    /// terminal or by `reestablish_idle` after exact idle proof; never
    /// cleared by `clear_stale_idle_latch`.
    pub needs_idle_proof: bool,
    /// The owned native host failed its MCP startup audit (E47): a
    /// host-level posture that persists across turns on that host. Latched
    /// at terminal commit and only cleared by a fresh
    /// host (Agent restart) drops it. While set, follow-up sends are
    /// rejected with the restart action instead of dispatching.
    pub mcp_startup_audit_failed: bool,
    pub view_unavailable_reason: Option<NativeHistoryNoneReason>,
    pub stopped: bool,
    /// Local observation counter: bumped on every stream observation that
    /// touches the pending-request set. An in-memory race guard for stale
    /// request snapshots (resume pointers, listPending pulls), never a
    /// persisted epoch.
    pub observation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManualCompaction {
    pub turn_id: String,
    pub receipt_id: String,
    pub outcome: ManualCompactionOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ManualCompactionOutcome {
    Compacted,
    Noop,
    Failed,
    Cancelled,
}

impl EventStatus {
    /// Clear a stale idle latch left by a settled turn (k167 E44). Historical
    /// gaps stay in the journal; only the live latch resets so the next
    /// follow-up send can re-prove observation. Returns true when anything
    /// was cleared. Refuses to clear while a turn is still active. Never
    /// clears `needs_idle_proof` (a readback-settled terminal keeps its
    /// send gate until a fresh `session/read` proves the owned session
    /// idle) or `mcp_startup_audit_failed` (host-scoped E47 posture).
    pub(crate) fn clear_stale_idle_latch(&mut self) -> bool {
        if self.active_turn_id.is_some() || self.active_command_id.is_some() {
            return false;
        }
        let mut cleared = false;
        if self.view_unavailable {
            self.view_unavailable = false;
            cleared = true;
        }
        if self.view_unavailable_reason.is_some() {
            self.view_unavailable_reason = None;
            cleared = true;
        }
        if self.source_unknown {
            self.source_unknown = false;
            cleared = true;
        }
        if self.failure.as_deref().is_some_and(is_view_related_failure) {
            self.failure = None;
            cleared = true;
        }
        cleared
    }
}

/// View-related failure strings that must not block the next idle follow-up
/// send once its turn has settled (k167 E44). Anything else is left intact.
///
/// The MCP startup-audit failure is deliberately not listed here: that
/// failure names a host-level runtime posture, not a stale live-view latch,
/// so the dedicated host-scoped latch keeps blocking until the Agent
/// restarts on a fresh native host.
pub(crate) fn is_view_related_failure(reason: &str) -> bool {
    reason.contains("native view is unavailable")
        || reason.contains("native observation is unresolved")
        || reason.contains("native view readback is unavailable")
        || reason.contains("native observation remains unresolved")
}

/// Host-level MCP posture failure (E47): the owned native host failed its
/// MCP startup audit, so MCP stays disabled for that host's lifetime.
/// Never a stale live-view latch: it is latched host-scoped at terminal
/// commit and keeps rejecting follow-up sends until the host is replaced.
pub(crate) const MCP_STARTUP_AUDIT_CAUSE: &str = "MCP startup audit failed";

/// Whether free-form native failure text names the MCP startup-audit
/// posture (E47). Matches the fixed native substring, never the redacted
/// surroundings, so secret redaction cannot hide the posture.
pub(crate) fn is_mcp_startup_audit_failure(text: &str) -> bool {
    text.contains(MCP_STARTUP_AUDIT_CAUSE)
}

/// Exact idle proof for a follow-up send (k167b, #427): the raw
/// `session/read` value must name the exact session, report status
/// `idle`, and carry an explicitly null `activeTurnId`. A `running`
/// status with a missing `activeTurnId` deserializes to the same `None`
/// as an explicit null, so the raw value is checked for presence first:
/// omission is never idle proof. The history envelope must also be
/// healthy (no unavailable reason): an unavailable history cannot prove
/// the live source idle.
pub(crate) fn session_read_proves_idle(value: &Value, session_id: &str) -> bool {
    let Some(active) = value
        .get("session")
        .and_then(|session| session.get("activeTurnId"))
    else {
        return false;
    };
    if !active.is_null() {
        return false;
    }
    let Ok(readback) = serde_json::from_value::<NativeSessionReadResult>(value.clone()) else {
        return false;
    };
    readback.session.session_id == session_id
        && readback.session.status == "idle"
        && readback.history.unavailable_reason().is_none()
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct TurnFacts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    pub turn_id: String,
    pub status: Option<String>,
    pub final_text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_error: Option<String>,
    pub terminal: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NativeReplyState {
    Available,
    Writing,
    Written,
    Unknown,
}

struct PendingNativeRequest {
    request: PendingRequest,
    reply_command_id: Option<String>,
    /// Native `commandId` of the outstanding reply while Writing, retained
    /// while its outcome stays Unknown so a later `approval/resolved` can
    /// prove (via `decidedByCommandId`) that this exact decide applied.
    /// Retained on every Unknown outcome (admitted-unproven and ambiguous
    /// alike); cleared only when the entry returns to Available or settles
    /// as Written for a non-decide reply.
    reply_native_command_id: Option<String>,
    reply_state: NativeReplyState,
    /// Observation counter at the last stream update of this entry.
    observed_at: u64,
}

/// Exact binding captured when an `approval/decide` is written, used to
/// qualify the control result against authoritative view frames. Generation
/// rides on the live turn: the captured turn is active at send time, and
/// only frames naming this exact session, turn, and approval can qualify.
#[derive(Clone)]
struct DecideCapture {
    session_id: String,
    turn_id: String,
    approval_id: String,
    decided_seq: i64,
    native_command_id: String,
}

/// Whitelisted view diagnostics for a decide qualification: whether a
/// terminal resolution for this exact decide was observed, and whether it
/// carried a decider id that matched ours. Booleans only, never payload.
#[derive(Clone, Default)]
struct DecideViewDiag {
    resolved_seen: bool,
    decider_present: bool,
    decider_match: bool,
    resolved_decisive: bool,
}

/// Exact decider proof: the resolution names this generation's outstanding
/// decide command id, non-empty on both sides. Anything else — missing,
/// blank, or another decider — proves nothing about our write.
fn resolved_decider_matches(decided_by: Option<&str>, ours: &str) -> bool {
    !ours.trim().is_empty() && decided_by.is_some_and(|id| !id.trim().is_empty() && id == ours)
}

fn native_notification_turn_id(params: &Value) -> Option<&str> {
    params
        .get("turnId")
        .and_then(Value::as_str)
        .or_else(|| params.pointer("/item/turnId").and_then(Value::as_str))
        .or_else(|| model::signal(params).map(|signal| signal.turn_id))
}

/// The retained generation's `unknown` turn, when a resume continues it:
/// the daemon died mid-turn, so the resumed native session replays this
/// turn's late facts. They name expected history for a turn that stays
/// unknown for Owner resolution — never a replay, association, or
/// readiness failure.
fn retained_unknown_exempt(status: &EventStatus, params: &Value) -> bool {
    native_notification_turn_id(params)
        .is_some_and(|turn_id| status.retained_unknown_turn.as_deref() == Some(turn_id))
}

/// Store identities acknowledged during the active turn, independently of
/// the sink's most recent batch and the bounded view-cursor replay history.
#[derive(Default)]
struct TurnMessages {
    acknowledged: HashSet<String>,
    final_text: Option<String>,
    awaiting_model: Vec<(String, String)>,
    awaiting_bytes: usize,
}

#[derive(Default)]
struct TurnModel {
    expected: Option<String>,
    tasks: HashSet<String>,
}

impl TurnMessages {
    async fn complete(
        &mut self,
        source: &mut StreamSource<'_>,
        native_id: String,
        text: String,
        data: Value,
    ) -> Result<()> {
        if self.acknowledged.contains(&native_id) {
            // Readback may carry an older message/revision. Keep the latest
            // acknowledged text instead of replacing it from that snapshot.
            return Ok(());
        }
        // A blank or gapped reply is no terminal text: only a committed fact
        // becomes the turn's final text.
        if source.commit_message(native_id.clone(), data).await? != MessageCommit::Committed {
            return Ok(());
        }
        self.acknowledged.insert(native_id);
        self.final_text = Some(text);
        Ok(())
    }
}

struct EventProcessor {
    native: NativeClient,
    inbox: NativeInbox,
    host: PeerClient,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
    sink: CommitSink,
    task: Option<task::TaskSource>,
    credential: String,
    agent_id: String,
    generation: i64,
    secrets: Vec<String>,
    provider_subscription: Option<u64>,
    model_hold_settings_path: Option<PathBuf>,
    turn_model: TurnModel,
    session_expected_model: Option<String>,
    status: EventStatus,
    buffer: EarlyEventBuffer<BufferedNativeFrame>,
    pending_send: Option<SendAssociation>,
    uncertain_native_starts: HashSet<String>,
    uncertain_native_turns: HashSet<String>,
    active_native_command_id: Option<String>,
    task_steers: HashSet<String>,
    turn_completion_usage: Option<(String, eliot_core::TurnUsage)>,
    pending_completion_usage: Option<(String, eliot_core::TurnUsage)>,
    gap_number: u64,
    accept_frames: bool,
    loss_reason: Option<String>,
    stop_drain: StopDrain,
    writes_blocked: bool,
    gap_reported: bool,
    /// The native transport itself was lost (queue overflow, unplanned close,
    /// malformed frame, unplanned reader end): facts may be missing, so the
    /// source reports a gap once the native frames are drained.
    transport_loss: bool,
    view_stale_reported: bool,
    /// Advance only after successful processing/commit on this actor.
    /// Latest merged session-scoped snapshot from `session/tokenUsage`
    /// (cumulative counted-once totals plus estimated cost) and
    /// `session/contextUsage` (occupancy triple). Never turn expenditure.
    session_usage: Option<SessionUsage>,
    /// Exact active turn that supplied the latest sample, if any.
    session_usage_turn: Option<String>,
    /// Cursors already normalized on this actor. A replayed copy skips
    /// normalization; the first application did the binding and conflict
    /// checks. Remembered only on success, never on gaps or failures.
    applied_view_cursors: RecentIds,
    /// Native turns with a start receipt on this exact parent source. A
    /// resumed MSP session can still emit work from an earlier Runtime.
    observed_turn_starts: RecentIds,
    messages: TurnMessages,
    pending_requests: HashMap<String, PendingNativeRequest>,
    /// Native approval/user-input id to public pending id.
    native_index: HashMap<String, String>,
    /// Terminal resolutions by native id: a resolved request is never
    /// re-adopted from any snapshot, however new the snapshot claims to be.
    resolved_native_ids: HashSet<String>,
    resolved_native_order: VecDeque<String>,
    /// Turn-end drops by native id with the observation counter at the drop:
    /// a pulled snapshot entry is adopted only when no newer stream
    /// observation touched its id.
    dropped_native_at: HashMap<String, u64>,
    dropped_native_order: VecDeque<String>,
    /// Resume-pointer ids not yet seen on the stream: a re-issued request
    /// for one that binds to a dead turn is receipted and dropped as an
    /// orphan instead of gapping the source. Cleared silently at turn end.
    expected_requests: HashSet<String>,
    /// Pulled snapshot entries waiting for a live turn to bind to.
    stashed_entries: Vec<StashedPending>,
    /// Active decide qualification while `pump_decide_proof` pumps frames.
    /// Owning paths (`resolve_approval`, `refresh_approval`,
    /// `process_request`) set the frame proof/diag fields below only after
    /// their own successful validation and required persistence; the pump
    /// reads them only after `handle_frame` returns. `None` outside a pump.
    active_decide: Option<DecideCapture>,
    active_decide_admission: bool,
    frame_decide_proof: bool,
    frame_decide_decisive: bool,
    frame_decide_diag: DecideViewDiag,
}

struct NativeInbox {
    frames: NativeFrameReceiver<NativeFrame>,
    deferred: VecDeque<NativeFrame>,
}

impl NativeInbox {
    fn try_recv(&mut self) -> Option<NativeFrame> {
        self.deferred.pop_front().or_else(|| self.frames.try_recv())
    }

    async fn recv(&mut self) -> Option<NativeFrame> {
        match self.deferred.pop_front() {
            Some(frame) => Some(frame),
            None => self.frames.recv().await,
        }
    }

    fn is_empty(&self) -> bool {
        self.deferred.is_empty() && self.frames.is_empty()
    }

    /// Keep the pump moving while the actor owns an event or control that
    /// awaits a native reply. Apply intervening frames in wire order after
    /// the operation. A full reserve reapplies backpressure and the caller's
    /// original RPC deadline remains in force.
    async fn await_reply<T>(&mut self, reply: impl Future<Output = T>) -> T {
        tokio::pin!(reply);
        while self.deferred.len() < self.frames.notification_capacity() {
            tokio::select! {
                biased;
                result = &mut reply => return result,
                frame = self.frames.recv() => match frame {
                    Some(frame) => self.deferred.push_back(frame),
                    None => break,
                },
            }
        }
        reply.await
    }
}

struct StashedPending {
    request: PendingRequest,
    capture: u64,
}

impl EventProcessor {
    fn new(
        native: NativeClient,
        frames: NativeFrameReceiver<NativeFrame>,
        host: PeerClient,
        sink: CommitSink,
        config: EventConfig,
    ) -> Self {
        Self {
            native,
            inbox: NativeInbox {
                frames,
                deferred: VecDeque::new(),
            },
            host,
            progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
            sink,
            task: config.task,
            credential: config.credential,
            agent_id: config.agent_id,
            generation: config.generation,
            secrets: config.secrets,
            provider_subscription: None,
            model_hold_settings_path: config.model_hold_settings_path,
            turn_model: TurnModel::default(),
            session_expected_model: None,
            status: EventStatus::default(),
            buffer: EarlyEventBuffer::new(),
            pending_send: None,
            uncertain_native_starts: HashSet::new(),
            uncertain_native_turns: HashSet::new(),
            active_native_command_id: None,
            task_steers: HashSet::new(),
            turn_completion_usage: None,
            pending_completion_usage: None,
            gap_number: 0,
            accept_frames: true,
            loss_reason: None,
            stop_drain: StopDrain::default(),
            writes_blocked: false,
            gap_reported: false,
            transport_loss: false,
            view_stale_reported: false,
            session_usage: None,
            session_usage_turn: None,
            applied_view_cursors: RecentIds::default(),
            observed_turn_starts: RecentIds::default(),
            messages: TurnMessages::default(),
            pending_requests: HashMap::new(),
            native_index: HashMap::new(),
            resolved_native_ids: HashSet::new(),
            resolved_native_order: VecDeque::new(),
            dropped_native_at: HashMap::new(),
            dropped_native_order: VecDeque::new(),
            expected_requests: HashSet::new(),
            stashed_entries: Vec::new(),
            active_decide: None,
            active_decide_admission: false,
            frame_decide_proof: false,
            frame_decide_decisive: false,
            frame_decide_diag: DecideViewDiag::default(),
        }
    }

    fn observe(&mut self) -> u64 {
        self.status.observation = self.status.observation.saturating_add(1);
        self.status.observation
    }

    async fn handle_control(&mut self, control: Control) -> bool {
        match control {
            Control::RetainUnknownTurn { turn_id, reply } => {
                self.status.retained_unknown_turn = Some(turn_id);
                let _ = reply.send(());
                true
            }
            Control::ViewReadback {
                session_id,
                reason,
                reply,
            } => {
                let result = self.bind_view_session(&session_id);
                let result = match result {
                    Ok(()) => self.flush_buffered_health().await,
                    Err(error) => Err(error),
                };
                let result = match (result, reason) {
                    (Ok(()), Some(reason)) => self.view_unavailable(&session_id, reason).await,
                    (result, _) => result,
                };
                let result = result.and_then(|()| {
                    if self.status.session_id.as_deref() != Some(session_id.as_str())
                        || self.status.view_unavailable
                    {
                        Err(Error::new(
                            ErrorCode::Unknown,
                            "Muse native observation is unresolved",
                        ))
                    } else {
                        Ok(self.status.clone())
                    }
                });
                let _ = reply.send(result);
                true
            }
            Control::Ready {
                native_scope,
                session_id,
                effective,
                expected_model,
                reply,
            } => {
                self.session_expected_model = expected_model;
                let result = self.ready(native_scope, session_id, effective).await;
                let _ = reply.send(result);
                true
            }
            Control::ExpectedModel { model, reply } => {
                self.session_expected_model = Some(model);
                let _ = reply.send(Ok(()));
                true
            }
            Control::AssociateTurn {
                native_command_id,
                turn_id,
                queued,
                reply,
            } => {
                let result = self
                    .accept_send_association(&native_command_id, turn_id, queued)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::ExpectTurnStart { send, reply } => {
                let _ = reply.send(self.expect_turn_start(send));
                true
            }
            Control::RejectTurnStart {
                native_command_id,
                reply,
            } => {
                let result = self.reject_turn_start(&native_command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::UnknownTurnStart {
                native_command_id,
                reply,
            } => {
                let result = self.unknown_turn_start(&native_command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                reply,
            } => {
                let result = self
                    .reply_request(&command_id, &request_id, &turn_id, &verb, &args)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::CheckTurn {
                turn_id,
                steer,
                reply,
            } => {
                let live = self.status.active_turn_id.as_ref() == Some(&turn_id);
                // Fence before the RPC: a native follow-up can beat its ACK.
                if live
                    && self.status.task_input_scope.is_some()
                    && let Some(id) = steer
                {
                    self.task_steers.insert(id);
                }
                let _ = reply.send(live);
                true
            }
            Control::AdoptPulled {
                entries,
                expected,
                capture,
                snapshot_had_undecodable,
                reply,
            } => {
                let result = self
                    .adopt_pulled(entries, expected, capture, snapshot_had_undecodable)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::BeginStop { reply } => {
                self.stop_drain.begin();
                let _ = reply.send(Ok(()));
                true
            }
            Control::EndStop { reply } => {
                if let StopRequest::Ready(receipt) = self.stop_drain.request(
                    reply,
                    ErrorCode::BadState,
                    "Muse stop is already waiting for native output drain",
                ) {
                    receipt.finish(self.finish_stop().await);
                }
                true
            }
            Control::RecordNativeExit { text, reply } => {
                // Endpoint-scoped only: the active turn keeps whatever
                // terminality the drained frames proved, and the snapshot
                // pairs it with this exit instead of proving nothing.
                if self.status.native_exit.is_none() {
                    self.status.native_exit = Some(text);
                }
                let _ = reply.send(());
                true
            }
            Control::ReestablishIdle { session_id, reply } => {
                let result = self.reestablish_idle(&session_id);
                let _ = reply.send(result);
                true
            }
            Control::Close { reply } => {
                self.stop_drain.fail_pending("Muse");
                let _ = reply.send(());
                false
            }
        }
    }

    async fn finish_stop(&mut self) -> Result<()> {
        let stopped = self.status.stopped;
        if !self.stream_source().needs_stop_settlement(stopped)? {
            return Ok(());
        }
        let session = self.status.session_id.clone();
        if let Some(source) = &self.task {
            source.require_settled().await?;
        } else {
            self.stream_source()
                .commit_session_end(session.as_deref())
                .await?;
        }
        if let Some(turn_id) = self.status.active_turn_id.clone() {
            self.status.last_turn = Some(TurnFacts {
                command_id: self.status.active_command_id.clone(),
                turn_id,
                status: None,
                final_text: None,
                native_error: None,
                terminal: false,
            });
        }
        self.status.stopped = true;
        self.status.ready = false;
        self.status.active_command_id = None;
        self.status.active_turn_id = None;
        self.active_native_command_id = None;
        self.turn_completion_usage = None;
        self.messages = TurnMessages::default();
        Ok(())
    }
}

async fn run(
    mut stream: watch::Receiver<StreamState>,
    mut processor: EventProcessor,
    mut controls: mpsc::Receiver<Control>,
    status_tx: watch::Sender<EventStatus>,
) {
    loop {
        let accept_frames = processor.accept_frames;
        // Frames win over controls when both are ready: a `CheckTurn`
        // arriving after the queued terminal frame must see the finished
        // turn, never a still-live one.
        tokio::select! {
            biased;
            frame = processor.inbox.recv(), if accept_frames => {
                if frame.is_none() {
                    let current = *stream.borrow_and_update();
                    processor.handle_stream_state(current).await;
                }
                if !processor.handle_frame(frame).await {
                    break;
                }
                if let Err(error) = processor.associate_queued_turn().await {
                    processor.status.source_unknown = true;
                    processor.defer_gap(*error.message);
                }
                processor.report_gap_if_queue_empty(processor.inbox.is_empty()).await;
            }
            changed = stream.changed(), if accept_frames => {
                let current = match changed {
                    Ok(()) => *stream.borrow_and_update(),
                    Err(_) => StreamState::Closed,
                };
                processor.handle_stream_state(current).await;
                processor.report_gap_if_queue_empty(processor.inbox.is_empty()).await;
            }
            control = controls.recv() => {
                match control {
                    Some(control) => {
                        if !processor.handle_control(control).await {
                            break;
                        }
                        // Associate flushes buffered frames inline and request
                        // handling defers loss the same way frames do; report
                        // here too so a deferred gap never waits on a frame
                        // that never comes.
                        processor.report_gap_if_queue_empty(processor.inbox.is_empty()).await;
                    }
                    None => break,
                }
            }
        }
        processor.status.native_drained = processor.stop_drain.is_drained();
        let _ = status_tx.send(processor.status.clone());
    }
}

fn validate_session_and_turn(status: &EventStatus, session_id: &str, turn_id: &str) -> Result<()> {
    if status.session_id.as_deref() != Some(session_id) || turn_id.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse notification did not belong to the owned native session",
        ));
    }
    Ok(())
}

/// Shared native event identity, kept under the local path for the
/// `event_id_rejects_blank_or_oversize_identity` test.
fn event_id(session_id: &str, turn_id: &str, item_id: &str, kind: &str) -> Result<String> {
    shared_event_id(session_id, turn_id, item_id, kind, "muse", "Muse")
}

/// The native approval/user-input id a described request answers to.
fn pending_native_id(request: &PendingRequest) -> Option<&str> {
    match request.kind.as_str() {
        "approval" => request.details.get("approval_id").and_then(Value::as_str),
        "user_input" => request.details.get("user_input_id").and_then(Value::as_str),
        _ => None,
    }
}

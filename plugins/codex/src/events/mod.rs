mod children;
mod task_child_usage;
pub(crate) use task_child_usage::{TaskChildFrame, TaskChildUsageTracker, is_structural_frame};
mod warnings;
use self::children::{
    ChildReadback, ChildState, ChildThreads, UnavailableChild, spawned_item_id,
    spawned_parent_thread, top_level_parent_thread,
};
use crate::native_child::{
    ChildBinding, binding_from_ack, build_registration, is_admission_rejection, register_child,
};
use eliot_core::ErrorCode;
use eliot_core::{
    ChildRegistration, ContextItem, ContextWindowTracker, Error, NATIVE_WARNING_EVENT,
    PendingRequest, ProviderRestriction, Result, SecretPolicy, SessionTokenTotals, SessionUsage,
    TurnUsage,
    api::{NativeNotice, NativeNoticeKind},
    limits::{MAX_TOOL_COMMAND_BYTES, MAX_TOOL_ERROR_TAIL_BYTES},
    turn_started_data,
};
use eliot_plugin::{
    CommitSink, MAX_EVENT_BYTES, PeerClient,
    event_actor::{EventActor, StopDrain, StopRequest},
    event_buffer::{BufferedRpcFrame as BufferedNativeFrame, EarlyEventBuffer},
    native_data::{UNCLASSIFIED_NATIVE_EVENT, UnclassifiedDeduper, unclassified},
    native_transport::NativeFrameReceiver,
    peer::agent_source::AgentPublication,
    protocol::MAX_COMMAND_ID_BYTES,
    session::{
        EVENT_DEADLINE, MessageCommit, StreamSource, attach_final_text,
        attach_native_error as shared_attach_native_error, attach_provider_restriction,
        event_id as shared_event_id, native_no_write, next_input_outcomes, rejected_control,
        request_reply_applied, request_settlement_event, unknown_control,
    },
    usage::{FirstCallUsage, call_input_tokens},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
#[cfg(not(windows))]
use std::time::Instant as StdInstant;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinError, JoinSet},
    time::Instant,
};

#[cfg(windows)]
pub(crate) type TaskClock = u64;
#[cfg(not(windows))]
pub(crate) type TaskClock = StdInstant;

#[derive(Clone)]
pub(crate) enum AgentDeadlineActivity {
    Idle,
    Pending { command_id: String },
    Turn { turn_id: String },
}

pub(crate) fn task_clock_now() -> Result<TaskClock> {
    #[cfg(windows)]
    {
        eliot_plugin::native_transport::process_birth_boundary()
    }
    #[cfg(not(windows))]
    {
        Ok(StdInstant::now())
    }
}

pub(crate) fn task_active_elapsed_ms(started_at: TaskClock, observed_at: TaskClock) -> Option<u64> {
    #[cfg(windows)]
    {
        observed_at
            .checked_sub(started_at)
            .map(|ticks| ticks / 10_000)
    }
    #[cfg(not(windows))]
    {
        u64::try_from(observed_at.checked_duration_since(started_at)?.as_millis()).ok()
    }
}

pub(crate) struct TaskFactState {
    started_at: TaskClock,
    turn_usage: Option<TurnUsageSnapshots>,
    pub(crate) usage_incomplete: bool,
    pub(crate) terminal: bool,
    tools: BTreeSet<String>,
}

pub(crate) struct TurnUsageSnapshots {
    baseline: NativeTokenUsageDelta,
    latest: NativeTokenUsageDelta,
}

impl TurnUsageSnapshots {
    fn new(total: NativeTokenUsageDelta, last: &NativeTokenUsageDelta) -> Self {
        Self {
            baseline: usage_baseline(&total, last),
            latest: total,
        }
    }

    pub(crate) fn expenditure(&self) -> Option<TurnUsage> {
        turn_expenditure(&self.baseline, &self.latest)
    }
}

pub(crate) fn observe_turn_usage(
    snapshots: &mut Option<TurnUsageSnapshots>,
    report: &NativeThreadTokenUsage,
) -> bool {
    let Some(total) = report
        .total
        .as_ref()
        .filter(|_| report.last.has_response_counters())
    else {
        return false;
    };
    match snapshots {
        Some(snapshots) if &snapshots.latest == total => return false,
        Some(snapshots) => snapshots.latest = total.clone(),
        None => *snapshots = Some(TurnUsageSnapshots::new(total.clone(), &report.last)),
    }
    true
}

/// Read model evidence through the exact child-owned native thread and its
/// own rollout header. This is shared with normal Codex child registration.
pub(crate) async fn read_child_turn_model(
    native: &NativeClient,
    codex_home: &std::path::Path,
    native_ref: &str,
    child_thread: &str,
    turn_id: &str,
    secrets: &[String],
) -> Option<String> {
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    let value = native
        .call(
            "thread/read",
            json!({"threadId": child_thread, "includeTurns": false}),
            deadline,
        )
        .await
        .ok()?;
    let thread = serde_json::from_value::<crate::native::types::ThreadReadback>(value)
        .ok()?
        .thread;
    if thread.get("id").and_then(Value::as_str) != Some(child_thread) {
        return None;
    }
    let path = thread.get("path").and_then(Value::as_str)?;
    if path.len() > 4096 || path.chars().any(char::is_control) {
        return None;
    }
    let path = std::path::PathBuf::from(path);
    let home = codex_home.to_path_buf();
    let native_ref = native_ref.to_owned();
    let turn_id = turn_id.to_owned();
    let secrets = secrets.to_vec();
    tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || {
            crate::native::turn_model::read_turn_model(
                &path,
                &home,
                &native_ref,
                &turn_id,
                &secrets,
                deadline.into(),
            )
        }),
    )
    .await
    .ok()?
    .ok()?
    .ok()
    .flatten()
}

fn late_turn_report(thread: &str, turn: &str, usage: &TurnUsage) -> Result<(String, Value)> {
    let digest = crate::discovery::fingerprint(json!({
        "domain": "eliot/codex/late-turn-usage/v1",
        "turn_id": turn,
        "usage": usage,
    }))?;
    let native_id = event_id(thread, turn, &digest, "turn.usage")?;
    Ok((native_id, json!({"turn_id": turn, "usage": usage})))
}

const MAX_ACTIVE_TASK_TOOLS: usize = 1_000;

impl TaskFactState {
    pub(crate) fn new(started_at: TaskClock) -> Self {
        Self {
            started_at,
            turn_usage: None,
            usage_incomplete: false,
            terminal: false,
            tools: BTreeSet::new(),
        }
    }
}

use crate::native::{
    NativeClient, NativeFrame, StreamState,
    requests::{self},
    types::{
        NativeCommandExecutionItem, NativeErrorNotification, NativeFileChangeItem,
        NativeItemCompletedNotification, NativePatchChangeKind,
        NativeServerRequestResolvedNotification, NativeThreadItem, NativeThreadTokenUsage,
        NativeThreadTokenUsageUpdatedNotification, NativeTokenUsageDelta,
        NativeTurnCompletedNotification, NativeTurnError, NativeTurnStartedNotification,
        NativeTurnStatus,
    },
};

const CONTROL_QUEUE: usize = 16;
const MAX_PENDING_REQUESTS: usize = 128;
const RESOLVED_REQUEST_HISTORY: usize = 128;
const MAX_CHANGED_PATHS: usize = 1_000;

#[derive(Clone, Debug, Default)]
pub(crate) struct EventStatus {
    pub native_drained: bool,
    pub ready: bool,
    pub thread_id: Option<String>,
    pub active_command_id: Option<String>,
    pub active_turn_id: Option<String>,
    pub last_turn: Option<TurnFacts>,
    pub pending_late_item_readbacks: usize,
    pub source_publication_pending: bool,
    pub failure: Option<String>,
    pub batch_unknown: bool,
    pub source_unknown: bool,
    pub unbound_warnings_dropped: u64,
    pub malformed_warnings_dropped: u64,
    pub stopped: bool,
    pub session_history_failure_at: Option<Instant>,
    pub compaction: Option<CompactionProgress>,
    pub network_permission_revoked: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct CompactionProgress {
    pub command_id: String,
    pub baseline_turn_id: Option<String>,
    pub accepted: bool,
    pub turn_id: Option<String>,
    pub item_id: Option<String>,
    pub item_started: bool,
    pub item_completed: bool,
    pub terminal_status: Option<String>,
    pub history_missing_tool_output: bool,
    native_error: Option<(String, String)>,
}

impl CompactionProgress {
    pub(crate) fn native_error_for(&self, command_id: &str) -> Option<&str> {
        let (turn_id, message) = self.native_error.as_ref()?;
        (self.accepted && self.command_id == command_id && self.turn_id.as_deref() == Some(turn_id))
            .then_some(message.as_str())
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct TurnFacts {
    pub command_id: String,
    pub turn_id: String,
    pub status: Option<String>,
    pub final_text: Option<String>,
    pub terminal: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_error: Option<Value>,
    /// The failed terminal's classification, identical on live completion
    /// and on readback.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<eliot_core::FailureOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin_evidence: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_response_withheld_evidence: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_response_withheld_fact: Option<eliot_core::api::ProviderResponseWithheldFact>,
}

pub(crate) struct EventConfig {
    pub credential: String,
    pub agent_id: String,
    pub generation: i64,
    pub secrets: Vec<String>,
    pub native_scope: String,
    pub codex_home: Option<std::path::PathBuf>,
    pub publish_account_quota: bool,
    pub deadline_activity: Option<watch::Sender<AgentDeadlineActivity>>,
    pub runtime_source: Option<(
        eliot_plugin::peer::journal::Journal,
        watch::Receiver<Option<PeerClient>>,
    )>,
}

pub(crate) struct EventHandle {
    actor: EventActor<Control, EventStatus>,
}

type IntakeFence = Option<(u64, AgentPublication)>;

enum Control {
    CodexHome {
        path: std::path::PathBuf,
        reply: oneshot::Sender<Result<()>>,
    },
    Ready {
        native_scope: String,
        thread_id: String,
        effective: Value,
        reply: oneshot::Sender<Result<()>>,
    },
    AssociateTurn {
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
        reply: oneshot::Sender<Result<IntakeFence>>,
    },
    CurrentStatus {
        reply: oneshot::Sender<EventStatus>,
    },
    SettleReadback {
        thread_id: String,
        turn: Value,
        final_text: Option<String>,
        reply: oneshot::Sender<Result<IntakeFence>>,
    },
    BeginCompaction {
        command_id: String,
        baseline_turn_id: Option<String>,
        reply: oneshot::Sender<Result<()>>,
    },
    AcceptCompaction {
        command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    ClearCompaction {
        command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    BeginStop {
        reply: oneshot::Sender<Result<()>>,
    },
    BeginRestart {
        readback: RestartReadback,
        reply: oneshot::Sender<Result<()>>,
    },
    ReplaceTransport {
        native: NativeClient,
        frames: NativeFrameReceiver<NativeFrame>,
        stream: watch::Receiver<StreamState>,
        reply: oneshot::Sender<Result<()>>,
    },
    EndStop {
        reply: oneshot::Sender<Result<()>>,
    },
    ReplyRequest {
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
        reply: oneshot::Sender<Result<Value>>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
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
    transport_id: Value,
    reply_command_id: Option<String>,
    reply_state: NativeReplyState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeItemStarted {
    #[serde(default)]
    started_at_ms: Option<i64>,
    item: Value,
    thread_id: String,
    turn_id: String,
}

struct EventProcessor {
    native: NativeClient,
    host: PeerClient,
    preview: eliot_plugin::turn_preview::PreviewSender,
    sink: CommitSink,
    credential: String,
    agent_id: String,
    generation: i64,
    secrets: Vec<String>,
    status: EventStatus,
    buffer: EarlyEventBuffer<BufferedNativeFrame>,
    pending_requests: HashMap<String, PendingNativeRequest>,
    transport_requests: HashMap<String, String>,
    resolved_transport_ids: HashSet<String>,
    resolved_transport_order: VecDeque<String>,
    gap_number: u64,
    accept_frames: bool,
    loss_reason: Option<String>,
    stop_drain: StopDrain,
    restart_readback: Option<RestartReadback>,
    writes_blocked: bool,
    gap_reported: bool,
    final_text: Option<String>,
    open_tools: BTreeMap<String, String>,
    turn_has_work_or_uncertain_effects: bool,
    /// Usage baseline and latest cumulative snapshot for the exact active
    /// turn, from `thread/tokenUsage/updated`. The baseline is the cumulative
    /// `total` minus the first observed per-response `last` (the thread total
    /// as the turn started); the latest is the newest cumulative `total`.
    /// The terminal `turn.completed` reports latest-minus-baseline, so a
    /// repeated notification cannot double count and raw `last` values are
    /// never summed.
    turn_usage: Option<TurnUsageSnapshots>,
    late_turn_usage: Option<(String, Option<TurnUsageSnapshots>)>,
    latest_retained: Option<u64>,
    pending_terminal: Option<(u64, TurnFacts, bool)>,
    first_call_usage: FirstCallUsage,
    thread_model: Option<String>,
    usage_window: ContextWindowTracker,
    /// Latest merged session-scoped snapshot from
    /// `thread/tokenUsage/updated`: the cumulative per-thread `total` and
    /// `modelContextWindow` capacity. Never turn expenditure; reported to the
    /// live projection on every newer update.
    session_usage: Option<SessionUsage>,
    /// Exact active turn that supplied the latest sample, if any.
    session_usage_turn: Option<String>,
    /// Unique native id sequence for transient retry/error notices.
    notice_seq: u64,
    unclassified_deduper: UnclassifiedDeduper,
    warnings: warnings::Warnings,
    publish_account_quota: bool,
    last_quota: Option<eliot_core::api::harness::QuotaObservation>,
    native_scope: String,
    codex_home: Option<std::path::PathBuf>,
    child_bindings: HashMap<String, ChildBinding>,
    child_states: HashMap<String, ChildState>,
    child_buffers: HashMap<String, VecDeque<BufferedNativeFrame>>,
    child_buffer_bytes: usize,
    unavailable_children: HashMap<String, UnavailableChild>,
    child_early_lost: HashSet<String>,
    child_pending: HashMap<String, ChildRegistration>,
    child_readbacks: JoinSet<ChildReadback>,
    child_terminal_readbacks: HashSet<String>,
    children: ChildThreads,
    /// The native transport itself was lost (queue overflow, unplanned close,
    /// malformed frame, unplanned reader end): facts may be missing, so the source
    /// is marked `stale` once drained, alongside any recorded gap.
    /// Semantic/normalization gaps never set this.
    transport_loss: bool,
    /// The one accompanying `stale` update was attempted (never replayed).
    source_health_attempted: bool,
    deadline_activity: Option<watch::Sender<AgentDeadlineActivity>>,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
}

struct RestartReadback {
    replacement: NativeClient,
    retiring: watch::Receiver<bool>,
}

pub(crate) fn spawn(
    frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    host: PeerClient,
    config: EventConfig,
) -> EventHandle {
    let processor = EventProcessor::new(native, host, config);
    let actor = EventActor::spawn(
        CONTROL_QUEUE,
        EventStatus::default(),
        move |control_rx, status_tx| async move {
            run(frames, stream, processor, control_rx, status_tx).await;
        },
    );
    EventHandle { actor }
}

impl EventHandle {
    pub(crate) async fn set_codex_home(&self, path: std::path::PathBuf) -> Result<()> {
        self.actor
            .call(|reply| Control::CodexHome { path, reply })
            .await?
    }

    pub(crate) async fn current_status(&self, deadline: Instant) -> Result<EventStatus> {
        self.actor
            .call_by(deadline, |reply| Control::CurrentStatus { reply })
            .await
    }

    pub(crate) async fn settle_readback(
        &self,
        thread_id: String,
        turn: Value,
        final_text: Option<String>,
        deadline: Instant,
    ) -> Result<()> {
        let fence = self
            .actor
            .call_by(deadline, |reply| Control::SettleReadback {
                thread_id,
                turn,
                final_text,
                reply,
            })
            .await??;
        match fence {
            Some((frame, publication)) => publication.await_prefix(frame, deadline).await,
            None => Ok(()),
        }
    }
    pub async fn ready(
        &self,
        native_scope: String,
        thread_id: String,
        effective: Value,
    ) -> Result<()> {
        self.send(|reply| Control::Ready {
            native_scope,
            thread_id,
            effective,
            reply,
        })
        .await
    }

    pub async fn associate_turn(
        &self,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<()> {
        let deadline = Instant::now() + eliot_plugin::event_actor::CONTROL_DEADLINE;
        let fence = self
            .actor
            .call_by(deadline, |reply| Control::AssociateTurn {
                command_id,
                turn_id,
                context,
                model,
                effort,
                reply,
            })
            .await??;
        match fence {
            Some((frame, publication)) => publication.await_prefix(frame, deadline).await,
            None => Ok(()),
        }
    }

    pub async fn begin_compaction(
        &self,
        command_id: String,
        baseline_turn_id: Option<String>,
    ) -> Result<()> {
        self.send(|reply| Control::BeginCompaction {
            command_id,
            baseline_turn_id,
            reply,
        })
        .await
    }

    pub async fn accept_compaction(&self, command_id: String) -> Result<()> {
        self.send(|reply| Control::AcceptCompaction { command_id, reply })
            .await
    }

    pub async fn clear_compaction(&self, command_id: String) -> Result<()> {
        self.send(|reply| Control::ClearCompaction { command_id, reply })
            .await
    }

    pub async fn wait_compaction(&self, command_id: &str) -> Result<CompactionProgress> {
        let mut status = self.actor.watch().clone();
        loop {
            let snapshot = status.borrow().clone();
            if let Some(progress) = snapshot.compaction
                && progress.command_id == command_id
                && progress.terminal_status.is_some()
            {
                return Ok(progress);
            }
            if snapshot.source_unknown || snapshot.failure.is_some() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex event source became uncertain during compaction",
                ));
            }
            if snapshot.stopped || snapshot.native_drained {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex compaction ended before its boundary was observed",
                ));
            }
            status.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Codex event status stream closed during compaction",
                )
            })?;
        }
    }

    pub async fn begin_stop(&self) -> Result<()> {
        self.send(|reply| Control::BeginStop { reply }).await
    }

    pub(crate) async fn begin_restart(
        &self,
        replacement: NativeClient,
    ) -> Result<watch::Sender<bool>> {
        let (retire, retiring) = watch::channel(false);
        self.send(|reply| Control::BeginRestart {
            readback: RestartReadback {
                replacement,
                retiring,
            },
            reply,
        })
        .await?;
        Ok(retire)
    }

    pub(crate) async fn replace_transport(
        &self,
        native: NativeClient,
        frames: NativeFrameReceiver<NativeFrame>,
        stream: watch::Receiver<StreamState>,
    ) -> Result<()> {
        self.send(|reply| Control::ReplaceTransport {
            native,
            frames,
            stream,
            reply,
        })
        .await
    }

    pub async fn end_stop(&self) -> Result<()> {
        self.send(|reply| Control::EndStop { reply }).await
    }

    pub async fn reply_request(
        &self,
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
    ) -> Result<Value> {
        self.actor
            .call_with_dispatch(|reply| Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                reply,
            })
            .await?
    }

    pub async fn close(&self) {
        let _ = self.actor.call(|reply| Control::Close { reply }).await;
    }

    pub async fn drain_native(&self) -> Result<()> {
        eliot_plugin::native_lifecycle::wait_for_native_tail(self.actor.watch(), |s| {
            s.native_drained
        })
        .await
    }

    pub fn status(&self) -> EventStatus {
        self.actor.watch().borrow().clone()
    }

    async fn send(&self, build: impl FnOnce(oneshot::Sender<Result<()>>) -> Control) -> Result<()> {
        self.actor.call(build).await?
    }
}

impl EventProcessor {
    fn new(native: NativeClient, mut host: PeerClient, config: EventConfig) -> Self {
        let mut sink = CommitSink::new(host.clone(), config.credential.clone());
        if let Some((journal, attachment)) = config.runtime_source {
            sink.bind_agent_journal(
                journal,
                attachment.clone(),
                SecretPolicy::new(config.secrets.iter()),
            );
            host = host.following(attachment);
        }
        let preview = eliot_plugin::turn_preview::PreviewSender::new(
            host.clone(),
            config.credential.clone(),
            config.agent_id.clone(),
            config.generation,
        );
        Self {
            native,
            host,
            preview,
            sink,
            credential: config.credential,
            agent_id: config.agent_id,
            generation: config.generation,
            secrets: config.secrets,
            status: EventStatus::default(),
            buffer: EarlyEventBuffer::new(),
            pending_requests: HashMap::new(),
            transport_requests: HashMap::new(),
            resolved_transport_ids: HashSet::new(),
            resolved_transport_order: VecDeque::new(),
            gap_number: 0,
            accept_frames: true,
            loss_reason: None,
            stop_drain: StopDrain::default(),
            restart_readback: None,
            writes_blocked: false,
            gap_reported: false,
            final_text: None,
            turn_has_work_or_uncertain_effects: false,
            open_tools: BTreeMap::new(),
            turn_usage: None,
            late_turn_usage: None,
            latest_retained: None,
            pending_terminal: None,
            first_call_usage: FirstCallUsage::default(),
            thread_model: None,
            usage_window: ContextWindowTracker::default(),
            session_usage: None,
            session_usage_turn: None,
            notice_seq: 0,
            unclassified_deduper: UnclassifiedDeduper::default(),
            warnings: warnings::Warnings::default(),
            publish_account_quota: config.publish_account_quota,
            last_quota: None,
            native_scope: config.native_scope.clone(),
            codex_home: config.codex_home,
            child_bindings: HashMap::new(),
            child_states: HashMap::new(),
            child_buffers: HashMap::new(),
            child_buffer_bytes: 0,
            unavailable_children: HashMap::new(),
            child_early_lost: HashSet::new(),
            child_pending: HashMap::new(),
            child_readbacks: JoinSet::new(),
            child_terminal_readbacks: HashSet::new(),
            children: ChildThreads::default(),
            transport_loss: false,
            source_health_attempted: false,
            deadline_activity: config.deadline_activity,
            progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
        }
    }

    async fn handle_control(&mut self, control: Control) -> bool {
        match control {
            Control::CodexHome { path, reply } => {
                self.codex_home = Some(path);
                let _ = reply.send(Ok(()));
                true
            }
            Control::Ready {
                native_scope,
                thread_id,
                effective,
                reply,
            } => {
                let result = self.ready(native_scope, thread_id, effective).await;
                let _ = reply.send(result);
                true
            }
            Control::AssociateTurn {
                command_id,
                turn_id,
                context,
                model,
                effort,
                reply,
            } => {
                let result = self
                    .associate_turn(command_id, turn_id, context, model, effort)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::CurrentStatus { reply } => {
                let _ = reply.send(self.status.clone());
                true
            }
            Control::SettleReadback {
                thread_id,
                turn,
                final_text,
                reply,
            } => {
                let result = self.settle_readback(&thread_id, turn, final_text).await;
                let _ = reply.send(result);
                true
            }
            Control::BeginCompaction {
                command_id,
                baseline_turn_id,
                reply,
            } => {
                let result = self.begin_compaction(command_id, baseline_turn_id);
                let _ = reply.send(result);
                true
            }
            Control::AcceptCompaction { command_id, reply } => {
                let result = self.accept_compaction(&command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::ClearCompaction { command_id, reply } => {
                let result = self.clear_compaction(&command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::BeginStop { reply } => {
                self.stop_drain.begin();
                let _ = reply.send(Ok(()));
                true
            }
            Control::BeginRestart { .. } | Control::ReplaceTransport { .. } => {
                unreachable!("handled by the transport loop")
            }
            Control::EndStop { reply } => {
                if let StopRequest::Ready(receipt) = self.stop_drain.request(
                    reply,
                    ErrorCode::BadState,
                    "Codex stop is already waiting for native output drain",
                ) {
                    receipt.finish(self.finish_stop().await);
                }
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
            Control::Close { reply } => {
                self.stop_drain.fail_pending("Codex");
                let _ = reply.send(());
                false
            }
        }
    }

    fn require_idle_restart(&self) -> Result<()> {
        if let Some(reason) = self.status.failure.as_ref().or(self.loss_reason.as_ref()) {
            return Err(Error::new(ErrorCode::NativeNotDispatched, reason.clone()));
        }
        if !self.status.ready
            || self.status.source_publication_pending
            || self.status.active_turn_id.is_some()
            || self.status.active_command_id.is_some()
            || self.status.compaction.is_some()
            || self.status.source_unknown
            || !self.pending_requests.is_empty()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex event source has no confirmed idle restart boundary",
            ));
        }
        Ok(())
    }

    async fn qualify_restart_items(
        &mut self,
        frames: &NativeFrameReceiver<NativeFrame>,
    ) -> Result<bool> {
        self.require_idle_restart()?;
        if !frames.is_empty() || self.status.pending_late_item_readbacks != 0 {
            return Ok(false);
        }
        self.qualify_buffered_items().await;
        self.require_idle_restart()?;
        // A frame can arrive during normalization. Keep processing the live
        // queue and readback completions before authorizing the close.
        Ok(frames.is_empty() && self.status.pending_late_item_readbacks == 0)
    }

    fn restart_readback(&self) -> Option<&NativeClient> {
        self.restart_readback
            .as_ref()
            .filter(|readback| *readback.retiring.borrow())
            .map(|readback| &readback.replacement)
    }

    async fn qualify_buffered_items(&mut self) {
        // No turn/start is awaiting association at this boundary. Check the
        // buffered items for exact terminal proof.
        while let Some(BufferedNativeFrame::Notification { method, params }) =
            self.buffer.take_first(|frame| {
                matches!(frame, BufferedNativeFrame::Notification { method, params }
                    if matches!(method.as_str(), "item/started" | "item/completed")
                        && params["threadId"].as_str() == self.status.thread_id.as_deref())
            })
        {
            self.normalize_owned_notification(&method, params).await;
        }
    }

    async fn handle_stream_state(&mut self, current: StreamState) {
        if self.restart_readback().is_some() {
            self.stop_drain.begin();
        }
        if current == StreamState::Open {
            return;
        }
        match current {
            StreamState::Closed => {
                if !self.stop_drain.is_planned() {
                    self.defer_gap("Codex app-server event stream closed");
                    self.transport_loss = true;
                }
            }
            StreamState::Overflow => {
                self.defer_gap("Codex app-server event queue overflowed");
                self.transport_loss = true;
            }
            StreamState::Malformed(fault) => {
                self.defer_gap(format!(
                    "Codex app-server stream contained an invalid frame ({})",
                    fault.describe()
                ));
                self.transport_loss = true;
            }
            StreamState::Open => {}
        }
    }

    async fn handle_frame(&mut self, frame: Option<NativeFrame>) {
        match frame {
            Some(NativeFrame::BestEffortNotification {
                method,
                params,
                gap,
            }) => {
                if method.starts_with("item/")
                    && method != "item/completed"
                    && let (Some(thread), Some(turn)) =
                        (params["threadId"].as_str(), params["turnId"].as_str())
                    && self.status.ready
                    && self.status.thread_id.as_deref() == Some(thread)
                    && self.status.active_turn_id.as_deref() == Some(turn)
                {
                    self.progress
                        .pulse(Some(self.host.clone()), turn, &self.credential, None);
                }
                if method == "item/agentMessage/delta"
                    && let (Some(thread), Some(turn), Some(message), Some(text)) = (
                        params["threadId"].as_str(),
                        params["turnId"].as_str(),
                        params["itemId"].as_str(),
                        params["delta"].as_str(),
                    )
                    && self.status.ready
                    && self.status.thread_id.as_deref() == Some(thread)
                {
                    if gap || self.status.active_turn_id.as_deref() != Some(turn) {
                        self.preview.gap(turn, message);
                    }
                    if self.status.active_turn_id.as_deref() == Some(turn) {
                        self.preview.offer(turn, message, text);
                    }
                }
            }
            Some(NativeFrame::Request { id, method, params }) => {
                if self.take_child_frame(&params, true) {
                    self.reject_child_request(id, &method, &params).await;
                } else if !self.status.ready || self.status.active_turn_id.is_none() {
                    self.buffer.push(
                        BufferedNativeFrame::Request { id, method, params },
                        &mut self.loss_reason,
                    );
                } else if let Err(error) = self.process_request(id, method, params).await {
                    self.stream_source()
                        .note_event_failure(&error, "Codex native request could not be normalized")
                        .await;
                }
            }
            Some(NativeFrame::Notification { method, params }) => {
                if self.take_child_frame(&params, known_notification(&method)) {
                    self.handle_child_notification(&method, params).await;
                    return;
                }
                if self.handle_late_sub_agent_activity(&method, &params) {
                    return;
                }
                self.handle_owned_notification(method, params).await;
            }
            None => {
                self.accept_frames = false;
                if self.restart_readback().is_some() {
                    // Finish anything buffered between preparation and the host
                    // committing to retirement. The old stdin is now closed.
                    self.qualify_buffered_items().await;
                }
                // The pump has failed pending RPCs before closing the queue.
                // Settle readbacks before allowing replacement.
                while let Some(readback) = self.child_readbacks.join_next().await {
                    self.apply_child_readback(readback).await;
                }
                self.stop_drain.mark_drained();
                if !self.stop_drain.is_planned() {
                    // Unplanned reader end: the transport is over.
                    self.transport_loss = true;
                }
                if !self.buffer.is_empty() {
                    self.buffer.clear();
                    self.defer_gap("Codex native events remained unassociated at stream end");
                }
                if !self.pending_requests.is_empty() {
                    self.defer_gap("Codex native requests remained unresolved at stream end");
                }
                if !self.stop_drain.is_planned() && self.loss_reason.is_none() {
                    self.defer_gap("Codex native event reader closed");
                }
                self.settle_child_tracking();
                self.report_gap_if_queue_empty(true).await;
                if let Some(receipt) = self.stop_drain.take_ready() {
                    receipt.finish(self.finish_stop().await);
                }
            }
        }
    }

    async fn handle_owned_notification(&mut self, method: String, params: Value) {
        // Only a non-retrying error for the owned thread itself
        // can corroborate a SEND without an exact native turn ID.
        // Turn-scoped notices may belong to an earlier request.
        if method == "error"
            && self.status.ready
            && self.status.thread_id.as_deref().is_some_and(|thread| {
                params["threadId"].as_str() == Some(thread)
                    && params["turnId"].is_null()
                    && params["willRetry"] == false
                    && params["error"]["message"]
                        .as_str()
                        .is_some_and(crate::native::types::history_missing_tool_output)
            })
        {
            self.status.session_history_failure_at = Some(Instant::now());
        }
        if self.should_buffer(&method, &params) {
            self.buffer.push(
                BufferedNativeFrame::Notification { method, params },
                &mut self.loss_reason,
            );
        } else {
            self.normalize_owned_notification(&method, params).await;
        }
    }

    async fn normalize_owned_notification(&mut self, method: &str, params: Value) {
        if let Err(error) = self.process_notification(method, params).await {
            // Method and error code only: no native payload text.
            let reason = format!(
                "Codex {method} notification could not be normalized ({})",
                error.code
            );
            self.stream_source()
                .note_event_failure(&error, &reason)
                .await;
        }
    }

    async fn apply_child_readback(
        &mut self,
        readback: std::result::Result<ChildReadback, JoinError>,
    ) {
        match readback {
            Ok(readback) => self.handle_child_readback(readback).await,
            Err(_) => self.defer_gap("Codex child readback worker ended without a receipt"),
        }
    }

    fn defer_gap(&mut self, reason: impl Into<String>) {
        if self.loss_reason.is_none() {
            self.loss_reason = Some(reason.into());
        }
    }

    async fn report_gap_if_queue_empty(&mut self, queue_empty: bool) {
        if queue_empty
            && self.transport_loss
            && !self.source_health_attempted
            && !self.writes_blocked
            && let (Some(turn), Some(command)) = (
                self.status.active_turn_id.clone(),
                self.status.active_command_id.clone(),
            )
        {
            // Drain known completions first. The lost reader can no longer
            // prove the outcome of anything still open.
            let _ = self.close_open_tools(&turn, &command).await;
        }
        if queue_empty
            && !self.gap_reported
            && !self.writes_blocked
            && let Some(reason) = self.loss_reason.clone()
        {
            let _ = self.record_gap(&reason).await;
        }
        if queue_empty && self.transport_loss {
            self.report_native_transport_loss().await;
        }
    }

    /// One explicit `stale` health update for a lost native transport, through the
    /// existing `source.health` mechanism. Attempted once and never replayed.
    async fn report_native_transport_loss(&mut self) {
        if self.source_health_attempted {
            return;
        }
        self.source_health_attempted = true;
        let request = json!({
            "credential": self.credential.clone(),
            "agent_id": self.agent_id.clone(),
            "generation": self.generation,
            "source": "stream",
            "health": "stale",
        });
        let _ = self
            .host
            .call("source.health", request, Instant::now() + EVENT_DEADLINE)
            .await;
    }

    fn should_buffer(&self, method: &str, params: &Value) -> bool {
        if self.is_repeated_terminal(method, params) {
            return false;
        }
        // During retirement there is no new association to wait for. Outside
        // retirement, only the last settled turn can bypass idle buffering.
        if matches!(method, "item/started" | "item/completed")
            && self.status.ready
            && params.get("threadId").and_then(Value::as_str) == self.status.thread_id.as_deref()
            && (self.restart_readback().is_some()
                || params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .is_some_and(|turn| self.is_last_terminal_turn(turn)))
        {
            return false;
        }
        if method == "serverRequest/resolved"
            && params
                .get("requestId")
                .and_then(|id| transport_key(id).ok())
                .is_some_and(|key| self.resolved_transport_ids.contains(&key))
        {
            return false;
        }
        // Session-scoped usage is never held for a turn: once ready it is
        // folded and committed immediately, even while idle.
        if method == "thread/tokenUsage/updated" {
            return !self.status.ready;
        }
        if method == "account/rateLimits/updated" {
            return self.publish_account_quota && !self.status.ready;
        }
        if method == "warning" {
            return !self.status.ready && params.get("threadId").is_some_and(Value::is_string);
        }
        if method == "mcpServer/startupStatus/updated" {
            return !self.status.ready
                && params.get("status").and_then(Value::as_str) == Some("failed")
                && params.get("threadId").is_some_and(Value::is_string);
        }
        if self.compaction_notification_matches(method, params) {
            return false;
        }
        (matches!(
            method,
            "turn/started"
                | "turn/completed"
                | "item/started"
                | "item/completed"
                | "serverRequest/resolved"
                | "error"
        ) || (known_notification(method) && turn_activity_notification(method)))
            && (!self.status.ready || self.status.active_turn_id.is_none())
    }

    async fn ready(
        &mut self,
        native_scope: String,
        thread_id: String,
        effective: Value,
    ) -> Result<()> {
        if self.status.ready || thread_id.trim().is_empty() || !effective.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex readiness requires one exact thread and effective settings",
            ));
        }
        if self
            .status
            .thread_id
            .as_deref()
            .is_some_and(|observed| observed != thread_id)
        {
            self.record_gap("Codex thread/start response disagreed with thread/started")
                .await?;
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex thread identity did not match its start notification",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event source acknowledgement is unresolved",
            ));
        }
        self.native_scope = native_scope.clone();
        self.status.thread_id = Some(thread_id.clone());
        self.thread_model = effective["model"].as_str().map(str::to_owned);
        let native_id = format!("codex:{thread_id}:session.ready");
        self.commit_event(
            "session.ready",
            native_id,
            json!({
                "native_scope": native_scope,
                "native_ref": thread_id,
                "effective": effective,
            }),
        )
        .await?;
        self.status.ready = true;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event source is incomplete before readiness",
            ));
        }
        self.flush_buffer().await?;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event stream has an unresolved gap",
            ));
        }
        Ok(())
    }

    async fn associate_turn(
        &mut self,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<IntakeFence> {
        if !self.status.ready
            || self.status.thread_id.is_none()
            || command_id.trim().is_empty()
            || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex turn association requires a ready exact thread and turn",
            ));
        }
        if self.status.active_turn_id.is_some() || self.status.source_publication_pending {
            return Err(Error::new(
                ErrorCode::Busy,
                "Codex already has an associated active turn",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event source acknowledgement is unresolved",
            ));
        }
        if !self.open_tools.is_empty() {
            let previous = self.status.last_turn.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex open tools have no previous turn binding",
                )
            })?;
            let (turn, command) = (previous.turn_id.clone(), previous.command_id.clone());
            self.close_open_tools(&turn, &command).await?;
        }
        self.status.active_command_id = Some(command_id.clone());
        self.status.active_turn_id = Some(turn_id.clone());
        self.final_text = None;
        self.turn_has_work_or_uncertain_effects = false;
        self.turn_usage = None;
        self.first_call_usage.associate_turn(&turn_id);
        self.usage_window
            .associate_turn(&turn_id, model.as_deref().or(self.thread_model.as_deref()));
        let thread_id = self.status.thread_id.as_deref().unwrap_or_default();
        let native_id = event_id(thread_id, &turn_id, &turn_id, "turn.started")?;
        // Report the model/effort the native turn request actually carried,
        // so the Store readback shows the carried values instead of the
        // overlay's absent overrides. Omitted when unknown: nothing is
        // invented.
        let data = turn_started_data(
            &command_id,
            &turn_id,
            model.as_deref(),
            effort.as_deref(),
            &next_input_outcomes(&context, &command_id),
        );
        self.retain_event("turn.started", native_id, data).await?;
        self.flush_buffer().await?;
        Ok(self.publication_fence())
    }

    fn begin_compaction(
        &mut self,
        command_id: String,
        baseline_turn_id: Option<String>,
    ) -> Result<()> {
        if !self.status.ready
            || self.status.thread_id.is_none()
            || self.status.source_publication_pending
            || self.status.active_turn_id.is_some()
            || command_id.trim().is_empty()
            || self.writes_blocked
            || self.status.source_unknown
            || self.status.pending_late_item_readbacks != 0
            || self
                .status
                .compaction
                .as_ref()
                .is_some_and(|progress| progress.terminal_status.is_none())
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact requires a ready idle thread and resolved event source",
            ));
        }
        self.status.compaction = Some(CompactionProgress {
            command_id,
            baseline_turn_id,
            ..CompactionProgress::default()
        });
        Ok(())
    }

    fn complete_deadline_turn(&mut self, completed_turn: &str) {
        if let Some(activity) = &self.deadline_activity {
            activity.send_if_modified(|activity| {
                if matches!(activity, AgentDeadlineActivity::Turn { turn_id, .. } if turn_id == completed_turn) {
                    *activity = AgentDeadlineActivity::Idle;
                    return true;
                }
                false
            });
        }
    }

    async fn accept_compaction(&mut self, command_id: &str) -> Result<()> {
        let progress = self
            .status
            .compaction
            .as_mut()
            .filter(|progress| progress.command_id == command_id)
            .ok_or_else(|| {
                Error::new(ErrorCode::BadState, "Codex compact reservation is missing")
            })?;
        if progress.accepted {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact was already accepted",
            ));
        }
        progress.accepted = true;
        self.flush_buffer().await
    }

    async fn clear_compaction(&mut self, command_id: &str) -> Result<()> {
        let Some(progress) = self.status.compaction.as_ref() else {
            return Ok(());
        };
        if progress.command_id != command_id {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex compact reservation changed",
            ));
        }
        if progress.turn_id.is_some() || progress.terminal_status.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex compact already has native lifecycle evidence",
            ));
        }
        self.status.compaction = None;
        self.flush_buffer().await
    }

    fn compaction_notification_matches(&self, method: &str, params: &Value) -> bool {
        if method == "thread/tokenUsage/updated" {
            return false;
        }
        let Some(progress) = self
            .status
            .compaction
            .as_ref()
            .filter(|progress| progress.accepted)
        else {
            return false;
        };
        if params.get("threadId").and_then(Value::as_str) != self.status.thread_id.as_deref() {
            return false;
        }
        if method == "turn/started" {
            let Some(turn_id) = params.pointer("/turn/id").and_then(Value::as_str) else {
                return false;
            };
            return progress.baseline_turn_id.as_deref() != Some(turn_id)
                && progress
                    .turn_id
                    .as_deref()
                    .is_none_or(|known| known == turn_id);
        }
        let turn_id = params
            .get("turnId")
            .and_then(Value::as_str)
            .or_else(|| params.pointer("/turn/id").and_then(Value::as_str));
        progress
            .turn_id
            .as_deref()
            .is_some_and(|known| Some(known) == turn_id)
    }

    async fn process_compaction_notification(
        &mut self,
        method: &str,
        params: &Value,
    ) -> Result<bool> {
        if !self.compaction_notification_matches(method, params) {
            return Ok(false);
        }
        match method {
            "turn/started" => {
                let notification: NativeTurnStartedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact turn/started did not match the installed schema",
                        )
                    })?;
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = params.pointer("/turn/status").and_then(Value::as_str)
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                if !matches!(
                    notification.turn.status,
                    NativeTurnStatus::InProgress | NativeTurnStatus::Other
                ) {
                    let progress = self.status.compaction.as_mut().unwrap();
                    progress.turn_id = Some(notification.turn.id);
                    progress.terminal_status = Some("unknown".to_owned());
                    return Ok(true);
                }
                self.status.compaction.as_mut().unwrap().turn_id = Some(notification.turn.id);
            }
            "item/started" => {
                let notification: NativeItemStarted = serde_json::from_value(params.clone())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact item/started did not match the installed schema",
                        )
                    })?;
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &notification.item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(true);
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&notification.item) {
                    self.record_unclassified_native(site, native_tag).await?;
                }
                if notification.item.get("type").and_then(Value::as_str)
                    == Some("contextCompaction")
                {
                    let item_id = notification
                        .item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.trim().is_empty())
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::NativeProtocol,
                                "Codex contextCompaction start omitted its item id",
                            )
                        })?;
                    let progress = self.status.compaction.as_mut().unwrap();
                    if progress.item_started || progress.item_completed {
                        progress.terminal_status = Some("unknown".to_owned());
                    } else {
                        progress.item_id = Some(item_id.to_owned());
                        progress.item_started = true;
                    }
                }
            }
            "item/completed" => {
                let notification: NativeItemCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact item/completed did not match the installed schema",
                        )
                    })?;
                if let Some(raw_item) = params.get("item") {
                    if self
                        .observe_sub_agent_activity(
                            method,
                            &notification.thread_id,
                            raw_item,
                            Some(&notification.turn_id),
                        )
                        .await?
                    {
                        return Ok(true);
                    }
                    if let Some((site, native_tag, _)) = unclassified_native_item(raw_item) {
                        self.record_unclassified_native(site, native_tag).await?;
                    }
                }
                if let NativeThreadItem::ContextCompaction(item) = &notification.item {
                    let confirmed = {
                        let progress = self.status.compaction.as_mut().unwrap();
                        if !progress.item_started
                            || progress.item_id.as_deref() != Some(item.id.as_str())
                        {
                            progress.terminal_status = Some("unknown".to_owned());
                            false
                        } else {
                            progress.item_completed = true;
                            true
                        }
                    };
                    if confirmed {
                        self.commit_context_compacted(
                            &notification.thread_id,
                            &notification.turn_id,
                            &item.id,
                        )
                        .await?;
                    }
                }
            }
            "turn/completed" => {
                let notification: NativeTurnCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex compact turn/completed did not match the installed schema",
                        )
                    })?;
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = params.pointer("/turn/status").and_then(Value::as_str)
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                let status = match &notification.turn.status {
                    NativeTurnStatus::Completed => "completed",
                    NativeTurnStatus::Failed => "failed",
                    NativeTurnStatus::Interrupted => "interrupted",
                    NativeTurnStatus::InProgress => "unknown",
                    NativeTurnStatus::Other => "unknown",
                };
                if let Some(error) = notification.turn.error.as_ref() {
                    self.note_compaction_error(
                        &notification.thread_id,
                        &notification.turn.id,
                        &error.message,
                        status == "failed",
                    );
                }
                let progress = self.status.compaction.as_mut().unwrap();
                progress.terminal_status =
                    Some(
                        if status == "completed"
                            && (!progress.item_started || !progress.item_completed)
                        {
                            "lifecycle_missing"
                        } else {
                            status
                        }
                        .to_owned(),
                    );
            }
            "error" => {
                if let Ok(notification) =
                    serde_json::from_value::<NativeErrorNotification>(params.clone())
                    && notification.will_retry == Some(false)
                    && let (Some(thread), Some(turn), Some(error)) = (
                        notification.thread_id,
                        notification.turn_id,
                        notification.error,
                    )
                {
                    self.note_compaction_error(&thread, &turn, &error.message, true);
                }
            }
            _ => {}
        }
        Ok(true)
    }

    fn note_compaction_error(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        message: &str,
        detect_broken_history: bool,
    ) {
        let Some(progress) = self.status.compaction.as_mut().filter(|progress| {
            progress.accepted
                && self.status.thread_id.as_deref() == Some(thread_id)
                && !turn_id.trim().is_empty()
                && progress.turn_id.as_deref() == Some(turn_id)
        }) else {
            return;
        };
        let history_missing_tool_output =
            detect_broken_history && crate::native::types::history_missing_tool_output(message);
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let message = secrets.redact_bounded(message.trim(), 768);
        if !message.is_empty() {
            progress.native_error = Some((turn_id.to_owned(), message));
            progress.history_missing_tool_output |= history_missing_tool_output;
        }
    }

    async fn flush_buffer(&mut self) -> Result<()> {
        while let Some(frame) = self.buffer.front() {
            let should_buffer = match frame {
                BufferedNativeFrame::Notification { method, params } => {
                    self.should_buffer(method, params)
                }
                BufferedNativeFrame::Request { .. } => {
                    !self.status.ready || self.status.active_turn_id.is_none()
                }
            };
            if should_buffer {
                break;
            }
            let frame = self.buffer.pop_front().expect("buffer head was checked");
            let child = match &frame {
                BufferedNativeFrame::Notification { method, params } => {
                    self.take_child_frame(params, known_notification(method))
                }
                BufferedNativeFrame::Request { params, .. } => self.take_child_frame(params, true),
            };
            if child {
                match frame {
                    BufferedNativeFrame::Request { id, method, params } => {
                        self.reject_child_request(id, &method, &params).await;
                    }
                    BufferedNativeFrame::Notification { method, params } => {
                        self.handle_child_notification(&method, params).await;
                    }
                }
                continue;
            }
            let result = match frame {
                BufferedNativeFrame::Notification { method, params } => {
                    if self.handle_late_sub_agent_activity(&method, &params) {
                        continue;
                    }
                    self.process_notification(&method, params).await
                }
                BufferedNativeFrame::Request { id, method, params } => {
                    self.process_request(id, method, params).await
                }
            };
            if let Err(error) = result {
                return Err(self
                    .stream_source()
                    .buffered_failure(error, "Buffered Codex native frame could not be normalized")
                    .await);
            }
            if self.writes_blocked {
                break;
            }
        }
        Ok(())
    }

    async fn process_request(&mut self, id: Value, method: String, params: Value) -> Result<()> {
        self.turn_has_work_or_uncertain_effects = true;
        let thread_id =
            self.status.thread_id.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unknown, "Codex request has no owned thread")
            })?;
        let turn_id = self.status.active_turn_id.as_deref().ok_or_else(|| {
            Error::new(ErrorCode::Unknown, "Codex request has no associated turn")
        })?;
        let mut request =
            match requests::describe_request(&method, &params, &id, thread_id, turn_id) {
                Ok(request) => request,
                Err(error) => {
                    let rejected = self
                        .native
                        .reject_unsupported_request(
                            id,
                            &method,
                            &params,
                            Instant::now() + EVENT_DEADLINE,
                        )
                        .await;
                    if error.code != ErrorCode::Unsupported || rejected.is_err() {
                        self.defer_gap(if error.code == ErrorCode::Unsupported {
                            "Codex unsupported native request could not be rejected"
                        } else {
                            "Codex native request did not match its exact thread/turn schema"
                        });
                    }
                    return Ok(());
                }
            };
        let transport_id = request
            .details
            .get("transport_id")
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex request omitted transport id",
                )
            })?;
        let transport_key = transport_key(&transport_id)?;
        let request_details = request.details.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Codex request details are not an object",
            )
        })?;
        request_details.remove("transport_id");
        request_details.remove("native_method");
        let request_id = request.id.clone();
        if let Some(existing) = self.pending_requests.get(&request_id) {
            let policy = SecretPolicy::new(self.secrets.iter().cloned());
            if existing.transport_id == transport_id
                && existing.request.turn_id == request.turn_id
                && existing.request.kind == request.kind
                && policy.same_redacted_values(&existing.request.details, &request.details)
            {
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex reused a pending request id with different native facts",
            ));
        }
        if self.pending_requests.len() >= MAX_PENDING_REQUESTS {
            let _ = self
                .native
                .reject_unsupported_request(id, &method, &params, Instant::now() + EVENT_DEADLINE)
                .await;
            self.defer_gap("Codex pending native request bound was exceeded");
            return Ok(());
        }
        if self.transport_requests.contains_key(&transport_key) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex reused a native transport id for another pending request",
            ));
        }

        let command_id = self.status.active_command_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex request has no Eliot send command",
            )
        })?;
        let Ok((public_kind, public_details)) = requests::public_request_view(&request) else {
            self.defer_gap("Codex public request view could not be normalized");
            return Ok(());
        };
        let mut data = json!({
            "command_id": command_id,
            "request_id": request.id,
            "turn_id": request.turn_id,
            "kind": public_kind,
            "details": public_details,
        });
        if request.kind == "command_execution_approval"
            && let Some(command) = request.details["command"].as_str()
        {
            data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands": [command]});
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            let _ = self
                .native
                .reject_unsupported_request(id, &method, &params, Instant::now() + EVENT_DEADLINE)
                .await;
            self.defer_gap("Codex normalized request exceeded the persisted-event bound");
            return Ok(());
        }
        let native_id = match request_event_id(&request_id, "request.opened") {
            Ok(native_id) => native_id,
            Err(_) => {
                let _ = self
                    .native
                    .reject_unsupported_request(
                        id,
                        &method,
                        &params,
                        Instant::now() + EVENT_DEADLINE,
                    )
                    .await;
                self.defer_gap("Codex native request event identity exceeded its bound");
                return Ok(());
            }
        };
        self.commit_event("request.opened", native_id, data).await?;

        self.pending_requests.insert(
            request_id.clone(),
            PendingNativeRequest {
                request,
                transport_id,
                reply_command_id: None,
                reply_state: NativeReplyState::Available,
            },
        );
        self.transport_requests.insert(transport_key, request_id);
        Ok(())
    }

    async fn reply_request(
        &mut self,
        command_id: &str,
        request_id: &str,
        turn_id: &str,
        verb: &str,
        args: &Value,
    ) -> Result<Value> {
        if command_id.trim().is_empty() || request_id.trim().is_empty() || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex request reply requires exact command, request, and turn ids",
            ));
        }
        let Some(entry) = self.pending_requests.get_mut(request_id) else {
            return Ok(rejected_control("Codex request is no longer pending"));
        };
        if entry.request.turn_id != turn_id {
            return Ok(rejected_control(
                "Codex request reply does not match the captured turn",
            ));
        }
        if self.status.active_turn_id.as_deref() != Some(turn_id) {
            return Ok(rejected_control(
                "Codex request is no longer attached to the active turn",
            ));
        }
        match entry.reply_state {
            NativeReplyState::Writing | NativeReplyState::Unknown => {
                return Ok(unknown_control(
                    "Codex request reply outcome is unresolved and will not be repeated",
                ));
            }
            NativeReplyState::Written => {
                return Ok(rejected_control(
                    "Codex request already has a native response and awaits resolution",
                ));
            }
            NativeReplyState::Available => {}
        }
        if self.status.thread_id.is_none() || self.status.stopped {
            return Ok(rejected_control(
                "Codex request session is no longer writable",
            ));
        }
        let response = match requests::reply_for(&entry.request, verb, args) {
            Ok(response) => response,
            Err(error) => return Ok(rejected_control(&error.message)),
        };
        let request = entry.request.clone();
        let transport_id = entry.transport_id.clone();
        entry.reply_state = NativeReplyState::Writing;

        match self
            .native
            .reply_server_request(transport_id, response, Instant::now() + EVENT_DEADLINE)
            .await
        {
            Ok(()) => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Written;
                    entry.reply_command_id = Some(command_id.to_owned());
                }
                Ok(request_reply_applied(
                    command_id,
                    &request.id,
                    &request.turn_id,
                ))
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Available;
                    entry.reply_command_id = None;
                }
                Ok(rejected_control("Codex request reply was not dispatched"))
            }
            Err(_) => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Unknown;
                    entry.reply_command_id = Some(command_id.to_owned());
                }
                Ok(unknown_control(
                    "Codex request reply may have been dispatched; it will not be repeated",
                ))
            }
        }
    }

    async fn resolve_server_request(&mut self, params: Value) -> Result<()> {
        let notification: NativeServerRequestResolvedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex serverRequest/resolved did not match the native schema",
                )
            })?;
        let thread_id = self.status.thread_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex request resolution has no owned thread",
            )
        })?;
        if notification.thread_id != thread_id {
            return self
                .record_gap("Codex request resolution named another native thread")
                .await;
        }
        let transport_id = serde_json::to_value(notification.request_id).map_err(|_| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex request id could not be encoded",
            )
        })?;
        let key = transport_key(&transport_id)?;
        if self.resolved_transport_ids.contains(&key) {
            return Ok(());
        }
        let Some(request_id) = self.transport_requests.get(&key).cloned() else {
            return self
                .record_gap("Codex request resolution did not match a retained native callback")
                .await;
        };
        let Some(entry) = self.pending_requests.get(&request_id) else {
            return self
                .record_gap("Codex request resolution lost its pending request")
                .await;
        };
        let turn_id = entry.request.turn_id.clone();
        if self.status.active_turn_id.as_deref() != Some(turn_id.as_str()) {
            return self
                .record_gap("Codex request resolution arrived outside its active turn")
                .await;
        }
        let command_id = entry
            .reply_command_id
            .as_deref()
            .filter(|_| entry.reply_state == NativeReplyState::Written);
        let (kind, data) = request_settlement_event(&request_id, &turn_id, command_id);
        let native_id = request_event_id(&request_id, kind)?;
        self.commit_event(kind, native_id, data).await?;
        self.pending_requests.remove(&request_id);
        self.transport_requests.remove(&key);
        self.remember_resolved_transport(key);
        Ok(())
    }

    fn remember_resolved_transport(&mut self, key: String) {
        self.resolved_transport_ids.insert(key.clone());
        self.resolved_transport_order.push_back(key);
        while self.resolved_transport_order.len() > RESOLVED_REQUEST_HISTORY {
            if let Some(expired) = self.resolved_transport_order.pop_front() {
                self.resolved_transport_ids.remove(&expired);
            }
        }
    }

    async fn note_native_error(&mut self, params: Value) -> Result<()> {
        let Ok(notification) = serde_json::from_value::<NativeErrorNotification>(params) else {
            return Ok(());
        };
        let (Some(thread_id), Some(turn_id), Some(error)) = (
            notification.thread_id.as_deref(),
            notification.turn_id.as_deref(),
            notification.error.as_ref(),
        ) else {
            return Ok(());
        };
        if self.status.active_turn_id.as_deref() != Some(turn_id)
            || self.status.active_command_id.is_none()
        {
            return Ok(());
        }
        validate_thread_and_turn(&self.status, thread_id, turn_id)?;
        // Codex emits structured 429/403 notices as reconnect attempts.
        // An explicit refusal is known even when the transport retries it.
        self.turn_has_work_or_uncertain_effects |= error.provider_restriction().is_none();

        self.notice_seq = self.notice_seq.checked_add(1).ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "Codex notice sequence overflow")
        })?;
        let kind = native_error_notice_kind(error, notification.will_retry == Some(true));
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let data = native_notice_data(turn_id, kind, error, &secrets)?;
        let native_id = event_id(
            thread_id,
            turn_id,
            &format!("error-{}", self.notice_seq),
            "turn.notice",
        )?;
        self.retain_event("turn.notice", native_id, data)
            .await
            .map(|_| ())
    }

    async fn record_unclassified_native(
        &mut self,
        site: &'static str,
        native_tag: &str,
    ) -> Result<()> {
        let thread_id = self
            .status
            .thread_id
            .as_deref()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex unclassified notification has no owned native thread",
                )
            })?
            .to_owned();
        if !self
            .unclassified_deduper
            .should_emit(&thread_id, site, native_tag)
        {
            return Ok(());
        }
        self.notice_seq = self.notice_seq.wrapping_add(1);
        let item_id = format!("unclassified-{}", self.notice_seq);
        let native_id = event_id(&thread_id, "session", &item_id, UNCLASSIFIED_NATIVE_EVENT)?;
        self.commit_event(
            UNCLASSIFIED_NATIVE_EVENT,
            native_id,
            unclassified(site, native_tag),
        )
        .await?;
        self.unclassified_deduper
            .note_emitted(&thread_id, site, native_tag);
        Ok(())
    }

    fn last_native_terminal(&self) -> Option<&TurnFacts> {
        self.pending_terminal
            .as_ref()
            .map(|(_, facts, _)| facts)
            .or(self.status.last_turn.as_ref())
    }

    fn is_last_terminal_turn(&self, turn_id: &str) -> bool {
        self.last_native_terminal().is_some_and(|last| {
            last.turn_id == turn_id
                && last.terminal
                && matches!(
                    last.status.as_deref(),
                    Some("completed" | "interrupted" | "failed")
                )
        })
    }

    async fn qualify_out_of_turn_item(
        &mut self,
        site: &'static str,
        thread_id: &str,
        turn_id: &str,
        item: &Value,
        gap_reason: &'static str,
    ) -> Result<()> {
        let malformed = || {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex out-of-turn item omitted its native type or item id",
            )
        };
        let item_type = item["type"]
            .as_str()
            .filter(|item_type| !item_type.trim().is_empty())
            .ok_or_else(malformed)?;
        if item["id"].as_str().is_none_or(|id| id.trim().is_empty()) {
            return Err(malformed());
        }
        if self.is_last_terminal_turn(turn_id) {
            return self.record_unclassified_native(site, item_type).await;
        }
        if self.child_readbacks.len() >= children::MAX_CHILD_THREADS {
            return self.record_gap(gap_reason).await;
        }
        // The old transport proves queued frames during preparation. Once
        // stdin is being closed, the verified replacement can read the same
        // retained thread while the actor consumes the old stdout tail.
        let client = self.restart_readback().unwrap_or(&self.native).clone();
        let thread_id = thread_id.to_owned();
        let turn_id = turn_id.to_owned();
        let native_tag = if eliot_core::is_native_discriminator(item_type) {
            item_type.to_owned()
        } else {
            String::new()
        };
        self.status.pending_late_item_readbacks += 1;
        self.child_readbacks.spawn(async move {
            let terminal = crate::host::find_owned_turn(
                &client,
                &thread_id,
                &turn_id,
                Instant::now() + EVENT_DEADLINE,
            )
            .await
            .ok()
            .flatten()
            .is_some_and(|turn| {
                matches!(
                    turn["status"].as_str(),
                    Some("completed" | "interrupted" | "failed")
                )
            });
            ChildReadback::OwnedLateItem {
                thread_id,
                site,
                native_tag,
                terminal,
                gap_reason,
            }
        });
        Ok(())
    }

    async fn observe_account_quota(&mut self, params: &Value) -> Result<()> {
        if !self.publish_account_quota || !self.status.ready {
            return Ok(());
        }
        let Some(now) = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        else {
            return Ok(());
        };
        let Some(observation) = crate::discovery::quota_observation(params, now) else {
            return Ok(());
        };
        // Refresh an unchanged observation before its ordinary TTL expires.
        let refresh_ms = eliot_core::api::HARNESS_READ_TTL_MS as i64 / 2;
        if self.last_quota.as_ref().is_some_and(|previous| {
            previous.windows == observation.windows
                && now >= previous.observed_at_ms
                && now - previous.observed_at_ms < refresh_ms
        }) {
            return Ok(());
        }
        self.commit_event(
            "quota.observed",
            ulid::Ulid::generate().to_string(),
            json!({"observation": observation}),
        )
        .await?;
        self.last_quota = Some(observation);
        Ok(())
    }

    async fn process_notification(&mut self, method: &str, params: Value) -> Result<()> {
        if self.is_repeated_terminal(method, &params) {
            return Ok(());
        }
        if self
            .process_compaction_notification(method, &params)
            .await?
        {
            return Ok(());
        }
        if turn_activity_notification(method)
            && let Some(turn) = self.status.active_turn_id.as_deref()
            && params.get("turnId").and_then(Value::as_str) == Some(turn)
        {
            self.turn_has_work_or_uncertain_effects = true;
        }
        let native_turn_status = raw_turn_status(&params).map(str::to_owned);
        match method {
            "turn/started" => {
                let notification: NativeTurnStartedNotification = serde_json::from_value(params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex turn/started notification was malformed",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn.id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn.id.as_str()) {
                    return self
                        .record_gap("Codex turn/started did not match the exact submitted turn")
                        .await;
                }
                if matches!(&notification.turn.status, NativeTurnStatus::Other)
                    && let Some(native_tag) = native_turn_status.as_deref()
                {
                    self.record_unclassified_native("codex.native_rpc.turn_status", native_tag)
                        .await?;
                }
                self.turn_has_work_or_uncertain_effects |=
                    has_non_user_items(&notification.turn.items);
            }
            "item/started" => {
                let notification: NativeItemStarted =
                    serde_json::from_value(params).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex item/started did not match the native schema",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn_id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
                    // The start DTO carries a raw item for the ordinary
                    // projection. Validate known item shapes before treating
                    // an out-of-turn start as diagnostic evidence.
                    serde_json::from_value::<NativeThreadItem>(notification.item.clone()).map_err(
                        |_| {
                            Error::new(
                                ErrorCode::NativeProtocol,
                                "Codex out-of-turn item/started did not match the native schema",
                            )
                        },
                    )?;
                    return self
                        .qualify_out_of_turn_item(
                            "codex.native_rpc.item_started.out_of_turn",
                            &notification.thread_id,
                            &notification.turn_id,
                            &notification.item,
                            "Codex item/started was outside the exact active turn",
                        )
                        .await;
                }
                let item_type = notification
                    .item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.turn_has_work_or_uncertain_effects |= item_type != "userMessage";
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &notification.item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, _)) = unclassified_native_item(&notification.item) {
                    self.record_unclassified_native(site, native_tag).await?;
                }
                self.observe_spawn(&notification.item, false, &notification.turn_id)
                    .await?;
                if is_tool_type(item_type) {
                    let Some((item_id, item_type, _)) = tool_item(&notification.item) else {
                        return self
                            .record_gap("Codex tool start omitted its exact item id")
                            .await;
                    };
                    let command_id = self.status.active_command_id.clone().ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Codex tool start has no exact Eliot command",
                        )
                    })?;
                    let native_id = event_id(
                        self.status.thread_id.as_deref().unwrap_or_default(),
                        &notification.turn_id,
                        &item_id,
                        "tool.started",
                    )?;
                    let mut data = json!({
                        "command_id": command_id,
                        "turn_id": notification.turn_id,
                        "item_id": item_id,
                        "tool": item_type,
                    });
                    if let Some(at) = notification.started_at_ms {
                        data["native_at_ms"] = json!(at);
                    }
                    if let Some(command) = command_text(&notification.item) {
                        data["command"] = Value::String(
                            SecretPolicy::new(self.secrets.iter().cloned())
                                .redact_bounded(&command, MAX_TOOL_COMMAND_BYTES),
                        );
                    }
                    if item_type == "commandExecution"
                        && let Ok(command) = serde_json::from_value::<NativeCommandExecutionItem>(
                            notification.item.clone(),
                        )
                    {
                        data["cwd"] = Value::String(command.cwd);
                    }
                    self.retain_event("tool.started", native_id, data).await?;
                    self.open_tools.insert(item_id, item_type);
                }
            }
            "item/completed" => {
                let notification: NativeItemCompletedNotification =
                    serde_json::from_value(params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeProtocol,
                            "Codex item/completed did not match the native schema",
                        )
                    })?;
                validate_thread_and_turn(
                    &self.status,
                    &notification.thread_id,
                    &notification.turn_id,
                )?;
                if self.status.active_turn_id.as_deref() != Some(notification.turn_id.as_str()) {
                    return self
                        .qualify_out_of_turn_item(
                            "codex.native_rpc.item_completed.out_of_turn",
                            &notification.thread_id,
                            &notification.turn_id,
                            &params["item"],
                            "Codex item/completed was outside the exact active turn",
                        )
                        .await;
                }
                let raw_item = params.get("item").cloned().unwrap_or(Value::Null);
                let item_type = raw_item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.turn_has_work_or_uncertain_effects |= item_type != "userMessage";
                if self
                    .observe_sub_agent_activity(
                        method,
                        &notification.thread_id,
                        &raw_item,
                        Some(&notification.turn_id),
                    )
                    .await?
                {
                    return Ok(());
                }
                if let Some((site, native_tag, suppress_tool_terminal)) =
                    unclassified_native_item(&raw_item)
                {
                    self.record_unclassified_native(site, native_tag).await?;
                    if suppress_tool_terminal {
                        return Ok(());
                    }
                }
                self.observe_spawn(&raw_item, true, &notification.turn_id)
                    .await?;
                if let NativeThreadItem::ContextCompaction(item) = &notification.item {
                    self.commit_context_compacted(
                        &notification.thread_id,
                        &notification.turn_id,
                        &item.id,
                    )
                    .await?;
                } else if item_type == "agentMessage" {
                    self.complete_message(&notification.turn_id, &raw_item)
                        .await?;
                } else if is_tool_type(item_type) {
                    self.complete_tool(
                        &notification.turn_id,
                        &raw_item,
                        notification.completed_at_ms,
                    )
                    .await?;
                }
            }
            "turn/completed" => {
                self.complete_turn(params).await?;
            }
            "thread/tokenUsage/updated" => {
                self.note_token_usage(&params).await?;
            }
            "account/rateLimits/updated" => self.observe_account_quota(&params).await?,
            "serverRequest/resolved" => {
                self.resolve_server_request(params).await?;
            }
            "thread/started" => {
                self.observe_thread_started(&params).await?;
            }
            "error" => {
                self.note_native_error(params).await?;
            }
            "warning" | "mcpServer/startupStatus/updated" => {
                let policy = SecretPolicy::new(self.secrets.iter().cloned());
                let bound = self.status.thread_id.as_deref();
                let observed = if method == "warning" {
                    self.warnings.observe(bound, params, &policy)?
                } else {
                    self.warnings
                        .observe_startup_status(bound, params, &policy)?
                };
                if let Some(batch) = observed {
                    self.stream_source()
                        .commit_singleton_batch(
                            NATIVE_WARNING_EVENT,
                            batch.id,
                            batch.data,
                            &batch.nonce,
                        )
                        .await?;
                }
                self.status.unbound_warnings_dropped = self.warnings.unbound_dropped();
                self.status.malformed_warnings_dropped = self.warnings.malformed_dropped();
            }
            // Codex provides no versioned action contract for this opaque
            // metadata. Its contents are never read or retained.
            "turn/moderationMetadata" => {}
            _ if is_advisory_notification(method) => {}
            _ => {
                if self.status.ready
                    && params
                        .get("threadId")
                        .is_none_or(|id| id.as_str() == self.status.thread_id.as_deref())
                {
                    self.record_unclassified_native("codex.native_rpc.notification", method)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn complete_message(&mut self, turn_id: &str, item: &Value) -> Result<()> {
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex agentMessage omitted its item id",
                )
            })?;
        let text = item.get("text").and_then(Value::as_str).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeProtocol,
                "Codex agentMessage omitted its text",
            )
        })?;
        let text = SecretPolicy::new(self.secrets.iter().cloned()).redact_text(text);
        let mut data = json!({
            "command_id": self.status.active_command_id.as_deref().unwrap_or_default(),
            "turn_id": turn_id,
            "text": text,
        });
        if eliot_core::api::valid_preview_id(item_id) {
            data["message_id"] = Value::String(item_id.to_owned());
        }
        let phase = native_message_phase(item);
        if let Some(phase) = phase {
            data["phase"] = Value::String(phase.to_owned());
        }
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            turn_id,
            item_id,
            "message.completed",
        )?;
        let is_final = matches!(phase, Some("final_answer") | None);
        let observed = if self.sink.agent_progress().is_some()
            && !text.trim().is_empty()
            && serde_json::to_vec(&data).is_ok_and(|bytes| bytes.len() <= MAX_EVENT_BYTES)
        {
            self.retain_event("message.completed", native_id, data)
                .await?;
            true
        } else {
            self.stream_source().commit_message(native_id, data).await? == MessageCommit::Committed
        };
        // A blank reply is no message, so it never overwrites the terminal text.
        if observed && is_final {
            self.final_text = Some(text);
        }
        Ok(())
    }

    async fn complete_tool(
        &mut self,
        turn_id: &str,
        item: &Value,
        completed_at_ms: i64,
    ) -> Result<()> {
        let Some((item_id, item_type, native_status)) = tool_item(item) else {
            return self
                .record_gap("Codex tool completion omitted its exact item id")
                .await;
        };
        let command_id = self.status.active_command_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex tool completion has no Eliot command",
            )
        })?;
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            turn_id,
            &item_id,
            "tool.completed",
        )?;
        let completed_file_change =
            item_type == "fileChange" && native_status.as_deref() == Some("completed");
        let mut data = json!({
            "command_id": command_id,
            "turn_id": turn_id,
            "item_id": item_id,
            "tool": item_type,
            "native_at_ms": completed_at_ms,
        });
        if let Some(ref native_status) = native_status {
            data["status"] = Value::String(native_status.clone());
        }
        if item_type == "commandExecution" {
            // A native shape change must not fail the event: the completion is
            // committed with its status alone, exactly as before this mapping.
            if let Ok(command) = serde_json::from_value::<NativeCommandExecutionItem>(item.clone())
            {
                if let Some(exit_code) = command.exit_code {
                    data["exit_code"] = json!(exit_code);
                }
                if native_status.as_deref() == Some("completed")
                    && command.exit_code == Some(0)
                    && let Some(branch) = simple_git_switch_branch(item)
                    && !command.cwd.trim().is_empty()
                {
                    data["git_branch_switch"] = json!(CodexGitBranchSwitch {
                        branch,
                        cwd: command.cwd,
                        native_at_ms: completed_at_ms,
                        turn_id: turn_id.to_owned(),
                        item_id: item_id.clone(),
                    });
                }
                // A failure without its reason is a bare `failed`; keep the tail
                // that usually says why. Success keeps its exit code only.
                if native_status.as_deref() == Some("failed")
                    && let Some(output) = command.aggregated_output.as_deref()
                {
                    let tail = failed_output_tail(output, &self.secrets);
                    if let Some(tail) = tail {
                        data["error_tail"] = Value::String(tail);
                    }
                }
            }
        }
        if completed_file_change {
            // Installed ThreadItem/FileUpdateChange: only native path fields,
            // including update.move_path, are edit hints; diffs are never persisted.
            let file_change: NativeFileChangeItem =
                serde_json::from_value(item.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeProtocol,
                        "Codex completed fileChange did not match the native schema",
                    )
                })?;
            data["changed_paths"] = json!([]);
            data["changed_paths_truncated"] = Value::Bool(false);
            // Reserve the complete envelope and escaped path bytes. `true` is
            // shorter than `false`, so marking truncation cannot exceed this budget.
            let mut metadata_bytes = serde_json::to_vec(&data)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex fileChange metadata could not be encoded",
                    )
                })?
                .len();
            let mut changed_paths = Vec::new();
            let mut truncated = false;
            'paths: for change in file_change.changes {
                let move_path = match change.kind {
                    NativePatchChangeKind::Update { move_path } => move_path,
                    NativePatchChangeKind::Add | NativePatchChangeKind::Delete => None,
                    NativePatchChangeKind::Other => {
                        truncated = true;
                        continue;
                    }
                };
                for path in std::iter::once(change.path).chain(move_path) {
                    let path_bytes = serde_json::to_vec(&path)
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Codex fileChange path could not be encoded",
                            )
                        })?
                        .len()
                        + usize::from(!changed_paths.is_empty());
                    if path.is_empty()
                        || changed_paths.len() >= MAX_CHANGED_PATHS
                        || metadata_bytes.saturating_add(path_bytes) > MAX_EVENT_BYTES
                    {
                        truncated = true;
                        break 'paths;
                    }
                    metadata_bytes += path_bytes;
                    changed_paths.push(path);
                }
            }
            data["changed_paths"] = json!(changed_paths);
            data["changed_paths_truncated"] = Value::Bool(truncated);
        }
        self.retain_event("tool.completed", native_id, data).await?;
        self.open_tools.remove(&item_id);
        Ok(())
    }

    async fn close_open_tools(&mut self, turn_id: &str, command_id: &str) -> Result<()> {
        while let Some((item_id, tool)) = self.open_tools.first_key_value() {
            let item_id = item_id.clone();
            let native_id = event_id(
                self.status.thread_id.as_deref().unwrap_or_default(),
                turn_id,
                &item_id,
                "tool.completed",
            )?;
            let data = json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "item_id": item_id,
                "tool": tool,
                "status": "unknown",
            });
            self.retain_event("tool.completed", native_id, data).await?;
            self.open_tools.remove(&item_id);
        }
        Ok(())
    }

    /// Fold one `thread/tokenUsage/updated` into the generation's retained
    /// session snapshot and, when it names the exact active turn, into that
    /// turn's usage baseline. The first update for a turn captures the
    /// baseline (cumulative `total` minus that update's per-response `last`);
    /// later updates only advance the latest cumulative `total`. An update
    /// naming any other turn (late, stale, or pre-association) leaves the
    /// turn baseline alone without a gap: the terminal turn keeps null usage
    /// rather than another turn's counters. An update without the cumulative
    /// `total` cannot anchor the robust difference, so it leaves the turn
    /// baseline alone. The cumulative per-thread `total` and
    /// `modelContextWindow` capacity always merge into the retained session
    /// snapshot after exact thread validation and update the live projection.
    /// The terminal writes one `session.usage` event; session facts never
    /// become turn expenditure. Structural mismatch (wrong thread, malformed
    /// body) gaps like any other notification arm.
    async fn note_token_usage(&mut self, params: &Value) -> Result<()> {
        let notification: NativeThreadTokenUsageUpdatedNotification =
            serde_json::from_value(params.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex thread/tokenUsage/updated did not match the 0.167 schema",
                )
            })?;
        validate_thread_and_turn(&self.status, &notification.thread_id, &notification.turn_id)?;
        let last = &notification.token_usage.last;
        let response = last.has_response_counters();
        self.first_call_usage.observe_for_turn(
            self.status.active_turn_id.as_deref(),
            &notification.turn_id,
            response,
            call_input_tokens("codex", last.input_tokens, None, None),
        );
        if self.status.active_turn_id.as_deref() == Some(notification.turn_id.as_str()) {
            observe_turn_usage(&mut self.turn_usage, &notification.token_usage);
        }
        if let Some((turn_id, snapshots)) = self.late_turn_usage.as_mut()
            && turn_id == &notification.turn_id
            && observe_turn_usage(snapshots, &notification.token_usage)
            && let Some(usage) = snapshots.as_ref().and_then(TurnUsageSnapshots::expenditure)
        {
            let (native_id, data) =
                late_turn_report(&notification.thread_id, &notification.turn_id, &usage)?;
            self.retain_event("turn.usage", native_id, data).await?;
        }
        let sample_turn = self.status.active_turn_id.clone();
        if sample_turn
            .as_deref()
            .is_some_and(|turn| turn != notification.turn_id)
        {
            return Ok(());
        }
        let Some(merged) = session_usage_from_token_usage(
            &notification.token_usage,
            self.session_usage.as_ref(),
            &mut self.usage_window,
            &notification.turn_id,
        ) else {
            return Ok(());
        };
        if self.session_usage.as_ref() == Some(&merged) && self.session_usage_turn == sample_turn {
            return Ok(());
        }
        self.session_usage = Some(merged.clone());
        self.session_usage_turn = sample_turn.clone();
        let _ = self
            .stream_source()
            .report_session_usage_sample(merged, sample_turn.as_deref())
            .await;
        Ok(())
    }

    fn is_repeated_terminal(&self, method: &str, params: &Value) -> bool {
        method == "turn/completed"
            && self
                .status
                .thread_id
                .as_deref()
                .is_some_and(|thread| params["threadId"].as_str() == Some(thread))
            && self.last_native_terminal().is_some_and(|last| {
                last.terminal
                    && params["turn"]["id"].as_str() == Some(last.turn_id.as_str())
                    && params["turn"]["status"].as_str() == last.status.as_deref()
            })
    }

    async fn settle_readback(
        &mut self,
        thread_id: &str,
        turn: Value,
        final_text: Option<String>,
    ) -> Result<IntakeFence> {
        let params = json!({"threadId": thread_id, "turn": turn});
        if self.is_repeated_terminal("turn/completed", &params) {
            return Ok(self.publication_fence());
        }
        if self.status.thread_id.as_deref() != Some(thread_id)
            || !self
                .status
                .active_turn_id
                .as_deref()
                .is_some_and(|id| params["turn"]["id"].as_str() == Some(id))
            || !matches!(
                params["turn"]["status"].as_str(),
                Some("completed" | "interrupted" | "failed")
            )
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Codex readback did not prove the exact associated terminal turn",
            ));
        }
        if self.final_text.is_none() {
            self.final_text = final_text;
        }
        self.complete_turn(params).await?;
        Ok(self.publication_fence())
    }

    fn publication_fence(&self) -> IntakeFence {
        self.latest_retained.zip(self.sink.agent_progress())
    }

    async fn complete_turn(&mut self, params: Value) -> Result<()> {
        let native_status = raw_turn_status(&params).unwrap_or_default().to_owned();
        let notification: NativeTurnCompletedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex turn/completed notification was malformed",
                )
            })?;
        validate_thread_and_turn(&self.status, &notification.thread_id, &notification.turn.id)?;
        if self.status.active_turn_id.as_deref() != Some(notification.turn.id.as_str()) {
            return self
                .record_gap("Codex terminal notification did not match the exact active turn")
                .await;
        }
        if matches!(&notification.turn.status, NativeTurnStatus::Other) {
            self.record_unclassified_native("codex.native_rpc.turn_status", &native_status)
                .await?;
        }
        let completed_turn_id = notification.turn.id.clone();
        self.settle_spawn_window();
        if notification.turn.status == NativeTurnStatus::InProgress {
            return self
                .record_gap("Codex turn/completed carried a nonterminal inProgress status")
                .await;
        }
        if notification.turn.status != NativeTurnStatus::Other {
            self.complete_deadline_turn(&completed_turn_id);
        }
        let status_text = turn_status(&notification.turn.status);
        let command_id = self.status.active_command_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Codex terminal turn has no Eliot command",
            )
        })?;
        let withheld_fact = if notification.turn.status == NativeTurnStatus::Failed {
            notification
                .turn
                .error
                .as_ref()
                .and_then(NativeTurnError::response_withheld_fact)
        } else {
            None
        };
        let provider_response_withheld = withheld_fact.is_some();
        let secrets = SecretPolicy::new(self.secrets.iter().cloned());
        let mut data = json!({
            "command_id": command_id.clone(),
            "turn_id": notification.turn.id,
            "status": status_text,
            "outcome": turn_outcome(&notification.turn.status),
            "native_status": turn_status(&notification.turn.status),
        });
        // Provider facts get first claim on the bounded terminal data.
        let failed_origin = (notification.turn.status == NativeTurnStatus::Failed).then(|| {
            failed_turn_origin(notification.turn.error.as_ref(), provider_response_withheld)
        });
        if let Some((origin, evidence)) = failed_origin {
            eliot_plugin::session::attach_failure_origin(
                &mut data, "codex", origin, evidence, &secrets,
            );
            if let Some(fact) = &withheld_fact {
                crate::native::types::attach_response_withheld_fact(&mut data, fact);
            }
        }
        if !provider_response_withheld
            && let Some(restriction) = terminal_provider_restriction(&self.status, &notification)
        {
            attach_provider_restriction(&mut data, restriction, &secrets);
            if !self.status.source_unknown
                && !self.transport_loss
                && !self.turn_has_work_or_uncertain_effects
                && !has_non_user_items(&notification.turn.items)
                && notification
                    .turn
                    .error
                    .as_ref()
                    .is_some_and(NativeTurnError::upstream_request_refused)
            {
                data["provider_request_refused_before_work"] = Value::Bool(true);
            }
        }
        // Optional turn expenditure from `thread/tokenUsage/updated`
        // (latest cumulative snapshot minus the turn-start baseline):
        // attach before `attach_final_text` so the existing bounded
        // terminal-text accounting includes the usage bytes. A repeated
        // notification leaves the difference unchanged instead of double
        // counting, and raw `last` deltas are never summed; a missing or
        // foreign-turn baseline leaves `data.usage` unset.
        let turn_usage_snapshot = self.turn_usage.take();
        let turn_usage = turn_usage_snapshot
            .as_ref()
            .and_then(TurnUsageSnapshots::expenditure);
        if let Some(usage) = self.first_call_usage.finish("turn", turn_usage) {
            data["usage"] = serde_json::to_value(&usage).unwrap_or(Value::Null);
        }
        attach_native_error(&mut data, notification.turn.error.as_ref(), &secrets);
        let native_error = data.get("native_error").cloned();
        if let Some(text) = self.final_text.as_ref() {
            attach_final_text(&mut data, text);
        }
        let native_id = event_id(
            self.status.thread_id.as_deref().unwrap_or_default(),
            &notification.turn.id,
            &notification.turn.id,
            "turn.completed",
        )?;
        self.close_open_tools(&notification.turn.id, &command_id)
            .await?;
        let (terminal_observed, terminal_pending) =
            match self.retain_event("turn.completed", native_id, data).await {
                Ok(fence) => (true, fence.map(|(frame, _)| frame)),
                Err(error) if error.failure_where.as_deref() == Some("plugin.events.put") => {
                    self.status.source_unknown = true;
                    (false, None)
                }
                Err(error) => return Err(error),
            };
        let permission_revoked = notification.turn.status == NativeTurnStatus::Failed
            && notification.turn.error.as_ref().is_some_and(|error| {
                error.message.trim() == crate::host::NETWORK_PERMISSION_REVOKED
            });
        if terminal_observed {
            self.late_turn_usage = Some((notification.turn.id.clone(), turn_usage_snapshot));
        }
        let closed_requests = self
            .transport_requests
            .iter()
            .filter(|(_, request_id)| {
                self.pending_requests
                    .get(request_id.as_str())
                    .is_some_and(|entry| entry.request.turn_id == notification.turn.id)
            })
            .map(|(key, request_id)| (key.clone(), request_id.clone()))
            .collect::<Vec<_>>();
        for (key, request_id) in closed_requests {
            self.pending_requests.remove(&request_id);
            self.transport_requests.remove(&key);
            self.remember_resolved_transport(key);
        }
        if notification.turn.status == NativeTurnStatus::Completed {
            self.status.session_history_failure_at = None;
        }
        let terminal = TurnFacts {
            command_id,
            turn_id: notification.turn.id,
            status: Some(status_text),
            final_text: self.final_text.take(),
            terminal: true,
            native_error,
            origin: failed_origin.map(|(origin, _)| origin),
            origin_evidence: failed_origin.map(|(_, evidence)| evidence),
            provider_response_withheld_evidence: withheld_fact
                .as_ref()
                .map(|_| crate::native::types::WITHHELD_LEGACY_EVIDENCE),
            provider_response_withheld_fact: withheld_fact,
        };
        if let Some(frame) = terminal_pending {
            self.pending_terminal = Some((frame, terminal, permission_revoked));
        } else {
            self.status.last_turn = Some(terminal);
            self.status.network_permission_revoked |= terminal_observed && permission_revoked;
        }
        self.status.active_turn_id = None;
        self.status.active_command_id = None;
        if terminal_observed
            && self.session_usage_turn.as_deref() == Some(completed_turn_id.as_str())
            && let Some(usage) = self.session_usage.clone()
        {
            let native_id = event_id(
                self.status.thread_id.as_deref().unwrap_or_default(),
                &completed_turn_id,
                "session",
                "session.usage",
            )?;
            self.retain_event("session.usage", native_id, json!({"usage": usage}))
                .await?;
            self.session_usage_turn = None;
        }
        Ok(())
    }

    async fn observe_thread_started(&mut self, params: &Value) -> Result<()> {
        let thread_id = params
            .get("thread")
            .and_then(|thread| thread.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Codex thread/started omitted its exact thread id",
                )
            })?;
        if let Some(owned) = self.status.thread_id.clone()
            && owned != thread_id
        {
            let thread = params.get("thread");
            // Two independent confirmations, both verified against the
            // installed 0.167.1 v2 schema: the legacy
            // `source.subAgent.thread_spawn.parent_thread_id` and the new
            // top-level `thread.parentThreadId` (set only for subagents).
            // Either names a known parent (the owned thread or a
            // confirmed child for nesting).
            let legacy_parent = thread.and_then(spawned_parent_thread);
            let top_parent = thread.and_then(top_level_parent_thread);
            let parent = legacy_parent
                .filter(|parent| self.children.is_parent(&owned, parent))
                .or_else(|| top_parent.filter(|parent| self.children.is_parent(&owned, parent)));
            if let Some(parent) = parent {
                let parent = parent.to_owned();
                if let Err(reason) = self.children.confirm(&owned, thread_id) {
                    return self.record_gap(reason).await;
                }
                let spawn_item = thread
                    .and_then(spawned_item_id)
                    .or_else(|| self.children.sole_pending_item(&parent))
                    .map(str::to_owned);
                if let Some(turn) = spawn_item
                    .as_deref()
                    .and_then(|item| self.children.pending_spawn_turn(&parent, item))
                {
                    self.children
                        .spawn_turns
                        .entry(thread_id.to_owned())
                        .or_insert(turn);
                }
                self.children.parents.insert(thread_id.to_owned(), parent);
                if let Some(spawn_item) = spawn_item {
                    self.children
                        .spawn_items
                        .insert(thread_id.to_owned(), spawn_item);
                }
                return self.ensure_child_registered(thread_id).await;
            }
            return self
                .record_gap("Codex app-server announced a second thread in one Agent generation")
                .await;
        }
        self.status.thread_id = Some(thread_id.to_owned());
        Ok(())
    }

    async fn finish_stop(&mut self) -> Result<()> {
        let stopped = self.status.stopped;
        if !self.stream_source().needs_stop_settlement(stopped)? {
            return Ok(());
        }
        if let (Some(turn_id), Some(command_id)) = (
            self.status.active_turn_id.clone(),
            self.status.active_command_id.clone(),
        ) {
            self.close_open_tools(&turn_id, &command_id).await?;
        }
        self.recover_stopped_child_terminals().await;
        let session = self.status.thread_id.clone();
        self.stream_source()
            .commit_session_end(session.as_deref())
            .await?;
        if let (Some(command_id), Some(turn_id)) = (
            self.status.active_command_id.clone(),
            self.status.active_turn_id.clone(),
        ) {
            self.status.last_turn = Some(TurnFacts {
                command_id,
                turn_id,
                status: None,
                final_text: None,
                terminal: false,
                provider_response_withheld_evidence: None,
                provider_response_withheld_fact: None,
                native_error: None,
                origin: None,
                origin_evidence: None,
            });
        }
        self.status.stopped = true;
        self.status.ready = false;
        self.status.active_command_id = None;
        self.status.active_turn_id = None;
        self.turn_usage = None;
        self.late_turn_usage = None;
        self.first_call_usage = FirstCallUsage::default();
        Ok(())
    }

    async fn commit_context_compacted(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
    ) -> Result<()> {
        validate_thread_and_turn(&self.status, thread_id, turn_id)?;
        let native_id = event_id(thread_id, turn_id, item_id, "session.context.compacted")?;
        let mut data = json!({"native_turn_id": turn_id});
        if self.status.active_turn_id.as_deref() == Some(turn_id) {
            data["turn_id"] = json!(turn_id);
        }
        self.retain_event("session.context.compacted", native_id, data)
            .await
            .map(|_| ())
    }

    async fn retain_event(
        &mut self,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<IntakeFence> {
        if let Some(publication) = self.sink.agent_progress() {
            let frame = self
                .stream_source()
                .retain_agent_event(kind, native_id, data)
                .await?;
            self.latest_retained = Some(frame);
            self.status.source_publication_pending = true;
            Ok(Some((frame, publication)))
        } else {
            self.stream_source()
                .commit_event(kind, native_id, data)
                .await?;
            Ok(None)
        }
    }

    async fn commit_event(&mut self, kind: &str, native_id: String, data: Value) -> Result<()> {
        self.stream_source()
            .commit_event(kind, native_id, data)
            .await
    }

    async fn record_gap(&mut self, reason: &str) -> Result<()> {
        self.stream_source().record_gap(reason).await
    }

    fn stream_source(&mut self) -> StreamSource<'_> {
        StreamSource {
            sink: &mut self.sink,
            host: &self.host,
            credential: &self.credential,
            agent_id: &self.agent_id,
            generation: self.generation,
            harness: "Codex",
            id_prefix: "codex",
            families: &["session", "turn", "message", "tool", "request"],
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.status.source_unknown,
            batch_unknown: &mut self.status.batch_unknown,
            failure: &mut self.status.failure,
        }
    }
}

fn turn_activity_notification(method: &str) -> bool {
    (method.starts_with("item/") && !matches!(method, "item/started" | "item/completed"))
        || matches!(method, "turn/diff/updated" | "turn/plan/updated")
}

/// Normalize one notification from a Codex TaskAttempt's exact native turn.
///
/// TaskAttempt events are intentionally independent of the Agent event actor:
/// the host binds the returned fact to its authenticated CommandScope and
/// source receipt.  Consequently this function carries only native identity
/// and bounded, structured observations; it never copies native prose (which
/// could contain credentials) or promotes an error message to a provider
/// classification.
pub(crate) fn task_native_fact(
    state: &mut TaskFactState,
    method: &str,
    params: &Value,
    expected_thread: &str,
    expected_turn: &str,
    observed_at: Option<TaskClock>,
    secrets: &SecretPolicy,
) -> Result<Option<eliot_core::NativeEvent>> {
    if expected_thread.trim().is_empty() || expected_turn.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Codex Task fact requires an exact native thread and turn",
        ));
    }

    let malformed = |message: &'static str| Error::new(ErrorCode::NativeProtocol, message);
    let exact = |thread: &str, turn: &str| {
        thread == expected_thread && turn == expected_turn && !turn.trim().is_empty()
    };
    let digest = || {
        crate::discovery::fingerprint(json!({
            "domain": "eliot/codex/task-native-fact/v1",
            "method": method,
            "params": params,
        }))
    };
    let event = |kind: &'static str, item_id: &str, data: Value, ts: Option<i64>| {
        let native_id = event_id(expected_thread, expected_turn, item_id, kind)?;
        let event = eliot_core::NativeEvent {
            kind: kind.to_owned(),
            native_id,
            data,
            ts: ts.filter(|timestamp| *timestamp >= 0),
        };
        if serde_json::to_vec(&event).map_or(true, |encoded| encoded.len() > MAX_EVENT_BYTES) {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Codex Task native fact exceeded the persisted-event bound",
            ));
        }
        Ok(Some(event))
    };

    // Codex v2 Turn.startedAt/completedAt are Unix seconds. Item lifecycle
    // notifications use the distinct *AtMs fields and need no conversion.
    let turn_at_ms = |seconds: Option<i64>| {
        seconds
            .filter(|seconds| *seconds >= 0)
            .and_then(|seconds| seconds.checked_mul(1_000))
    };

    match method {
        "turn/started" => {
            let notification: NativeTurnStartedNotification =
                serde_json::from_value(params.clone())
                    .map_err(|_| malformed("Codex Task turn/started notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn.id) {
                return Ok(None);
            }
            let mut data = json!({
                "turn_id": notification.turn.id,
                "native_status": turn_status(&notification.turn.status),
            });
            let started_at_ms = turn_at_ms(notification.turn.started_at);
            if let Some(started_at) = started_at_ms {
                data["native_at_ms"] = json!(started_at);
            }
            event("turn.started", expected_turn, data, started_at_ms)
        }
        "turn/completed" => {
            let notification: NativeTurnCompletedNotification =
                serde_json::from_value(params.clone()).map_err(|_| {
                    malformed("Codex Task turn/completed notification was malformed")
                })?;
            if !exact(&notification.thread_id, &notification.turn.id) {
                return Ok(None);
            }
            if notification.turn.status == NativeTurnStatus::InProgress {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Task turn/completed carried a nonterminal status",
                ));
            }
            if state.terminal {
                return Ok(None);
            }
            state.terminal = true;
            let mut data = json!({
                "turn_id": notification.turn.id,
                "status": turn_status(&notification.turn.status),
                "outcome": turn_outcome(&notification.turn.status),
                "native_status": turn_status(&notification.turn.status),
                "active_elapsed_ms": observed_at.and_then(|observed_at| task_active_elapsed_ms(state.started_at, observed_at)),
                "usage": state
                    .turn_usage
                    .as_ref()
                    .filter(|_| !state.usage_incomplete)
                    .and_then(TurnUsageSnapshots::expenditure),
            });
            if state.usage_incomplete {
                data["usage_incomplete"] = json!(true);
            }
            if notification.turn.status == NativeTurnStatus::Failed
                && let Some(error) = notification.turn.error.as_ref()
            {
                let withheld = error.response_withheld_fact();
                if error.is_cyber_policy_refusal() {
                    let (origin, evidence) = failed_turn_origin(Some(error), false);
                    data["origin"] = json!(origin.as_str());
                    data["origin_evidence"] = json!(evidence);
                    attach_native_error(&mut data, Some(error), secrets);
                } else if let Some(fact) = &withheld {
                    crate::native::types::attach_response_withheld_fact(&mut data, fact);
                    data["origin"] = json!("provider");
                    data["origin_evidence"] =
                        json!("Codex confirmed a response withheld for provider authentication");
                } else if error.failure_origin() == eliot_core::FailureOrigin::Provider {
                    data["origin"] = json!("provider");
                    data["origin_evidence"] =
                        json!("CodexErrorInfo reports a structured upstream failure");
                    if error.ambiguous_response_429() {
                        data["native_error"] =
                            json!({"code": eliot_core::CODEX_AMBIGUOUS_RESPONSE_429});
                    }
                }
                let restriction = withheld
                    .map(|_| eliot_core::ProviderRestriction {
                        kind: eliot_core::ProviderRestrictionKind::Auth,
                        retry_after: None,
                        code: Some("provider_response_withheld".to_owned()),
                        http_status: None,
                    })
                    .or_else(|| error.task_provider_restriction());
                if let Some(restriction) = restriction {
                    let value = serde_json::to_value(restriction).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Codex Task provider restriction could not be encoded",
                        )
                    })?;
                    data["provider_restriction"] = value;
                }
            }
            let completed_at_ms = turn_at_ms(notification.turn.completed_at);
            if let Some(completed_at) = completed_at_ms {
                data["native_at_ms"] = json!(completed_at);
            }
            event("turn.completed", expected_turn, data, completed_at_ms)
        }
        "item/started" => {
            let notification: NativeItemStarted = serde_json::from_value(params.clone())
                .map_err(|_| malformed("Codex Task item/started notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            let Some((item_id, item_type, _)) = tool_item(&notification.item) else {
                return Ok(None);
            };
            if !state.tools.contains(&item_id) {
                if state.tools.len() >= MAX_ACTIVE_TASK_TOOLS {
                    return Err(Error::new(
                        ErrorCode::Busy,
                        "Too many outstanding native Task tools",
                    ));
                }
                state.tools.insert(item_id.clone());
            }
            let mut data = json!({
                "turn_id": expected_turn,
                "item_id": item_id.clone(),
                "tool": item_type,
            });
            if let Some(started_at) = notification.started_at_ms {
                data["native_at_ms"] = json!(started_at);
            }
            event("tool.started", &item_id, data, notification.started_at_ms)
        }
        "item/completed" => {
            let notification: NativeItemCompletedNotification =
                serde_json::from_value(params.clone()).map_err(|_| {
                    malformed("Codex Task item/completed notification was malformed")
                })?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            let raw_item = params
                .get("item")
                .cloned()
                .ok_or_else(|| malformed("Codex Task item/completed omitted its item"))?;
            let Some((item_id, item_type, native_status)) = tool_item(&raw_item) else {
                return Ok(None);
            };
            state.tools.remove(&item_id);
            let mut data = json!({
                "turn_id": expected_turn,
                "item_id": item_id.clone(),
                "tool": item_type,
                "native_at_ms": notification.completed_at_ms,
            });
            if let Some(status) = native_status {
                data["status"] = Value::String(status);
            }
            if raw_item.get("type").and_then(Value::as_str) == Some("commandExecution")
                && let Some(exit_code) = raw_item.get("exitCode").and_then(Value::as_i64)
            {
                data["exit_code"] = json!(exit_code);
            }
            event(
                "tool.completed",
                &item_id,
                data,
                Some(notification.completed_at_ms),
            )
        }
        "thread/tokenUsage/updated" => {
            let notification: NativeThreadTokenUsageUpdatedNotification =
                serde_json::from_value(params.clone())
                    .map_err(|_| malformed("Codex Task token-usage notification was malformed"))?;
            if !exact(&notification.thread_id, &notification.turn_id) {
                return Ok(None);
            }
            // A later cumulative total cannot recover a missing first-call baseline.
            let changed = !state.usage_incomplete
                && observe_turn_usage(&mut state.turn_usage, &notification.token_usage);
            if state.terminal
                && changed
                && let Some(usage) = state
                    .turn_usage
                    .as_ref()
                    .and_then(TurnUsageSnapshots::expenditure)
            {
                let digest = crate::discovery::fingerprint(json!({"usage": usage}))?;
                return event(
                    "turn.usage",
                    &digest,
                    json!({"turn_id": expected_turn, "usage": usage}),
                    None,
                );
            }
            let mut context = ContextWindowTracker::default();
            let Some(usage) = session_usage_from_token_usage(
                &notification.token_usage,
                None,
                &mut context,
                expected_turn,
            ) else {
                return Ok(None);
            };
            let digest = digest()?;
            event(
                "session.usage",
                &format!("usage-{digest}"),
                json!({"usage": usage, "boundary_turn_id": expected_turn}),
                None,
            )
        }
        "error" => {
            let notification: NativeErrorNotification = serde_json::from_value(params.clone())
                .map_err(|_| malformed("Codex Task error notification was malformed"))?;
            let (Some(thread_id), Some(turn_id), Some(error)) = (
                notification.thread_id.as_deref(),
                notification.turn_id.as_deref(),
                notification.error.as_ref(),
            ) else {
                return Ok(None);
            };
            if !exact(thread_id, turn_id) {
                return Ok(None);
            }
            let provider_kind = error
                .provider_restriction()
                .map(|restriction| restriction.kind);
            let notice = NativeNotice {
                turn_id: expected_turn.to_owned(),
                kind: native_error_notice_kind(error, notification.will_retry == Some(true)),
                provider_kind,
                // Native prose is deliberately not retained by the Task path.
                message: None,
                truncated: false,
            };
            let digest = digest()?;
            event(
                "turn.notice",
                &format!("error-{digest}"),
                serde_json::to_value(notice).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex Task native notice could not be encoded",
                    )
                })?,
                None,
            )
        }
        _ => Ok(None),
    }
}

fn is_advisory_notification(method: &str) -> bool {
    matches!(
        method,
        "thread/status/changed"
            | "thread/readState/changed"
            | "skills/changed"
            | "turn/diff/updated"
            | "mcpServer/startupStatus/updated"
            | "item/commandExecution/terminalInteraction"
            | "model/safetyBuffering/updated"
    )
}

fn known_notification(method: &str) -> bool {
    matches!(
        method,
        "turn/started"
            | "turn/completed"
            | "item/started"
            | "item/completed"
            | "serverRequest/resolved"
            | "thread/started"
            | "thread/tokenUsage/updated"
            | "error"
            | "mcpServer/startupStatus/updated"
            | "turn/diff/updated"
            | "turn/plan/updated"
            | "item/mcpToolCall/progress"
            | "item/commandExecution/terminalInteraction"
            | "item/fileChange/patchUpdated"
    )
}

fn has_non_user_items(items: &[NativeThreadItem]) -> bool {
    items
        .iter()
        .any(|item| !matches!(item, NativeThreadItem::UserMessage))
}

async fn run(
    mut frames: NativeFrameReceiver<NativeFrame>,
    mut stream: watch::Receiver<StreamState>,
    mut processor: EventProcessor,
    mut controls: mpsc::Receiver<Control>,
    status_tx: watch::Sender<EventStatus>,
) {
    let publisher = processor
        .sink
        .agent_fact_publisher(EVENT_DEADLINE)
        .map(tokio::spawn);
    let mut publisher = std::pin::pin!(async {
        match publisher {
            Some(run) => run.await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Codex Agent source publisher task failed",
                )
            })?,
            None => std::future::pending().await,
        }
    });
    let mut publishing = true;
    let mut publication = processor.sink.agent_progress();
    let mut watching_publication = true;
    let mut input_failure_reported = false;
    let mut restart = None::<(RestartReadback, oneshot::Sender<Result<()>>)>;
    loop {
        let accept_frames = processor.accept_frames;
        tokio::select! {
            changed = async {
                match publication.as_mut() {
                    Some(publication) => publication.changed().await,
                    None => std::future::pending().await,
                }
            }, if watching_publication => {
                watching_publication = changed;
            }
            result = &mut publisher, if publishing => {
                publishing = false;
                processor.writes_blocked = true;
                processor.status.source_unknown = true;
                processor.status.batch_unknown = result.as_ref().err().is_none_or(|error| {
                    error.failure_where.as_deref() != Some("plugin.events.put")
                });
                processor.status.failure.get_or_insert_with(|| {
                    result.err().map_or_else(|| "Codex Agent source publisher stopped".to_owned(), |error| error.message.to_string())
                });
            }
            changed = stream.changed(), if accept_frames => {
                let current = match changed {
                    Ok(()) => *stream.borrow_and_update(),
                    Err(_) => StreamState::Closed,
                };
                processor.handle_stream_state(current).await;
            }
            control = controls.recv() => {
                match control {
                    Some(Control::BeginRestart { readback, reply }) => {
                        if restart.as_ref().is_some_and(|(_, pending)| !pending.is_closed()) {
                            let _ = reply.send(Err(Error::new(
                                ErrorCode::NativeNotDispatched,
                                "Codex idle restart is already being prepared",
                            )));
                        } else {
                            restart = Some((readback, reply));
                        }
                    }
                    Some(Control::ReplaceTransport { native, frames: replacement, stream: replacement_stream, reply }) => {
                        let result = if processor.stop_drain.is_drained() {
                            processor.require_idle_restart()
                        } else {
                            Err(Error::new(ErrorCode::Unknown, "Codex old event stream has not drained"))
                        };
                        if result.is_ok() {
                            frames = replacement;
                            stream = replacement_stream;
                            processor.native = native;
                            processor.stop_drain = StopDrain::default();
                            processor.restart_readback = None;
                            processor.accept_frames = true;
                            processor.status.network_permission_revoked = false;
                            processor.resolved_transport_ids.clear();
                            processor.resolved_transport_order.clear();
                            processor.status.native_drained = false;
                            let _ = status_tx.send(processor.status.clone());
                        }
                        let _ = reply.send(result);
                    }
                    Some(control) => {
                        if !processor.handle_control(control).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
            Some(readback) = processor.child_readbacks.join_next(), if !processor.child_readbacks.is_empty() => {
                processor.apply_child_readback(readback).await;
            }
            frame = frames.recv(), if accept_frames => {
                if frame.is_none() {
                    let current = *stream.borrow_and_update();
                    processor.handle_stream_state(current).await;
                }
                processor.handle_frame(frame).await;
            }
        }
        if let Some(progress) = publication.as_ref() {
            let acknowledged = |frame| progress.settled(frame).is_some_and(|result| result.is_ok());
            if processor.latest_retained.is_some_and(acknowledged) {
                processor.latest_retained = None;
                processor.status.source_publication_pending = false;
            }
            if processor
                .pending_terminal
                .as_ref()
                .is_some_and(|(frame, _, _)| acknowledged(*frame))
                && let Some((_, terminal, permission_revoked)) = processor.pending_terminal.take()
            {
                processor.status.last_turn = Some(terminal);
                processor.status.network_permission_revoked |= permission_revoked;
            }
        }
        if frames.is_empty() {
            // Give any already queued spawn announcements first claim on the
            // early frames, then resolve remaining ancestry by native readback.
            processor.reconcile_unannounced_children(&frames);
            processor
                .report_gap_if_queue_empty(
                    frames.is_empty() && processor.child_readbacks.is_empty(),
                )
                .await;
        }
        if let Some((readback, reply)) = restart.take()
            && !reply.is_closed()
        {
            match processor.qualify_restart_items(&frames).await {
                Ok(false) => restart = Some((readback, reply)),
                Ok(true) => {
                    if reply.send(Ok(())).is_ok() {
                        processor.restart_readback = Some(readback);
                    }
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        // Full gaps close the Store gate when committed. A batch failure can
        // latch input locally without such a gap. Report that before exposing
        // the latch to the command actor.
        if processor.status.failure.is_some()
            && (!processor.gap_reported || processor.status.batch_unknown)
            && !input_failure_reported
        {
            input_failure_reported = true;
            let request = json!({
                "credential": processor.credential,
                "agent_id": processor.agent_id,
                "generation": processor.generation,
                "source": "stream",
                "health": "error",
            });
            let _ = processor
                .host
                .call("source.health", request, Instant::now() + EVENT_DEADLINE)
                .await;
        }
        processor.status.native_drained = processor.stop_drain.is_drained();
        let _ = status_tx.send(processor.status.clone());
    }
}

/// One classification of a failed native terminal for live completion, the
/// Task fact and readback. A policy refusal is its own origin, never an outage.
pub(crate) fn failed_turn_origin(
    error: Option<&NativeTurnError>,
    provider_response_withheld: bool,
) -> (eliot_core::FailureOrigin, &'static str) {
    use eliot_core::FailureOrigin;
    if provider_response_withheld {
        return (
            FailureOrigin::Provider,
            "Codex final failed turn error matches the provider hardware-key response-withheld message",
        );
    }
    let origin = error.map_or(FailureOrigin::Unknown, NativeTurnError::failure_origin);
    let evidence = match origin {
        FailureOrigin::ProviderPolicy => "CodexErrorInfo reports cyberPolicy",
        FailureOrigin::Provider => {
            "CodexErrorInfo reports structured upstream rate, quota, auth, model or HTTP failure"
        }
        FailureOrigin::Harness => "native turn error without a structured upstream signal",
        _ => "native failed terminal omitted its error classification",
    };
    (origin, evidence)
}

/// Retain the native refusal reason as a diagnostic, separate from route restrictions.
pub(crate) fn attach_native_error(
    data: &mut Value,
    error: Option<&NativeTurnError>,
    policy: &SecretPolicy,
) {
    let Some(error) = error else { return };
    let code = if error.is_cyber_policy_refusal() {
        Some(eliot_core::CYBER_POLICY_REFUSAL)
    } else {
        error
            .ambiguous_response_429()
            .then_some(eliot_core::CODEX_AMBIGUOUS_RESPONSE_429)
    };
    eliot_plugin::session::attach_native_error_with_code(data, Some(&error.message), code, policy);
}

fn native_error_notice_kind(error: &NativeTurnError, will_retry: bool) -> NativeNoticeKind {
    if !will_retry {
        return NativeNoticeKind::Error;
    }
    let reconnecting = error
        .codex_error_info
        .as_ref()
        .and_then(Value::as_object)
        .filter(|variants| variants.len() == 1)
        .is_some_and(|variants| {
            variants.keys().any(|variant| {
                matches!(
                    variant.as_str(),
                    "httpConnectionFailed"
                        | "responseStreamConnectionFailed"
                        | "responseStreamDisconnected"
                )
            })
        });
    if reconnecting {
        NativeNoticeKind::Reconnecting
    } else {
        NativeNoticeKind::Retrying
    }
}

fn native_notice_data(
    turn_id: &str,
    kind: NativeNoticeKind,
    error: &NativeTurnError,
    policy: &SecretPolicy,
) -> Result<Value> {
    let mut data = json!({});
    shared_attach_native_error(&mut data, Some(&error.message), policy);
    let native_error = &data["native_error"];
    serde_json::to_value(NativeNotice {
        turn_id: turn_id.to_owned(),
        kind,
        provider_kind: error
            .provider_restriction()
            .map(|restriction| restriction.kind),
        message: native_error["message"]
            .as_str()
            .filter(|message| !message.trim().is_empty())
            .map(str::to_owned),
        truncated: native_error["truncated"].as_bool().unwrap_or(false),
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Codex native notice could not be encoded",
        )
    })
}

/// Turn-start baseline from the first observed update: cumulative `total`
/// minus that update's per-response `last`, per counter. A counter is
/// baselined only when both snapshots supply a nonnegative value with the
/// total ahead; otherwise that counter stays unprovable (null), never
/// derived.
fn usage_baseline(
    total: &NativeTokenUsageDelta,
    last: &NativeTokenUsageDelta,
) -> NativeTokenUsageDelta {
    let base = |total: Option<i64>, last: Option<i64>| match (total, last) {
        (Some(total), Some(last)) if total >= 0 && last >= 0 && total >= last => Some(total - last),
        _ => None,
    };
    NativeTokenUsageDelta {
        input_tokens: base(total.input_tokens, last.input_tokens),
        cached_input_tokens: base(total.cached_input_tokens, last.cached_input_tokens),
        output_tokens: base(total.output_tokens, last.output_tokens),
        reasoning_output_tokens: base(total.reasoning_output_tokens, last.reasoning_output_tokens),
        total_tokens: base(total.total_tokens, last.total_tokens),
        cache_write_input_tokens: base(
            total.cache_write_input_tokens,
            last.cache_write_input_tokens,
        ),
    }
}

/// Turn expenditure as latest-minus-baseline per counter. A counter
/// projects only when both snapshots supply it and the latest is still ahead
/// (a backward snapshot stays null, never negative); otherwise that counter
/// is unprovable. Raw `last` deltas are never summed, so a repeated
/// notification cannot inflate the count.
fn turn_expenditure(
    baseline: &NativeTokenUsageDelta,
    latest: &NativeTokenUsageDelta,
) -> Option<TurnUsage> {
    let diff = |latest: Option<i64>, baseline: Option<i64>| match (latest, baseline) {
        (Some(latest), Some(baseline)) if latest >= 0 && baseline >= 0 && latest >= baseline => {
            Some(latest - baseline)
        }
        _ => None,
    };
    turn_usage_from_delta(&NativeTokenUsageDelta {
        input_tokens: diff(latest.input_tokens, baseline.input_tokens),
        cached_input_tokens: diff(latest.cached_input_tokens, baseline.cached_input_tokens),
        output_tokens: diff(latest.output_tokens, baseline.output_tokens),
        reasoning_output_tokens: diff(
            latest.reasoning_output_tokens,
            baseline.reasoning_output_tokens,
        ),
        total_tokens: diff(latest.total_tokens, baseline.total_tokens),
        cache_write_input_tokens: diff(
            latest.cache_write_input_tokens,
            baseline.cache_write_input_tokens,
        ),
    })
}

/// Map one per-turn expenditure delta to `TurnUsage` at `turn` scope. Only
/// genuinely supplied nonnegative counters are mapped; missing values stay
/// null (never zero), and a delta with no usable counter yields no usage at
/// all. `modelContextWindow` capacity never enters this mapping.
fn turn_usage_from_delta(delta: &NativeTokenUsageDelta) -> Option<TurnUsage> {
    TurnUsage::from_native(
        "turn",
        TurnUsage {
            input_tokens: delta.input_tokens,
            output_tokens: delta.output_tokens,
            reasoning_tokens: delta.reasoning_output_tokens,
            cache_read_tokens: delta.cached_input_tokens,
            cache_write_tokens: delta.cache_write_input_tokens,
            total_tokens: delta.total_tokens,
            ..TurnUsage::default()
        },
    )
}

/// Merge one `thread/tokenUsage/updated` body into the retained session
/// snapshot: the cumulative per-thread `total` replaces the retained
/// cumulative counters (input/output/cache only, never a derived total),
/// The latest response can use an earlier window for the same model or turn.
fn session_usage_from_token_usage(
    token_usage: &NativeThreadTokenUsage,
    previous: Option<&SessionUsage>,
    context: &mut ContextWindowTracker,
    turn_id: &str,
) -> Option<SessionUsage> {
    let counter = |value: Option<i64>| value.filter(|value| *value >= 0);
    let mut merged = previous.cloned().unwrap_or_default();
    let mut changed = false;
    let last = &token_usage.last;
    let has_response = last.has_response_counters();
    if has_response && let Some(total) = &token_usage.total {
        let totals = SessionTokenTotals {
            input_tokens: counter(total.input_tokens),
            output_tokens: counter(total.output_tokens),
            cache_read_tokens: counter(total.cached_input_tokens),
            cache_write_tokens: counter(total.cache_write_input_tokens),
        };
        if (totals.input_tokens.is_some()
            || totals.output_tokens.is_some()
            || totals.cache_read_tokens.is_some()
            || totals.cache_write_tokens.is_some())
            && merged.cumulative_tokens.as_ref() != Some(&totals)
        {
            merged.cumulative_tokens = Some(totals);
            changed = true;
        }
    }
    changed |= context.observe(
        &mut merged,
        turn_id,
        has_response,
        last.total_tokens,
        token_usage.model_context_window,
    );
    if !changed {
        return None;
    }
    merged.source = Some("codex:thread/tokenUsage/updated".to_owned());
    merged.observed_at = None;
    Some(merged)
}

fn validate_thread_and_turn(status: &EventStatus, thread_id: &str, turn_id: &str) -> Result<()> {
    if status.thread_id.as_deref() != Some(thread_id) || turn_id.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex notification did not belong to the owned native thread",
        ));
    }
    Ok(())
}

/// Shared native event identity with the Codex prefix, kept under the
/// local path for this processor's call sites.
fn event_id(thread_id: &str, turn_id: &str, item_id: &str, kind: &str) -> Result<String> {
    shared_event_id(thread_id, turn_id, item_id, kind, "codex", "Codex")
}

fn request_event_id(request_id: &str, kind: &str) -> Result<String> {
    let prefix = match kind {
        "request.opened" => "codex-o:",
        "request.resolved" => "codex-r:",
        "request.closed" => "codex-c:",
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex request event kind is unsupported",
            ));
        }
    };
    let identity = request_id
        .strip_prefix("codex-request:")
        .filter(|identity| !identity.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Codex native request id omitted its normalized prefix",
            )
        })?;
    let native_id = format!("{prefix}{identity}");
    if native_id.len() > MAX_COMMAND_ID_BYTES {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex native request event identity exceeded its bound",
        ));
    }
    Ok(native_id)
}

fn transport_key(id: &Value) -> Result<String> {
    serde_json::to_string(id).map_err(|_| {
        Error::new(
            ErrorCode::NativeProtocol,
            "Codex transport request id is invalid",
        )
    })
}

fn tool_item(item: &Value) -> Option<(String, String, Option<String>)> {
    let item_type = item.get("type")?.as_str()?;
    if !is_tool_type(item_type) {
        return None;
    }
    let item_id = item
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())?
        .to_owned();
    let status = item
        .get("status")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    Some((item_id, item_type.to_owned(), status))
}

/// The command a `commandExecution` item runs, as Codex parsed it
/// (`commandActions[].command`, one per line, without the shell wrapper),
/// else its raw `command` string; `None` for other items or a blank one.
fn command_text(item: &Value) -> Option<String> {
    if item.get("type").and_then(Value::as_str) != Some("commandExecution") {
        return None;
    }
    let parsed: Vec<&str> = item
        .get("commandActions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|action| action.get("command").and_then(Value::as_str))
        .map(str::trim)
        .filter(|command| !command.is_empty())
        .collect();
    let text = if parsed.is_empty() {
        item.get("command")
            .and_then(Value::as_str)?
            .trim()
            .to_owned()
    } else {
        parsed.join("\n")
    };
    (!text.is_empty()).then_some(text)
}

/// Recognize only one simple switch parsed by Codex from its native
/// `commandActions`. The raw shell wrapper is deliberately not interpreted.
fn simple_git_switch_branch(item: &Value) -> Option<String> {
    if item.get("type").and_then(Value::as_str) != Some("commandExecution") {
        return None;
    }
    let commands: Vec<&str> = item
        .get("commandActions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|action| action.get("command").and_then(Value::as_str))
        .map(str::trim)
        .filter(|command| !command.is_empty())
        .collect();
    if commands.len() == 1
        && let Some(branch) = parse_simple_git_switch(commands[0])
    {
        return Some(branch);
    }
    let raw = item.get("command")?.as_str()?.trim();
    // The native raw form is accepted only as a direct argv-like command;
    // shell wrappers, quoting, chaining and redirection are not interpreted.
    if raw.chars().any(|ch| {
        matches!(
            ch,
            '\'' | '"' | ';' | '&' | '|' | '<' | '>' | '$' | '`' | '(' | ')'
        )
    }) {
        return None;
    }
    parse_simple_git_switch(raw)
}

fn parse_simple_git_switch(command: &str) -> Option<String> {
    let mut words = command.split_ascii_whitespace();
    let executable = words.next()?;
    if !matches!(executable, "git" | "git.exe") || words.next()? != "switch" {
        return None;
    }
    let first = words.next()?;
    let branch = if matches!(first, "-c" | "--create" | "--") {
        words.next()?
    } else if !first.starts_with('-') {
        first
    } else {
        return None;
    };
    if words.next().is_some()
        || branch.starts_with('-')
        || eliot_core::api::validate_integration_branch(branch).is_err()
    {
        return None;
    }
    Some(branch.to_owned())
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
struct CodexGitBranchSwitch {
    branch: String,
    cwd: String,
    native_at_ms: i64,
    turn_id: String,
    item_id: String,
}

fn is_tool_type(item_type: &str) -> bool {
    matches!(
        item_type,
        "commandExecution"
            | "fileChange"
            | "functionCallOutput"
            | "mcpToolCall"
            | "dynamicToolCall"
            | "collabAgentToolCall"
            | "webSearch"
            | "sleep"
            | "imageGeneration"
    )
}

fn native_message_phase(item: &Value) -> Option<&'static str> {
    item.get("phase")
        .and_then(Value::as_str)
        .map(|phase| match phase {
            "commentary" => "commentary",
            "final_answer" => "final_answer",
            _ => "other",
        })
}

fn unclassified_native_item(item: &Value) -> Option<(&'static str, &str, bool)> {
    let item_type = item.get("type")?.as_str()?;
    match item_type {
        "agentMessage" => item
            .get("phase")
            .and_then(Value::as_str)
            .filter(|phase| !matches!(*phase, "commentary" | "final_answer"))
            .map(|phase| ("codex.native_rpc.message_phase", phase, false)),
        "commandExecution" => item
            .get("status")
            .and_then(Value::as_str)
            .filter(|status| !matches!(*status, "inProgress" | "completed" | "failed" | "declined"))
            .map(|status| ("codex.native_rpc.command_status", status, true)),
        "fileChange" => {
            if let Some(status) = item.get("status").and_then(Value::as_str).filter(|status| {
                !matches!(*status, "inProgress" | "completed" | "failed" | "declined")
            }) {
                return Some(("codex.native_rpc.patch_status", status, true));
            }
            item.get("changes")
                .and_then(Value::as_array)?
                .iter()
                .find_map(|change| {
                    let change_kind = change.get("kind")?;
                    let tag = change_kind
                        .get("type")
                        .and_then(Value::as_str)
                        .or_else(|| change_kind.as_str())?;
                    (!matches!(tag, "add" | "delete" | "update")).then_some((
                        "codex.native_rpc.patch_change_kind",
                        tag,
                        false,
                    ))
                })
        }
        "userMessage" | "contextCompaction" | "reasoning" => None,
        _ if is_tool_type(item_type) => None,
        _ => Some(("codex.native_rpc.item_type", item_type, false)),
    }
}

/// The tail of a failed tool's output: the whole text is redacted first, then
/// the LAST `MAX_TOOL_ERROR_TAIL_BYTES` at a character boundary, starting at a
/// line boundary when the retained bytes already hold one. A long build keeps
/// the lines that actually fail, not its first banner. `None` when nothing
/// usable remains.
fn failed_output_tail(output: &str, secrets: &[String]) -> Option<String> {
    let safe = SecretPolicy::new(secrets.iter().cloned()).redact_text(output);
    let max = MAX_TOOL_ERROR_TAIL_BYTES;
    let tail = if safe.len() <= max {
        safe.as_str()
    } else {
        let start = safe.floor_char_boundary(safe.len() - max);
        let boundary = safe[start..]
            .find(['\n', '\r'])
            .map(|offset| start + offset + 1)
            .unwrap_or(start);
        &safe[boundary..]
    };
    (!tail.trim().is_empty()).then(|| tail.to_owned())
}

fn raw_turn_status(params: &Value) -> Option<&str> {
    params.pointer("/turn/status").and_then(Value::as_str)
}

fn turn_status(status: &NativeTurnStatus) -> String {
    match status {
        NativeTurnStatus::Completed => "completed".to_owned(),
        NativeTurnStatus::Interrupted => "interrupted".to_owned(),
        NativeTurnStatus::Failed => "failed".to_owned(),
        NativeTurnStatus::InProgress => "inProgress".to_owned(),
        NativeTurnStatus::Other => "other".to_owned(),
    }
}

/// Canonical outcome for the Codex terminal vocabulary
/// (`completed` | `failed` | `interrupted`): decided here at the plugin
/// boundary, with the raw wire status preserved as `native_status`.
fn turn_outcome(status: &NativeTurnStatus) -> &'static str {
    match status {
        NativeTurnStatus::Completed => "success",
        NativeTurnStatus::Failed => "failure",
        NativeTurnStatus::Interrupted => "interrupted",
        // Unreachable: a nonterminal `inProgress` status gaps before settling.
        NativeTurnStatus::InProgress => "unknown",
        NativeTurnStatus::Other => "unknown",
    }
}

fn terminal_provider_restriction(
    status: &EventStatus,
    notification: &NativeTurnCompletedNotification,
) -> Option<ProviderRestriction> {
    if notification.turn.status != NativeTurnStatus::Failed
        || status.thread_id.as_deref() != Some(notification.thread_id.as_str())
        || status.active_turn_id.as_deref() != Some(notification.turn.id.as_str())
        || status.active_command_id.is_none()
    {
        return None;
    }
    notification
        .turn
        .error
        .as_ref()
        .and_then(NativeTurnError::provider_restriction)
}

mod callbacks;
mod lifecycle;
mod permissions;
mod stream;
mod terminal;
mod tools;

use super::hooks::HookToolFacts;
use super::{TaskInput, TaskSource};
use crate::native::types::{InitMcpServer, ResultRecord};
use crate::native::{ClaudeClient, ClaudeFrame};
use eliot_core::{ContextItem, Error, ErrorCode, Result, TurnUsage};
use eliot_plugin::event_actor::{EventActor, StopDrain, StopRequest, wait_for_status};
use eliot_plugin::event_buffer::EarlyEventBuffer;
use eliot_plugin::native_stdio::StreamState;
use eliot_plugin::native_transport::NativeFrameReceiver;
use eliot_plugin::session::EVENT_DEADLINE;
use eliot_plugin::usage::FirstCallUsage;
use eliot_plugin::{CommitSink, PeerClient};
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const CONTROL_QUEUE: usize = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SkillPluginLoad {
    #[default]
    Unverified,
    Loaded,
    Failed,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct EventStatus {
    pub task_input: Option<TaskInput>,
    pub native_drained: bool,
    /// A background notification whose next native init has not been consumed.
    pub background_continuation: bool,
    pub ready: bool,
    pub session_id: Option<String>,
    pub eliot_skill_plugin_load: SkillPluginLoad,
    /// The send bound to the active turn, if any.
    pub active_command_id: Option<String>,
    pub active_turn_id: Option<String>,
    /// The active turn is self-started and no send has bound to it, so it
    /// can take one input and its facts name no command.
    pub native_unbound: bool,
    pub wake_cancel_pending: bool,
    /// Projected from the actor's registration, including after an RPC timeout.
    pub input_pending: bool,
    pub last_turn: Option<TurnFacts>,
    pub failure: Option<String>,
    pub batch_unknown: bool,
    pub source_unknown: bool,
    pub stopped: bool,
    pub last_compaction: Option<String>,
    compact: CompactGate,
}

#[derive(Clone, Debug, Default)]
enum CompactGate {
    #[default]
    Idle,
    Active(ActiveCompact),
    // A late anonymous boundary cannot prove a successor compact.
    Unverified,
}

#[derive(Clone, Copy)]
pub(crate) enum CompactEnd {
    NotDispatched,
    Boundary,
    Unconfirmed,
}

#[derive(Clone, Debug)]
struct ActiveCompact {
    uuid: String,
    boundary: Option<String>,
    terminal: bool,
}

pub(crate) enum CompactionOutcome {
    Boundary(String),
    TerminalWithoutBoundary,
}

impl EventStatus {
    fn compaction_outcome(
        &self,
        uuid: &str,
        previous_boundary: Option<&str>,
    ) -> Result<Option<CompactionOutcome>> {
        let compact = match &self.compact {
            CompactGate::Active(compact) if compact.uuid == uuid => Some(compact),
            _ => None,
        };
        if let Some(boundary) = compact
            .and_then(|compact| compact.boundary.as_ref())
            .filter(|boundary| previous_boundary != Some(boundary.as_str()))
        {
            return Ok(Some(CompactionOutcome::Boundary(boundary.clone())));
        }
        if self.stopped || self.native_drained || self.failure.is_some() || self.source_unknown {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude compaction ended before its boundary was observed",
            ));
        }
        Ok(compact
            .is_some_and(|compact| compact.terminal)
            .then_some(CompactionOutcome::TerminalWithoutBoundary))
    }

    fn accept_compact_result(
        &mut self,
        record: &Value,
        parsed: &ResultRecord,
        compact_inputs: &HashSet<String>,
    ) -> bool {
        let mut named = parsed
            .user_message_uuid
            .iter()
            .chain(&parsed.user_message_uuids)
            .peekable();
        if self.active_turn_id.is_some()
            || record["subtype"] != "success"
            || record["is_error"] != false
            || named.peek().is_none()
            || !named.all(|uuid| compact_inputs.contains(uuid))
        {
            return false;
        }
        // Old exact inputs and duplicate result frames remain accepted;
        // only the owner of the current gate can settle its waiter.
        if is_main_thread(record)
            && let CompactGate::Active(compact) = &mut self.compact
            && parsed.names_input(&compact.uuid)
        {
            compact.terminal = true;
        }
        true
    }

    fn note_compact_boundary(&mut self, native_event_id: &str) {
        self.last_compaction = Some(native_event_id.to_owned());
        if let CompactGate::Active(compact) = &mut self.compact
            && !compact.terminal
        {
            compact.boundary.clone_from(&self.last_compaction);
        }
    }

    fn begin_compact(&mut self, uuid: String) -> Result<()> {
        if uuid.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude compact requires an exact native input id",
            ));
        }
        match self.compact {
            CompactGate::Active(_) => {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Claude compact is already in flight",
                ));
            }
            CompactGate::Unverified => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Previous Claude compaction is unconfirmed; manual compact requires a fresh native session",
                ));
            }
            CompactGate::Idle => {}
        }
        self.compact = CompactGate::Active(ActiveCompact {
            uuid,
            boundary: None,
            terminal: false,
        });
        Ok(())
    }

    fn end_compact(&mut self, uuid: &str, end: CompactEnd) {
        if matches!(&self.compact, CompactGate::Active(compact) if compact.uuid == uuid) {
            self.compact = match end {
                CompactEnd::Unconfirmed => CompactGate::Unverified,
                _ => CompactGate::Idle,
            };
        }
    }

    fn abort_compact(&mut self) {
        if matches!(self.compact, CompactGate::Active(_)) {
            self.compact = CompactGate::Unverified;
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct TurnFacts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    pub turn_id: String,
    /// Universal terminal status (`completed`, `interrupted` or `failed`);
    /// absent while non-terminal or when the native reason maps to no
    /// known outcome.
    pub status: Option<String>,
    /// The native `result.terminal_reason`, redacted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_status: Option<String>,
    pub final_text: Option<String>,
    pub terminal: bool,
    /// The terminal is published before its own `turn.completed` write
    /// resolves (a send racing the terminal must see the finished turn);
    /// true until that write commits or fails, so recovery never races it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub write_pending: bool,
}

pub(crate) struct EventConfig {
    pub task: Option<TaskSource>,
    pub sink: CommitSink,
    pub credential: String,
    pub agent_id: String,
    pub generation: i64,
    pub secrets: Vec<String>,
    pub native: ClaudeClient,
    /// Owned session workspace: hook tool paths are normalized against it.
    pub workspace: PathBuf,
    pub expected_session_id: String,
    pub skill_plugin_dirs: [PathBuf; 2],
}

pub(crate) struct EventHandle {
    actor: EventActor<Control, EventStatus>,
    hook_callback_id: String,
}

/// Outcome of one `ExpectTurn` wait, decided by the exact stream facts.
pub(crate) enum TurnOutcome {
    /// Bound to this exact turn: its own, or the running native turn the
    /// CLI merged the input into.
    Associated(
        String,
        std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>>,
    ),
    Rejected(String),
    Unknown(String),
}

enum Control {
    Ready {
        native_scope: String,
        session_id: String,
        effective: Value,
        native: ClaudeClient,
        reply: oneshot::Sender<Result<()>>,
    },
    ExpectTurn {
        task: Option<TaskInput>,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        registered: oneshot::Sender<Result<()>>,
        outcome: oneshot::Sender<TurnOutcome>,
    },
    CancelTurn {
        turn_id: String,
        reply: oneshot::Sender<()>,
    },
    /// Track one compact-verb input identity. Its lifecycle echo and
    /// terminal are matched in memory like Codex compaction progress:
    /// they start no turn, so the committed boundary stays the only
    /// compaction evidence. At most one compact runs at a time.
    BeginCompact {
        uuid: String,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Release the single-flight compact gate. The identity stays tracked
    /// so a late echo or terminal still matches instead of gapping.
    /// A proven never-written input is withdrawn; ambiguous compaction
    /// fences later compact commands for this native session.
    EndCompact {
        uuid: String,
        end: CompactEnd,
        reply: oneshot::Sender<()>,
    },
    /// Release the single-flight compact gate after host control preempted
    /// the compact verb mid-wait. Tracked identities stay: the input may
    /// have been written, and unassociated echoes are tolerated.
    AbortCompact {
        reply: oneshot::Sender<()>,
    },
    CheckTurn {
        turn_id: String,
        reply: oneshot::Sender<Option<bool>>,
    },
    MarkInterrupted {
        turn_id: String,
    },
    ReplyRequest {
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
        native: ClaudeClient,
        reply: oneshot::Sender<Result<Value>>,
    },
    HookResponseReady {
        request_id: String,
        consumer_id: String,
        result: Result<Vec<ContextItem>>,
    },
    BeginStop {
        reply: oneshot::Sender<Result<()>>,
    },
    EndStop {
        reply: oneshot::Sender<Result<()>>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

struct PendingTurn {
    task: Option<TaskInput>,
    command_id: String,
    turn_id: String,
    overlaps_native: bool,
    context: Vec<ContextItem>,
    outcome: oneshot::Sender<TurnOutcome>,
}

/// One open `can_use_tool` permission, keyed by the CLI's exact native
/// `request_id`. `input` is the original asked value (allow echoes it back
/// verbatim); only the redacted copy is ever committed.
struct PendingNativeRequest {
    turn_id: String,
    tool_name: String,
    tool_use_id: Option<String>,
    input: Value,
    reply_command_id: Option<String>,
    reply_state: NativeReplyState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NativeControlRequestSubtype {
    CanUseTool,
    HookCallback,
    Other,
}

impl NativeControlRequestSubtype {
    fn from_native(value: &str) -> Self {
        match value {
            "can_use_tool" => Self::CanUseTool,
            "hook_callback" => Self::HookCallback,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HookConsumerState {
    Available,
    InFlight,
    Finished,
}

#[derive(Clone, Copy)]
enum HookPoint {
    BeforeTool,
    AfterTool { succeeded: bool },
}

impl HookPoint {
    fn native_event_name(self) -> &'static str {
        match self {
            Self::BeforeTool => "PreToolUse",
            Self::AfterTool { succeeded: true } => "PostToolUse",
            Self::AfterTool { succeeded: false } => "PostToolUseFailure",
        }
    }

    fn event_kind(self) -> &'static str {
        match self {
            Self::BeforeTool => "hook.before_tool",
            Self::AfterTool { .. } => "hook.after_tool",
        }
    }

    fn event_name(self) -> &'static str {
        match self {
            Self::BeforeTool => "before_tool",
            Self::AfterTool { .. } => "after_tool",
        }
    }
}

#[derive(Clone)]
struct ToolUseBinding {
    turn_id: String,
    prompt_id: Option<String>,
    before_hook_state: HookConsumerState,
    before_consumer_id: Option<String>,
    after_hook_state: HookConsumerState,
    after_consumer_id: Option<String>,
    shell_cwd: Option<String>,
    shell_cwd_confirmed: bool,
}

impl ToolUseBinding {
    fn hook_state(&self, hook: HookPoint) -> HookConsumerState {
        match hook {
            HookPoint::BeforeTool => self.before_hook_state,
            HookPoint::AfterTool { .. } => self.after_hook_state,
        }
    }

    fn is_active_consumer(&self, hook: HookPoint, consumer_id: &str) -> bool {
        let active = match hook {
            HookPoint::BeforeTool => self.before_consumer_id.as_deref(),
            HookPoint::AfterTool { .. } => self.after_consumer_id.as_deref(),
        };
        active == Some(consumer_id)
    }

    fn start_hook(&mut self, hook: HookPoint, consumer_id: String) {
        match hook {
            HookPoint::BeforeTool => {
                self.before_hook_state = HookConsumerState::InFlight;
                self.before_consumer_id = Some(consumer_id);
            }
            HookPoint::AfterTool { .. } => {
                self.after_hook_state = HookConsumerState::InFlight;
                self.after_consumer_id = Some(consumer_id);
            }
        }
    }

    fn finish_hook(&mut self, hook: HookPoint, consumer_id: &str) {
        if !self.is_active_consumer(hook, consumer_id) {
            return;
        }
        match hook {
            HookPoint::BeforeTool => {
                self.before_hook_state = HookConsumerState::Finished;
                self.before_consumer_id = None;
            }
            HookPoint::AfterTool { .. } => {
                self.after_hook_state = HookConsumerState::Finished;
                self.after_consumer_id = None;
            }
        }
    }

    fn finish_available_hook(&mut self, hook: HookPoint) {
        match hook {
            HookPoint::BeforeTool if self.before_hook_state == HookConsumerState::Available => {
                self.before_hook_state = HookConsumerState::Finished;
            }
            HookPoint::AfterTool { .. }
                if self.after_hook_state == HookConsumerState::Available =>
            {
                self.after_hook_state = HookConsumerState::Finished;
            }
            _ => {}
        }
    }
}

struct PendingHookCallback {
    generation: i64,
    hook: HookPoint,
    turn_id: String,
    tool_use_id: String,
    consumer_id: String,
    tool: HookToolFacts,
    deadline: Instant,
    native: ClaudeClient,
    task: JoinHandle<()>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NativeReplyState {
    Available,
    Writing,
    Unknown,
}

struct PendingRateLimitEvent {
    session_id: String,
    turn_id: String,
    retry_after: Option<i64>,
}

struct EventProcessor {
    task: Option<TaskSource>,
    host: PeerClient,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
    preview: eliot_plugin::turn_preview::PreviewSender,
    preview_message: Option<(String, String)>,
    sink: CommitSink,
    credential: String,
    agent_id: String,
    generation: i64,
    hook_callback_id: String,
    secrets: eliot_core::SecretPolicy,
    workspace: PathBuf,
    expected_session_id: String,
    skill_plugin_dirs: [PathBuf; 2],
    status: EventStatus,
    buffer: EarlyEventBuffer<Value>,
    gap_number: u64,
    pending_turn: Option<PendingTurn>,
    empty_after_tool_hooks: u64,
    interrupted_turn: Option<String>,
    pending_requests: HashMap<String, PendingNativeRequest>,
    cancelled_hook_requests: HashSet<String>,
    tool_use_turns: HashMap<String, ToolUseBinding>,
    tool_use_tracking_fenced: bool,
    /// Native tool names and safe edit paths by invocation id for the exact active turn, taken
    /// from the assistant `tool_use` blocks. The matching `user`
    /// `tool_result` blocks carry no name, so completions read it back here.
    tool_names: HashMap<String, (String, Option<String>)>,
    /// Invocations with a committed `tool.started` in this turn.
    tools_started: HashSet<String>,
    /// Invocations with a committed `tool.completed` in this turn.
    tools_completed: HashSet<String>,
    /// Running `run_in_background` calls and the turn that started each.
    /// Unlike the per-turn sets, these outlive their turn.
    background_tools: HashMap<String, String>,
    /// At most one tool-coverage gap per turn; it does not invalidate the
    /// separately associated native terminal or future input.
    tool_coverage_gap_reported: bool,
    /// Input UUID the active turn must answer before it can end. A native
    /// result that does not name it only ends the merged prefix.
    active_input: Option<String>,
    /// Input merged into the last finished turn, for its late lifecycle.
    last_input: Option<String>,
    /// Exact turn carrying the native manual-compaction boundary.
    manual_compaction_turn: Option<String>,
    /// Compact-verb input identities tracked in memory: their lifecycle
    /// echo and terminal match here instead of starting a turn, so only
    /// the committed boundary evidences compaction. Entries are never
    /// removed after dispatch, so a late echo still matches.
    compact_inputs: HashSet<String>,
    /// A native result ended while the bound input was still queued.
    native_prefix_ended: bool,
    /// Main-loop usage of those earlier native results in this turn.
    prefix_usage: Option<TurnUsage>,
    deny_uncertain: HashSet<String>,
    permission_admission_fenced: bool,
    message_seq: u64,
    unclassified_sequence: u64,
    accept_frames: bool,
    stop_drain: StopDrain,
    writes_blocked: bool,
    gap_reported: bool,
    /// Sticky first record-local fault awaiting its gap (planned-stop drain
    /// must not erase it if the immediate record was blocked).
    pending_fault_gap: Option<String>,
    final_text: Option<String>,
    native_failure: Option<Error>,
    /// Exact assistant error fact retained only through its bound terminal.
    native_provider_restriction: Option<eliot_core::ProviderRestriction>,
    /// Exact SDK rate-limit observation bound to the session and active turn.
    native_rate_limit_event: Option<PendingRateLimitEvent>,
    /// Proven MCP surface from the owned stream's `system`/`init` record
    /// (names plus statuses). Retained on observation and attached to the
    /// next turn terminal so the reducer merges it into the effective set;
    /// absent until the first post-input init arrives.
    init_mcp_servers: Option<Vec<InitMcpServer>>,
    /// Served model and native message ID of the latest main-thread call.
    latest_context_message: Option<(String, String)>,
    first_call_usage: FirstCallUsage,
    closed: bool,
    native: Option<ClaudeClient>,
    status_tx: watch::Sender<EventStatus>,
    control_actor: EventActor<Control, EventStatus>,
    pending_hooks: HashMap<String, PendingHookCallback>,
}

pub(crate) fn spawn(
    frames: NativeFrameReceiver<ClaudeFrame>,
    stream: watch::Receiver<StreamState>,
    host: PeerClient,
    config: EventConfig,
) -> EventHandle {
    let hook_callback_id = ulid::Ulid::generate().to_string();
    let processor_callback_id = hook_callback_id.clone();
    let actor = EventActor::spawn_with_actor(
        CONTROL_QUEUE,
        EventStatus::default(),
        move |control_actor, control_rx, status_tx| async move {
            let processor = EventProcessor::new(
                host,
                config,
                processor_callback_id,
                status_tx.clone(),
                control_actor,
            );
            run(frames, stream, processor, control_rx, status_tx).await;
        },
    );
    EventHandle {
        actor,
        hook_callback_id,
    }
}

impl EventHandle {
    /// Private callback id installed by this session's native initialize.
    pub fn hook_callback_id(&self) -> &str {
        &self.hook_callback_id
    }

    /// Commit readiness only after the SessionStart proof is observed: the
    /// initialize reply and the session_start record race, and readiness
    /// must compare against the observed session, never assume it. The
    /// native client travels with readiness so a permission ask outside the
    /// exact active turn still gets its explicit deny.
    pub async fn ready(
        &mut self,
        native_scope: String,
        session_id: String,
        effective: Value,
        native: ClaudeClient,
    ) -> Result<()> {
        let mut status = self.actor.watch().clone();
        wait_for_status(&mut status, Instant::now() + EVENT_DEADLINE, |view| {
            (view.session_id.is_some() || view.failure.is_some()).then_some(())
        })
        .await
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Claude session proof was not observed before readiness",
            )
        })?;
        self.actor
            .call(|reply| Control::Ready {
                native_scope,
                session_id,
                effective,
                native,
                reply,
            })
            .await?
    }

    /// Register one pending input BEFORE its stdin write, then wait for the
    /// exact `command_lifecycle` association. Registration is synchronous so
    /// an early lifecycle can never miss its waiter.
    pub async fn expect_turn(
        &self,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        task: Option<TaskInput>,
        deadline: Instant,
    ) -> Result<oneshot::Receiver<TurnOutcome>> {
        let mut status = self.actor.watch().clone();
        loop {
            wait_for_status(&mut status, deadline, |view| {
                (!view.wake_cancel_pending || view.failure.is_some() || view.stopped).then_some(())
            })
            .await
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "Claude event task did not become available for input registration",
                )
            })?;
            let (outcome_tx, outcome_rx) = oneshot::channel();
            match self
                .actor
                .call_by(deadline, |registered| Control::ExpectTurn {
                    task: task.clone(),
                    command_id: command_id.clone(),
                    turn_id: turn_id.clone(),
                    context: context.clone(),
                    registered,
                    outcome: outcome_tx,
                })
                .await?
            {
                Ok(()) => return Ok(outcome_rx),
                // The actor did not reserve this input. A wake that started
                // after the watch check can only defer this pre-write step.
                Err(error) if error.code == ErrorCode::WakeCancelPending => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Withdraw a pending turn whose input was proven never dispatched
    /// (rejected), so the session never wedges `busy` behind it. Only the
    /// exact input UUID is cleared; an associated turn is untouched.
    /// The ack is awaited so a following send cannot race the clear.
    pub async fn cancel_turn(&self, turn_id: String) {
        let _ = self
            .actor
            .call(|reply| Control::CancelTurn { turn_id, reply })
            .await;
    }

    /// Track one compact-verb input before its stdin write, so its native
    /// lifecycle echo matches instead of gapping. Single-flight: a second
    /// compact while one owns the gate is refused before any native write.
    pub async fn begin_compact(&self, uuid: String) -> Result<()> {
        self.actor
            .call(|reply| Control::BeginCompact { uuid, reply })
            .await?
    }

    /// Settle the gate before accepting another host command.
    pub async fn end_compact(&self, uuid: String, end: CompactEnd) {
        let _ = self
            .actor
            .call(|reply| Control::EndCompact { uuid, end, reply })
            .await;
    }

    /// Host control preemption keeps a potentially written compact unverified.
    pub async fn abort_compact(&self) {
        let _ = self
            .actor
            .call(|reply| Control::AbortCompact { reply })
            .await;
    }

    /// The exact live turn's interrupt status, or None if the turn ended.
    /// An actor timeout or loss remains an error, never proof of a finished turn.
    pub async fn turn_interrupt_status(&self, turn_id: &str) -> Result<Option<bool>> {
        self.actor
            .call(|reply| Control::CheckTurn {
                turn_id: turn_id.to_owned(),
                reply,
            })
            .await
    }

    pub async fn wait_for_terminal(&self, turn: &str, deadline: Instant) -> bool {
        wait_for_status(&mut self.actor.watch().clone(), deadline, |status| {
            let terminal = status
                .last_turn
                .as_ref()
                .is_some_and(|last| last.turn_id == turn && last.terminal && !last.write_pending);
            (terminal || status.native_drained).then_some(terminal)
        })
        .await
            == Some(true)
    }

    pub async fn mark_interrupted(&self, turn_id: &str) {
        self.actor
            .deliver(Control::MarkInterrupted {
                turn_id: turn_id.to_owned(),
            })
            .await;
    }

    /// Only a qualifying native boundary proves compaction. An accepted
    /// terminal for this exact input ends the wait without proving the effect.
    pub async fn wait_compaction(
        &self,
        uuid: &str,
        previous_boundary: Option<&str>,
    ) -> Result<CompactionOutcome> {
        let mut status = self.actor.watch().clone();
        loop {
            if let Some(outcome) = status
                .borrow()
                .compaction_outcome(uuid, previous_boundary)?
            {
                return Ok(outcome);
            }
            status.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Claude event status stream closed during compaction",
                )
            })?;
        }
    }

    /// Decide one open `can_use_tool` permission. Runs on the event task,
    /// serialized behind queued frames, so a reply racing the terminal sees
    /// the finished turn. Returns the outcome value (`applied`, `rejected`
    /// or `unknown` state); a lost task or expired event-control deadline
    /// surfaces as `Err`.
    pub async fn reply_request(
        &self,
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
        native: ClaudeClient,
    ) -> Result<Value> {
        self.actor
            .call(|reply| Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                native,
                reply,
            })
            .await?
    }

    pub async fn begin_stop(&self) -> Result<()> {
        self.send(|reply| Control::BeginStop { reply }).await
    }

    pub async fn end_stop(&self) -> Result<()> {
        self.send(|reply| Control::EndStop { reply }).await
    }

    pub async fn close(&self) -> Result<()> {
        self.actor.call(|reply| Control::Close { reply }).await
    }

    pub async fn drain_native(&self) -> Result<()> {
        eliot_plugin::native_lifecycle::wait_for_native_tail(self.actor.watch(), |s| {
            s.native_drained
        })
        .await
    }

    pub fn status(&self) -> EventStatus {
        let mut status = self.actor.watch().borrow().clone();
        if self.actor.is_closed() && status.failure.is_none() {
            status.failure = Some("Claude event task is unavailable".to_owned());
        }
        status
    }

    async fn send(
        &self,
        control: impl FnOnce(oneshot::Sender<Result<()>>) -> Control,
    ) -> Result<()> {
        self.actor.call(control).await?
    }
}

async fn run(
    mut frames: NativeFrameReceiver<ClaudeFrame>,
    mut stream: watch::Receiver<StreamState>,
    mut processor: EventProcessor,
    mut control: mpsc::Receiver<Control>,
    status: watch::Sender<EventStatus>,
) {
    // Once the native reader ends, its channel stays closed and its stream
    // watch stays dropped: both branches would resolve immediately forever
    // and (biased first) starve every control. Disable them after the drain
    // so `EndStop`/`Close` are still served. This is separate from
    // `accept_frames`, which only diverts trailing records into the buffer.
    let mut frames_open = true;
    let mut stream_open = true;
    let mut publication = processor.sink.start_agent_publication(EVENT_DEADLINE);
    loop {
        // Frames win over controls: a queued terminal settles before any
        // `CheckTurn` behind it is answered.
        tokio::select! {
            biased;
            error = async {
                match publication.as_mut() {
                    Some(state) => eliot_plugin::peer::AgentPublicationState::wait_for_failure(state).await,
                    None => std::future::pending().await,
                }
            } => {
                publication = None;
                processor.writes_blocked = true;
                processor.status.source_unknown = true;
                processor.status.batch_unknown |= error.failure_where.as_deref() != Some("plugin.events.put");
                processor.status.failure.get_or_insert(*error.message);
            }
            frame = frames.recv(), if frames_open => {
                let Some(frame) = frame else {
                    frames_open = false;
                    // Observe the terminal stream state exactly once: an
                    // overflow that landed with the last frame still gaps.
                    let terminal = *stream.borrow_and_update();
                    processor.note_stream_state(terminal).await;
                    processor.note_frames_drained().await;
                    if processor.closed {
                        break;
                    }
                    publish(&processor, &status);
                    continue;
                };
                match frame {
                    ClaudeFrame::Record(record) if processor.accept_frames => {
                        processor.handle_record(record).await;
                    }
                    ClaudeFrame::Record(record) => processor.buffer_record(record),
                    ClaudeFrame::Preview { record, gap } if processor.accept_frames => {
                        processor.preview_record(&record, gap);
                    }
                    ClaudeFrame::Preview { .. } => {}
                }
                if frames.is_empty() {
                    processor.report_pending_fault_gap().await;
                }
            }
            changed = stream.changed(), if frames_open && stream_open => {
                if changed.is_err() {
                    stream_open = false;
                }
                let state: StreamState = *stream.borrow();
                processor.note_stream_state(state).await;
            }
            request = control.recv() => {
                let Some(request) = request else { break };
                if dispatch_control(&mut processor, &status, request).await {
                    break;
                }
            }
        }
        publish(&processor, &status);
    }
    processor.cancel_all_hook_callbacks();
    publish(&processor, &status);
}

fn publish(processor: &EventProcessor, status: &watch::Sender<EventStatus>) {
    let mut current = processor.status.clone();
    current.native_drained = processor.stop_drain.is_drained();
    current.input_pending = processor.pending_turn.is_some();
    let _ = status.send_replace(current);
}

/// Serve one control behind any queued frame. True ends the run loop.
async fn dispatch_control(
    processor: &mut EventProcessor,
    status: &watch::Sender<EventStatus>,
    request: Control,
) -> bool {
    match request {
        Control::Ready {
            native_scope,
            session_id,
            effective,
            native,
            reply,
        } => {
            let result = processor
                .ready(native_scope, session_id, effective, native)
                .await;
            publish(processor, status);
            let _ = reply.send(result);
        }
        Control::ExpectTurn {
            task,
            command_id,
            turn_id,
            context,
            registered,
            outcome,
        } => {
            let result = processor.register_turn(command_id, turn_id, context, task, outcome);
            publish(processor, status);
            let _ = registered.send(result);
        }
        Control::CancelTurn { turn_id, reply } => {
            processor.cancel_turn(&turn_id);
            publish(processor, status);
            let _ = reply.send(());
        }
        Control::BeginCompact { uuid, reply } => {
            let result = processor.begin_compact(uuid);
            publish(processor, status);
            let _ = reply.send(result);
        }
        Control::EndCompact { uuid, end, reply } => {
            processor.end_compact(&uuid, end);
            publish(processor, status);
            let _ = reply.send(());
        }
        Control::AbortCompact { reply } => {
            processor.status.abort_compact();
            publish(processor, status);
            let _ = reply.send(());
        }
        Control::CheckTurn { turn_id, reply } => {
            let live = processor.status.active_turn_id.as_deref() == Some(turn_id.as_str())
                && processor.status.failure.is_none()
                && !processor.status.stopped;
            let _ = reply.send(
                live.then(|| processor.interrupted_turn.as_deref() == Some(turn_id.as_str())),
            );
        }
        Control::MarkInterrupted { turn_id } => {
            if processor.status.active_turn_id.as_deref() == Some(turn_id.as_str()) {
                processor.interrupted_turn = Some(turn_id);
            }
        }
        Control::ReplyRequest {
            command_id,
            request_id,
            turn_id,
            verb,
            args,
            native,
            reply,
        } => {
            let result = processor
                .reply_request(&command_id, &request_id, &turn_id, &verb, &args, &native)
                .await;
            publish(processor, status);
            let _ = reply.send(result);
        }
        Control::HookResponseReady {
            request_id,
            consumer_id,
            result,
        } => {
            if let Err(error) = processor
                .finish_hook_callback(&request_id, &consumer_id, result)
                .await
            {
                processor.status.source_unknown = true;
                if processor.status.failure.is_none() {
                    processor.status.failure = Some(*error.message);
                }
            }
            publish(processor, status);
        }
        Control::BeginStop { reply } => {
            processor.stop_drain.begin();
            processor.accept_frames = false;
            processor.cancel_all_hook_callbacks();
            publish(processor, status);
            let _ = reply.send(Ok(()));
        }
        Control::EndStop { reply } => {
            if let StopRequest::Ready(receipt) = processor.stop_drain.request(
                reply,
                ErrorCode::Unknown,
                "Claude stop settlement is already pending",
            ) {
                let result = processor.finish_stop().await;
                publish(processor, status);
                receipt.finish(result);
            }
        }
        Control::Close { reply } => {
            processor.closed = true;
            processor.cancel_all_hook_callbacks();
            if let Some(pending) = processor.pending_turn.take() {
                processor.settle_pending(
                    pending,
                    TurnOutcome::Unknown(
                        "Claude event task closed before the input association was observed"
                            .to_owned(),
                    ),
                );
            }
            processor.finish_pending_end_stop().await;
            let _ = reply.send(());
            return true;
        }
    }
    false
}

impl EventProcessor {
    fn new(
        host: PeerClient,
        config: EventConfig,
        hook_callback_id: String,
        status_tx: watch::Sender<EventStatus>,
        control_actor: EventActor<Control, EventStatus>,
    ) -> Self {
        let preview = eliot_plugin::turn_preview::PreviewSender::new(
            host.clone(),
            config.credential.clone(),
            config.agent_id.clone(),
            config.generation,
        );
        Self {
            task: config.task,
            host,
            progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
            preview,
            preview_message: None,
            sink: config.sink,
            credential: config.credential,
            agent_id: config.agent_id,
            generation: config.generation,
            hook_callback_id,
            native: Some(config.native),
            secrets: eliot_core::SecretPolicy::new(config.secrets),
            workspace: config.workspace,
            expected_session_id: config.expected_session_id,
            skill_plugin_dirs: config.skill_plugin_dirs,
            status: EventStatus::default(),
            buffer: EarlyEventBuffer::new(),
            gap_number: 0,
            pending_turn: None,
            empty_after_tool_hooks: 0,
            interrupted_turn: None,
            pending_requests: HashMap::new(),
            cancelled_hook_requests: HashSet::new(),
            tool_use_turns: HashMap::new(),
            tool_use_tracking_fenced: false,
            tool_names: HashMap::new(),
            tools_started: HashSet::new(),
            tools_completed: HashSet::new(),
            background_tools: HashMap::new(),
            tool_coverage_gap_reported: false,
            active_input: None,
            last_input: None,
            manual_compaction_turn: None,
            compact_inputs: HashSet::new(),
            native_prefix_ended: false,
            prefix_usage: None,
            deny_uncertain: HashSet::new(),
            permission_admission_fenced: false,
            message_seq: 0,
            unclassified_sequence: 0,
            accept_frames: true,
            stop_drain: StopDrain::default(),
            writes_blocked: false,
            gap_reported: false,
            pending_fault_gap: None,
            final_text: None,
            native_failure: None,
            native_provider_restriction: None,
            native_rate_limit_event: None,
            init_mcp_servers: None,
            latest_context_message: None,
            first_call_usage: FirstCallUsage::default(),
            closed: false,
            status_tx,
            control_actor,
            pending_hooks: HashMap::new(),
        }
    }

    /// Publish the current status immediately, ahead of the run loop's
    /// end-of-iteration publish. Commits await a host round trip; without
    /// this the host can receive a batch, ack it and snapshot before the
    /// status the batch proves is visible.
    fn publish_now(&self) {
        publish(self, &self.status_tx);
    }
}

fn is_main_thread(record: &Value) -> bool {
    let message = record.get("message");
    [
        record.get("parent_tool_use_id"),
        record.get("agent_id"),
        message.and_then(|message| message.get("parent_tool_use_id")),
        message.and_then(|message| message.get("agent_id")),
    ]
    .into_iter()
    .all(|field| field.is_none_or(Value::is_null))
}

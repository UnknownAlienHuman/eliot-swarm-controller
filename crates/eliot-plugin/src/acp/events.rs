use agent_client_protocol_schema::{
    ContentBlock, PromptResponse, SessionUpdate, StopReason, ToolCallStatus, ToolCallUpdate,
    ToolKind,
};
#[path = "requests.rs"]
mod requests;
use eliot_core::ErrorCode;
use requests::PendingNativeRequest;
use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::{
    CommitSink, MAX_EVENT_BYTES, PeerClient,
    native_transport::{
        NativeFrameReceiver, ProcessBirthIdentity, StreamState, process_birth_identity,
    },
    protocol::HookEvent,
    session::{
        EVENT_DEADLINE, StreamSource, attach_final_text, event_id, is_blank_native_text,
        rejected_control, request_event_id, unknown_control,
    },
};
use eliot_core::{Error, Result, SecretPolicy, SessionUsage, SourceHealthUpdate};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, oneshot, watch},
    time::Instant,
};

use super::{
    hooks::{HookCallback, HookInput, HookOutput, HookServer, HookStep},
    native::{
        AcpChannel, AcpFrame, FencedGuard, FencedKind, ToolFiles, prompt_turn_usage,
        session_usage_from_update,
    },
    task::TaskSource,
};

use ulid::Ulid;

pub const FAMILIES: &[&str] = &["session", "turn", "message", "tool", "request"];
pub(crate) type Shared = Arc<Mutex<State>>;

/// Maximum redacted assistant text retained for a final response. If the
/// response grows beyond this suffix buffer, the shared terminal bound marks
/// its bounded value with the truncation marker.
const MAX_TURN_TEXT_BYTES: usize = 256 * 1024;
const MAX_TOOL_ID_BYTES: usize = 96;
const MAX_TOOL_TITLE_BYTES: usize = 2048;
const MAX_BACKGROUND_TOOLS: usize = 64;
const NATIVE_TRIGGER: &str = "PreInvocation";

fn quota_warning_error() -> Value {
    json!({"code":"quota_exhausted", "message":"provider quota exhausted"})
}

/// The native mechanism named in steer acknowledgements.
pub(crate) fn steer_mechanism() -> &'static str {
    super::vendor::settings()
        .steer_mechanism
        .as_deref()
        .unwrap_or("")
}

#[derive(Default)]
struct Tool {
    title: String,
    status: Option<ToolCallStatus>,
    edit: Option<bool>,
    kind: Option<ToolKind>,
    read: bool,
    files: ToolFiles,
    edits: usize,
}

impl Tool {
    fn merge(&mut self, delta: ToolCallUpdate, raw: &Value, policy: &SecretPolicy) {
        let fields = delta.fields;
        if let Some(title) = fields.title.filter(|s| !s.is_empty()) {
            self.title = policy.redact_bounded(&title, MAX_TOOL_TITLE_BYTES);
        }
        if let Some(name) = raw["name"].as_str() {
            self.edit = Some(
                self.edit.unwrap_or(true)
                    && super::vendor::settings()
                        .file_edit_tools
                        .iter()
                        .any(|s| s == name),
            );
            self.read |= matches!(
                name.to_ascii_lowercase().as_str(),
                "read" | "read_file" | "readfile"
            );
        }
        self.kind = fields.kind.or(self.kind);
        self.read |= self.kind == Some(ToolKind::Read);
    }
}

#[derive(Default)]
struct Message {
    text: String,
    tail: Vec<u8>,
    truncated: bool,
}
impl Message {
    // Retain only the safe suffix. A credential can span native chunks.
    fn append(&mut self, policy: &SecretPolicy, chunk: &str, eof: bool) {
        self.tail.extend_from_slice(chunk.as_bytes());
        let (safe, consumed) = policy.redact_prefix(&self.tail, eof);
        self.tail.drain(..consumed);
        self.text.push_str(&String::from_utf8_lossy(&safe));
        if self.text.len() > MAX_TURN_TEXT_BYTES {
            let start = self
                .text
                .ceil_char_boundary(self.text.len() - MAX_TURN_TEXT_BYTES);
            self.text.drain(..start);
            self.truncated = true;
        }
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct TurnFacts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    pub turn_id: String,
    pub status: String,
    /// The raw ACP `stopReason` of the terminal `session/prompt` reply.
    pub native_status: String,
    /// Empty while no bounded reply text is known; never presented as one.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub final_text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_error: Option<Value>,
    /// Why no reply text is presented (native_update_gap or
    /// empty_native_response), the same marker the terminal write carries,
    /// so a recovered terminal keeps it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_text_unavailable: Option<&'static str>,
    pub terminal: bool,
}

enum ManualCompaction {
    Requested,
    Started(String),
    Completed,
    /// A failed marker with its redacted `type: message`, when it named one.
    Failed(Option<String>),
}

fn marker_compaction_error(error: Option<&Value>, policy: &SecretPolicy) -> Option<String> {
    let error = error?;
    let reason = ["type", "message"]
        .into_iter()
        .filter_map(|k| error[k].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(": ");
    (!reason.is_empty()).then(|| policy.redact_text(&reason))
}

#[derive(Default)]
struct Pending {
    /// Absent for a self-started Antigravity run.
    command: Option<String>,
    turn: String,
    opened_at: u64,
    compaction: Option<ManualCompaction>,
    checkpoints: Option<super::vendor::Checkpoints>,
    wait_for_compaction: bool,
    associated: bool,
    cancellation: Option<String>,
    fence: Option<FencedGuard>,
    tools: HashMap<String, Tool>,
    message: Message,
    message_seq: u64,
    usage: bool,
    reply: Option<oneshot::Sender<Result<Value>>>,
}

struct PendingSteer {
    command_id: String,
    turn_id: String,
    text: String,
    reply: oneshot::Sender<Result<Value>>,
}

pub(crate) struct State {
    task_attempt: bool,
    host: PeerClient,
    progress: crate::runtime_progress::RuntimeProgressPulse,
    pub(super) sink: CommitSink,
    task_source: Option<TaskSource>,
    task_association: Option<(String, String)>,
    credential: String,
    agent: String,
    generation: i64,
    policy: SecretPolicy,
    runtime_quota: Option<Box<dyn super::vendor::RuntimeQuota>>,
    quota_model: Option<String>,
    pub conversation: String,
    workspace: String,
    pending: Option<Pending>,

    session_ready: bool,
    background_tools: HashMap<String, String>,
    pub loading: Option<oneshot::Sender<Result<Value>>>,
    output_gap_reported: bool,
    writes_blocked: bool,
    gap_reported: bool,
    gap_number: u64,
    pending_requests: HashMap<String, PendingNativeRequest>,
    pending_steer: Option<PendingSteer>,
    pub failure: Option<String>,
    pub source_unknown: bool,
    pub batch_unknown: bool,
    pub stopping: bool,
    pub stopped: bool,
    pub last_turn: Option<TurnFacts>,
    /// Terminal settlement of the most recent prepared turn:
    /// `(turn_id, status)` where status is the mapped turn status or
    /// `"unknown"`. Interrupt waits on this instead of trusting its own
    /// notification write.
    settlement: watch::Sender<Option<(String, bool)>>,
    /// Latest merged session-scoped snapshot from `usage_update`: context
    /// occupancy/capacity and cumulative session cost. Never turn expenditure.
    pub(super) catalogue: Vec<eliot_core::api::HarnessModelEntry>,
    session_usage: Option<SessionUsage>,
}

impl State {
    pub fn bind_runtime_quota(&mut self, launch: &crate::native_transport::NativeLaunch) {
        self.runtime_quota = super::vendor::vendor()
            .runtime_quota
            .and_then(|reader| reader(launch));
    }

    pub fn observe_quota_model(&mut self, model: &str) {
        self.quota_model = (!model.is_empty()).then(|| model.to_owned());
    }

    async fn attach_quota_evidence(&self, data: &mut Value, hint: Value) {
        data["provider_hint"] = hint;
        // Prose identifies which failures to verify. Only a structured,
        // exhausted window for this session's effective model creates a Hold.
        if let Some(reader) = self.runtime_quota.as_ref()
            && let Some(model) = self.quota_model.as_deref()
            && !self.policy.contains_text(model)
            && let Some(restriction) = reader.confirm_exhaustion(model).await
            && crate::session::attach_provider_restriction(data, restriction, &self.policy)
        {
            data["provider_quota_model"] = json!(model);
            crate::session::attach_failure_origin(
                data,
                super::vendor::vendor().harness,
                eliot_core::FailureOrigin::Provider,
                "the native quota readback confirmed an exhausted quota window for the native model",
                &self.policy,
            );
        }
    }

    pub fn live_turn_for_command(&self, command_id: &str) -> Option<&str> {
        self.pending
            .as_ref()
            .filter(|pending| pending.command.as_deref() == Some(command_id))
            .map(|pending| pending.turn.as_str())
            .or_else(|| {
                self.pending_steer
                    .as_ref()
                    .filter(|pending| pending.command_id == command_id)
                    .map(|pending| pending.turn_id.as_str())
            })
    }

    pub fn latest_terminal_turn_for_command(&self, command_id: &str) -> Option<&str> {
        self.last_turn
            .as_ref()
            .filter(|turn| turn.command_id.as_deref() == Some(command_id) && turn.terminal)
            .map(|turn| turn.turn_id.as_str())
    }

    pub fn new(
        host: PeerClient,
        credential: String,
        params: &eliot_core::AgentStartParams,
        policy: SecretPolicy,
        workspace: String,
    ) -> Self {
        let (settlement, _) = watch::channel(None);
        Self {
            sink: CommitSink::new(host.clone(), credential.clone()),
            task_source: None,
            task_association: None,
            host,
            progress: crate::runtime_progress::RuntimeProgressPulse::default(),
            credential,
            agent: params.agent_id.clone(),
            generation: params.generation,
            task_attempt: params.task_attempt,
            policy,
            runtime_quota: None,
            quota_model: None,
            conversation: String::new(),
            workspace,
            pending: None,

            session_ready: false,
            pending_steer: None,
            background_tools: HashMap::new(),
            loading: None,
            output_gap_reported: false,
            writes_blocked: false,
            gap_reported: false,
            gap_number: 0,
            pending_requests: HashMap::new(),
            failure: None,
            source_unknown: false,
            batch_unknown: false,
            stopping: false,
            stopped: false,
            last_turn: None,
            settlement,
            catalogue: Vec::new(),
            session_usage: None,
        }
    }

    pub(crate) fn bind_task_source(&mut self, source: TaskSource) {
        self.task_source = Some(source);
    }

    pub(crate) fn bind_agent_journal(
        &mut self,
        journal: crate::peer::journal::Journal,
        daemon: watch::Receiver<Option<PeerClient>>,
    ) {
        self.host = self.host.clone().following(daemon.clone());
        self.sink
            .bind_agent_journal(journal, daemon, self.policy.clone());
        self.sink.start_agent_publication(EVENT_DEADLINE);
    }

    pub(crate) fn is_task(&self) -> bool {
        self.task_source.is_some()
    }

    pub(crate) fn task_turn_for_command(&self, op_id: &str) -> Option<&str> {
        self.task_association
            .as_ref()
            .filter(|(command, _)| command == op_id)
            .map(|(_, turn)| turn.as_str())
    }

    pub fn subscribe_settlement(&self) -> watch::Receiver<Option<(String, bool)>> {
        self.settlement.subscribe()
    }

    fn record_settlement(&mut self, turn: String, cancelled: bool) {
        self.output_gap_reported = false;
        self.settlement.send_replace(Some((turn, cancelled)));
    }

    pub async fn bind_conversation(&mut self, conversation: &str) -> Result<()> {
        if conversation.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                format!("{} session id is empty", super::vendor::label()),
            ));
        }
        if self.source_unknown || self.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("{} session identity is unresolved", super::vendor::label()),
            ));
        }
        if !self.conversation.is_empty() && self.conversation != conversation {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "{} session identity changed during startup",
                    super::vendor::label()
                ),
            ));
        }
        self.conversation = conversation.to_owned();
        Ok(())
    }

    pub fn arm_fenced(&mut self, guard: FencedGuard, expected_turn: &str) {
        if let Some(p) = self.pending.as_mut().filter(|p| p.turn == expected_turn) {
            p.fence = Some(guard);
        }
    }

    pub fn active_turn(&self) -> Option<&str> {
        self.pending.as_ref().map(|p| p.turn.as_str())
    }

    fn compacting(&self) -> bool {
        self.pending.as_ref().is_some_and(|p| p.wait_for_compaction)
    }

    pub fn native_run_is(&self, turn_id: &str) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| pending.command.is_none() && pending.turn == turn_id)
    }

    pub(crate) async fn settle_unanswered_cancel(&mut self, turn_id: &str) -> Result<()> {
        self.settle_unconfirmed_native_turn(
            turn_id,
            &format!(
                "{} reported no terminal after session/cancel",
                super::vendor::label()
            ),
        )
        .await
    }

    async fn settle_unconfirmed_native_turn(&mut self, turn_id: &str, detail: &str) -> Result<()> {
        if !self.native_run_is(turn_id) || self.failure.is_some() {
            return Ok(());
        }

        self.close_pending_requests(Some(turn_id)).await?;
        self.close_open_tools_at_terminal(false).await?;
        self.commit(
            "turn.completed",
            turn_id,
            "interrupted",
            json!({
                "turn_id": turn_id,
                "status":"interrupted","outcome": "interrupted",
                "reason": eliot_core::limits::NATIVE_TERMINAL_UNCONFIRMED_REASON,
                "detail": detail,
            }),
        )
        .await?;
        self.reject_pending_steer(&format!(
            "{} native turn has no terminal",
            super::vendor::label()
        ));
        self.record_settlement(turn_id.to_owned(), true);
        self.pending = None;
        Ok(())
    }

    /// True while `turn_id` is the exact prepared turn of `command_id`.
    pub fn pending_is(&self, command_id: &str, turn_id: &str) -> bool {
        self.pending.as_ref().is_some_and(|pending| {
            pending.command.as_deref() == Some(command_id) && pending.turn == turn_id
        })
    }

    /// True while the exact turn's fenced `session/prompt` call awaits its
    /// terminal reply on a healthy stream.
    pub fn prompt_outstanding(&self, command_id: &str, turn_id: &str) -> bool {
        self.pending.as_ref().is_some_and(|p| p.fence.is_some())
            && self.pending_is(command_id, turn_id)
            && self.failure.is_none()
            && !self.source_unknown
            && !self.batch_unknown
            && !self.writes_blocked
    }

    pub fn contains_secret(&self, text: &str) -> bool {
        self.policy.contains_native_secret(text)
    }

    fn writable(&self) -> bool {
        self.session_ready
            && self.loading.is_none()
            && self.failure.is_none()
            && !self.source_unknown
            && !self.batch_unknown
            && !self.writes_blocked
            && !self.stopping
            && !self.stopped
    }

    fn hook_turn_is_live(&self, turn: &str) -> bool {
        self.writable() && self.active_turn() == Some(turn)
    }

    async fn begin_native_run(
        &mut self,
        origin: ProcessBirthIdentity,
        client: &AcpChannel,
    ) -> Result<Option<String>> {
        let turn = format!("{}-{}", super::vendor::vendor().id_prefix, Ulid::generate());
        self.output_gap_reported = false;
        self.pending = Some(Pending {
            command: None,
            turn: turn.clone(),
            opened_at: origin.start_time,
            associated: true,
            ..Default::default()
        });
        let id = event_id(
            &self.conversation,
            &turn,
            "started",
            "turn.started",
            super::vendor::vendor().id_prefix,
            super::vendor::label(),
        )?;
        let cancel = match self
            .source()
            .commit_native_wake(id, &turn, NATIVE_TRIGGER)
            .await
        {
            Ok(cancel) => cancel,
            Err(error) => {
                self.pending = None;
                return Err(error);
            }
        };
        if cancel.is_some() {
            let until = Instant::now() + Duration::from_secs(5);
            if let Err(error) = client
                .notify(
                    "session/cancel",
                    Some(json!({"sessionId": self.conversation})),
                    until,
                )
                .await
            {
                let _ = client
                    .shutdown_input(Instant::now() + Duration::from_secs(5))
                    .await;
                return Err(error);
            }
            self.latch_cancellation(&turn, Some(&turn));
            return Ok(None);
        }
        Ok(Some(turn))
    }

    async fn observe_checkpoints(&mut self, input: &HookInput) -> Result<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(());
        };
        let Some(read) = &mut pending.checkpoints else {
            if let (Some(hooks), Some(path), Some(first)) = (
                &super::vendor::vendor().hooks,
                &input.transcript_path,
                input.initial_num_steps,
            ) {
                pending.checkpoints = (hooks.checkpoints)(path.as_ref(), first);
            }
            return Ok(());
        };
        let steps = read();
        if steps.is_empty() {
            return Ok(());
        }
        let turn = pending.turn.clone();
        let command = pending.command.clone();
        let requested = pending.compaction.take().is_some();
        self.associate().await?;
        for (index, step) in steps.into_iter().enumerate() {
            let manual = requested && index == 0;
            let trigger = if manual { "manual" } else { "auto" };
            let mut data = json!({"turn_id": turn, "trigger": trigger, "step_index": step});
            if let Some(id) = &command {
                data["command_id"] = json!(id);
            }
            self.commit(
                "session.context.compacted",
                &turn,
                &format!("checkpoint-{step}"),
                data,
            )
            .await?;
        }
        Ok(())
    }

    async fn observe_stop(
        &mut self,
        input: &HookInput,
        turn: &str,
        client: &AcpChannel,
    ) -> Result<()> {
        if !self.native_run_is(turn) {
            return Ok(());
        }
        let hooks = super::vendor::vendor().hooks.as_ref().expect("native hook");
        let stop = (hooks.stop)(input, &self.policy);
        // The helper runs on another pipe. Drain stdout up to a read-only
        // reply before completing this commandless run.
        let (write, guard) = client.prepare_fenced(
            "session/list",
            json!({"sessionId": self.conversation}),
            FencedKind::StopBarrier(turn.to_owned(), stop),
        )?;
        self.arm_fenced(guard, turn);
        client
            .dispatch_fenced_write(write, Instant::now() + EVENT_DEADLINE)
            .await?;
        Ok(())
    }
    pub fn arm_steer(
        &mut self,
        command_id: String,
        turn_id: String,
        text: String,
    ) -> Result<oneshot::Receiver<Result<Value>>> {
        if self.pending_steer.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} already has a steer waiting for PreInvocation",
                    super::vendor::label()
                ),
            ));
        }
        if !self.hook_turn_is_live(&turn_id) {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                super::vendor::settings()
                    .steer_turn_refusal
                    .as_deref()
                    .unwrap_or("steer does not match the exact active prompt"),
            ));
        }
        let (reply, receiver) = oneshot::channel();
        self.pending_steer = Some(PendingSteer {
            command_id,
            turn_id,
            text,
            reply,
        });
        Ok(receiver)
    }

    pub fn cancel_pending_steer(&mut self) {
        self.fail_pending_steer(Error::new(
            ErrorCode::Unknown,
            "Stopped before steer was confirmed",
        ));
    }

    fn fail_pending_steer(&mut self, error: Error) {
        if let Some(steer) = self.pending_steer.take() {
            let _ = steer.reply.send(Err(error));
        }
    }

    fn reject_pending_steer(&mut self, reason: &str) {
        if let Some(steer) = self.pending_steer.take() {
            let outcome = json!({
                "state": "rejected",
                "command_id": steer.command_id,
                "generation": self.generation,
                "turn_id": steer.turn_id,
                "mechanism": steer_mechanism(),
                "native_hook": "PreInvocation",
                "reason_code": "stale_turn",
                "reason": reason,
            });
            let _ = steer.reply.send(Ok(outcome));
        }
    }

    /// Register correlation before the native write. The turn id stays local.
    pub fn prepare(
        &mut self,
        command: String,
        turn: String,
        manual_compaction_requested: bool,
        wait_for_compaction: bool,
        opened_at: u64,
    ) -> Result<oneshot::Receiver<Result<Value>>> {
        let refusal = if self.source_unknown || self.failure.is_some() {
            Some("stream is unresolved")
        } else if self.stopping || self.stopped {
            Some("session is stopping")
        } else if self.pending.is_some() {
            Some("has one outstanding input")
        } else {
            None
        };
        if let Some(reason) = refusal {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!("{} {reason}", super::vendor::label()),
            )
            .with_where(super::vendor::site("send.prepare")));
        }
        let (reply, result) = oneshot::channel();
        self.output_gap_reported = false;
        self.pending = Some(Pending {
            command: Some(command),
            turn,
            opened_at,
            compaction: manual_compaction_requested.then_some(ManualCompaction::Requested),
            wait_for_compaction,
            reply: Some(reply),
            ..Default::default()
        });
        Ok(result)
    }

    pub fn withdraw_unwritten(&mut self, command: &str) -> Result<()> {
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.command.as_deref() == Some(command) && !p.associated)
        {
            self.pending = None;
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} emitted a turn despite an unwritten input",
                super::vendor::label()
            ),
        ))
    }

    pub async fn ready(&mut self, scope: &str, effective: Value) -> Result<()> {
        if self.source_unknown || self.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} session state is unresolved before startup",
                    super::vendor::label()
                ),
            ));
        }
        self.commit(
            "session.ready",
            "session",
            "ready",
            json!({
                "native_scope": scope, "native_ref": self.conversation, "effective": effective,
            }),
        )
        .await?;
        self.session_ready = true;
        Ok(())
    }

    /// Bind the prepared input to its turn by committing `turn.started`.
    /// Called only by the ordered native event owner on correlated progress,
    /// a permission ask or the fenced terminal response, never by the writer.
    pub(crate) async fn associate(&mut self) -> Result<()> {
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("{} output has no outstanding input", super::vendor::label()),
            )
        })?;
        if pending.associated || pending.wait_for_compaction {
            return Ok(());
        }
        let turn = pending.turn.clone();
        let mut data = json!({"turn_id": turn});
        if let Some(command) = pending.command.as_deref() {
            data["command_id"] = json!(command);
        }
        let result = self.commit("turn.started", &turn, "started", data).await;
        if result.is_ok() && self.is_task() {
            self.task_association = self
                .pending
                .as_ref()
                .and_then(|pending| pending.command.clone())
                .map(|command| (command, turn));
        }
        if let Some(pending) = self.pending.as_mut() {
            pending.associated = result.is_ok();
            if let Some(reply) = pending.reply.take() {
                let response = result
                    .clone()
                    .map(|()| json!({"state": "applied", "turn_id": pending.turn}));
                // Wait for Store on the SEND reply, not on the native reader.
                let barrier = self.sink.publication_barrier();
                tokio::spawn(async move {
                    let _ = reply.send(match response {
                        Ok(value) => barrier.await.map(|()| value),
                        Err(error) => Err(error),
                    });
                });
            }
        }
        result
    }
    async fn observe(&mut self, frame: AcpFrame, client: &AcpChannel) -> Result<()> {
        if self.failure.is_some() && !matches!(&frame, AcpFrame::ServerRequest { .. }) {
            return Ok(());
        }
        match frame {
            AcpFrame::OversizedUpdate(detail) => {
                let reason = format!(
                    "{} omitted a native update ({})",
                    super::vendor::label(),
                    detail.describe()
                );
                if self.pending.is_some() {
                    self.lose(&reason).await;
                    return Ok(());
                }
                self.record_coverage_gap(&reason, &["session", "message", "tool"])
                    .await
            }
            AcpFrame::StreamFault(fault) => {
                self.lose(&format!(
                    "{} stream contained an invalid frame ({})",
                    super::vendor::label(),
                    fault.describe()
                ))
                .await;
                Ok(())
            }
            AcpFrame::Update(params) => self.update(&params).await,
            AcpFrame::UnclassifiedNotification { method, params } => {
                if self.conversation.is_empty() {
                    return Ok(());
                }
                if let Some(session_id) = params.as_ref().and_then(|params| params.get("sessionId"))
                {
                    let Some(session_id) = session_id.as_str() else {
                        return Err(Error::new(
                            ErrorCode::NativeProtocol,
                            format!(
                                "{} notification session binding was invalid",
                                super::vendor::label()
                            ),
                        ));
                    };
                    self.check_conversation(session_id)?;
                }
                self.record_unclassified("jsonrpc.notification.method", &method)
                    .await
            }
            AcpFrame::LoadResponse(result) => {
                if let Some(reply) = self.loading.take() {
                    let _ = reply.send(result);
                }
                Ok(())
            }
            AcpFrame::StopBarrierResponse(turn, stop, result) => {
                result?;
                if !self.native_run_is(&turn) {
                    return Ok(());
                }
                self.finish_turn(
                    &turn,
                    stop.outcome.terminal_status(),
                    stop.native_status,
                    stop.error.map(|e| json!({"native_error":e})),
                    None,
                )
                .await
            }
            // The fenced terminal reply, consumed in wire order behind
            // every preceding update: it settles the prepared turn only
            // after those updates have been applied.
            AcpFrame::SteerResponse(turn, reply, result) => {
                // Consume in order with the terminal fence. A plain RPC reply
                // can overtake the terminal on the event queue.
                let applied = match result.as_ref().ok().and_then(|v| v["outcome"].as_str()) {
                    Some("injected")
                        if self.active_turn() == Some(&turn)
                            && !self.source_unknown
                            && !self.batch_unknown =>
                    {
                        Some(true)
                    }
                    Some("promptRequired") => Some(false),
                    _ => None,
                };
                let _ = reply.send(applied);
                Ok(())
            }
            AcpFrame::PromptResponse(result, raw_error) => {
                let (value, failure) = match result {
                    Ok(value) => (value, None),
                    Err(error) => {
                        let Some(fields) = raw_error.and_then(|e| self.prompt_failure(e)) else {
                            return Err(error);
                        };
                        (
                            json!(PromptResponse::new(StopReason::Refusal)),
                            Some(fields),
                        )
                    }
                };
                self.settle_prompt(value, failure).await
            }
            AcpFrame::ServerRequest { id, method, params } => match method.as_str() {
                "session/request_permission" | "elicitation/create" => {
                    self.open_request(client, id, params, method == "elicitation/create")
                        .await
                }
                _ => {
                    client
                        .reject_unsupported_request(
                            id,
                            &method,
                            &params,
                            Instant::now() + EVENT_DEADLINE,
                        )
                        .await
                }
            },
        }
    }

    fn check_conversation(&self, conversation: &str) -> Result<()> {
        if conversation == self.conversation {
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::SourceIntegrity,
            format!(
                "{} frame belongs to another conversation",
                super::vendor::label()
            ),
        ))
    }

    async fn update(&mut self, params: &Value) -> Result<()> {
        let invalid = || Error::new(ErrorCode::NativeProtocol, "Invalid ACP session/update");
        let session = params["sessionId"].as_str().ok_or_else(invalid)?;
        let update = &params["update"];
        let kind = update["sessionUpdate"].as_str().ok_or_else(invalid)?;
        if self.conversation.is_empty() {
            // Some agents publish session metadata before session/new returns.
            // Its reply must still name the same session.
            self.bind_conversation(session).await?;
        }
        self.check_conversation(session)?;
        if self.loading.is_some() {
            return Ok(());
        }
        if let Some(ext) = super::vendor::extensions() {
            if (ext.child_update)(update)
                && !matches!(
                    update["sessionUpdate"].as_str(),
                    Some("tool_call" | "tool_call_update")
                )
            {
                // Child tools have vendor-prefixed IDs; never attribute child
                // text, model or session counters to the parent.
                return Ok(());
            }
            if let Some((id, status, error)) = (ext.manual_compaction)(update)
                && let Some(phase) = self.pending.as_mut().and_then(|p| p.compaction.as_mut())
            {
                use ManualCompaction::*;
                *phase = match (&*phase, status) {
                    (Requested, "started") => Started(id.to_owned()),
                    (Started(start), "completed") if start == id => Completed,
                    (Started(start), "failed") if start == id => {
                        Failed(marker_compaction_error(error, &self.policy))
                    }
                    _ => {
                        return Err(Error::new(
                            ErrorCode::Unknown,
                            "ACP compaction marker does not match its start",
                        ));
                    }
                };
                return self.associate().await;
            }
            if update["sessionUpdate"] == "config_option_update"
                && let Ok(options) = serde_json::from_value::<Vec<super::ConfigOption>>(
                    update["configOptions"].clone(),
                )
            {
                self.catalogue = (ext.catalogue)(&options);
            }
            // A compact is not a SEND. No turn exists for messages, tools
            // or notices; cumulative session usage is still meaningful.
            if self.compacting() && update["sessionUpdate"] != "usage_update" {
                return Ok(());
            }
            if let Some(turn) = self.active_turn().map(str::to_owned)
                && let Some(notice) = (ext.notice)(update, &turn, &self.policy)
            {
                self.associate().await?;
                self.commit("turn.notice", &turn, &Ulid::generate().to_string(), notice)
                    .await?;
            }
        }
        if kind == "usage_update" {
            // Some peers report just cost or a partial context observation.
            if self.pending.is_some() && update["used"].is_u64() && update["size"].is_u64() {
                self.associate().await?;
            }
            if let Some(usage) = session_usage_from_update(update, self.session_usage.as_ref()) {
                self.sample_session_usage(usage).await;
            }
            return Ok(());
        }
        let mut wire = update.clone();
        if kind == "agent_message_chunk"
            && wire["content"]["type"].is_null()
            && wire["content"]["text"].is_string()
        {
            wire["content"]["type"] = json!("text");
        }
        let update_kind = match serde_json::from_value::<SessionUpdate>(wire) {
            Ok(update) => update,
            Err(_) if matches!(kind, "tool_call" | "tool_call_update") => {
                let delta = serde_json::from_value(update.clone()).map_err(|_| invalid())?;
                SessionUpdate::ToolCallUpdate(delta)
            }
            Err(_)
                if matches!(
                    kind,
                    "notice"
                        | "compaction_update"
                        | "config_option_update"
                        | "plan"
                        | "session_info_update"
                        | "available_commands_update"
                        | "current_mode_update"
                ) =>
            {
                return Ok(());
            }
            Err(_) => {
                return self
                    .record_unclassified("session.update.sessionUpdate", kind)
                    .await;
            }
        };
        use SessionUpdate::*;
        if let Some(pending) = &self.pending
            && matches!(
                update_kind,
                AgentMessageChunk(_) | AgentThoughtChunk(_) | ToolCall(_) | ToolCallUpdate(_)
            )
            && let Ok(scope) = self
                .task_source
                .as_ref()
                .map(|s| s.event_scope(pending.command.as_deref(), Some(&pending.turn)))
                .transpose()
        {
            self.progress.pulse(
                Some(self.host.clone()),
                &pending.turn,
                &self.credential,
                scope.map(|scope| json!(scope)),
            );
        }
        match update_kind {
            AgentMessageChunk(chunk) => {
                let ContentBlock::Text(text) = chunk.content else {
                    return Ok(());
                };
                if self.pending.is_none() {
                    if text.text.is_empty() {
                        return Ok(());
                    }
                    return self
                        .output_gap("Assistant output outside a prompt", "message")
                        .await;
                }
                self.associate().await?;
                let pending = self.pending.as_mut().expect("associated");
                pending.message.append(&self.policy, &text.text, false);
                if update["_meta"]["eliot/messageComplete"] == true {
                    self.flush_message().await?;
                }
                Ok(())
            }
            AgentThoughtChunk(_) if self.pending.is_some() => self.associate().await,
            ToolCall(call) => self.tool(call.into(), true, update).await,
            ToolCallUpdate(delta) => self.tool(delta, kind == "tool_call", update).await,
            _ => Ok(()),
        }
    }

    fn seed_tool(&mut self, delta: ToolCallUpdate, raw: &Value) {
        let id = delta.tool_call_id.to_string();
        if let Some(p) = &mut self.pending {
            p.tools
                .entry(id)
                .or_default()
                .merge(delta, raw, &self.policy);
        }
    }

    async fn tool(&mut self, delta: ToolCallUpdate, new: bool, raw: &Value) -> Result<()> {
        use ToolCallStatus::*;
        let id = delta.tool_call_id.to_string();
        let next = delta.fields.status;
        if !new && let Some(turn) = self.background_tools.get(&id).cloned() {
            if matches!(next, Some(Completed | Failed)) {
                self.background_tools.remove(&id);
                let item = format!("tool-{id}");
                self.commit("tool.background_ended",&turn,&item,json!({
                    "turn_id":turn,"item_id":item,"native_followup_pending":!self.background_tools.is_empty()
                })).await?;
            }
            return Ok(());
        }
        let known = self
            .pending
            .as_ref()
            .is_some_and(|p| p.tools.contains_key(&id));
        if !known {
            if self.pending.is_some() {
                self.flush_message().await?;
            }
            if !new
                || !self
                    .active_turn()
                    .is_some_and(|turn| self.valid_tool_id(&id, turn))
            {
                return self
                    .output_gap("Tool output outside its prompt", "tool")
                    .await;
            }
        }
        let p = self.pending.as_mut().expect("bound tool");
        let tool = p.tools.entry(id.clone()).or_default();
        tool.merge(delta, raw, &self.policy);
        tool.files.observe(raw);
        let event = match (tool.status, next) {
            (Some(Completed | Failed), _) => None,
            (None, Some(Pending | InProgress)) => Some(("tool.started", "running")),
            (_, Some(Completed)) => Some(("tool.completed", "completed")),
            (_, Some(Failed)) => Some(("tool.completed", "failed")),
            _ => None,
        };
        if event.is_some() {
            tool.status = next;
        }
        let item = format!("tool-{id}");
        let turn = p.turn.clone();
        let mut base = json!({"turn_id":turn,"item_id":item});
        if let Some(command) = &p.command {
            base["command_id"] = json!(command);
        }
        let mut events = Vec::new();
        if let Some((kind, status)) = event {
            let mut data = base.clone();
            data["status"] = json!(status);
            data["tool"] = json!(tool.title);
            if kind == "tool.started" && super::vendor::vendor().background_open_tools {
                data["native_auto_background"] = json!(true);
                data["native_wake_scope"] = json!(eliot_core::NATIVE_WAKE_SCOPE_PROCESS_TREE);
            }
            if status == "completed"
                && tool.read
                && let Some(raw) = &tool.files.read_path
                && let Some(eliot_core::ContextEditPath::Relative { path }) =
                    crate::edit_path::evidence(&self.workspace, raw, &self.policy)
            {
                data["file_reads"] =
                    json!([{"path":path, "complete":tool.files.output && !tool.files.partial}]);
            }
            events.push((kind, item.clone(), data));
        }
        let edited = tool.status == Some(Completed)
            && tool.edit.unwrap_or(tool.kind == Some(ToolKind::Edit));
        if edited {
            for (index, path) in tool.files.paths.iter().enumerate().skip(tool.edits) {
                if let Some(path) = crate::edit_path::evidence(&self.workspace, path, &self.policy)
                {
                    let mut data = base.clone();
                    data["status"] = json!("completed");
                    data["edit_path"] = json!(path);
                    events.push(("tool.file.edited", format!("{item}:edit:{index}"), data));
                }
            }
            tool.edits = tool.files.paths.len();
        }
        let overflow = edited && std::mem::take(&mut tool.files.overflowed);
        if !events.is_empty() {
            self.associate().await?;
        }
        for (kind, key, data) in events {
            self.commit(kind, &turn, &key, data).await?;
        }
        if overflow {
            self.output_gap("Too many file paths in tool output", "tool")
                .await?;
        }
        Ok(())
    }

    fn valid_tool_id(&self, tool_call_id: &str, turn: &str) -> bool {
        !tool_call_id.trim().is_empty()
            && tool_call_id.len() <= MAX_TOOL_ID_BYTES
            && !tool_call_id.chars().any(char::is_control)
            && !self.policy.contains_text(tool_call_id)
            && !self.background_tools.contains_key(tool_call_id)
            && event_id(
                &self.conversation,
                turn,
                &format!("tool-{tool_call_id}"),
                "tool.completed",
                super::vendor::vendor().id_prefix,
                super::vendor::label(),
            )
            .is_ok_and(|id| !self.policy.contains_text(&id))
    }

    async fn close_open_tools_at_terminal(&mut self, completed: bool) -> Result<()> {
        let Some(p) = self.pending.as_mut() else {
            return Ok(());
        };
        let turn = p.turn.clone();
        let command = p.command.clone();
        for (id, tool) in std::mem::take(&mut p.tools) {
            if !matches!(
                tool.status,
                Some(ToolCallStatus::Pending | ToolCallStatus::InProgress)
            ) {
                continue;
            }
            if completed
                && super::vendor::vendor().background_open_tools
                && self.background_tools.len() < MAX_BACKGROUND_TOOLS
            {
                self.background_tools.insert(id, turn.clone());
                continue;
            }
            let item = format!("tool-{id}");
            let mut data =
                json!({"turn_id":turn,"item_id":item,"tool":tool.title,"status":"unknown"});
            if let Some(command) = &command {
                data["command_id"] = json!(command);
            }
            self.commit("tool.completed", &turn, &item, data).await?;
        }
        Ok(())
    }

    async fn sample_session_usage(&mut self, usage: SessionUsage) {
        let turn = self
            .pending
            .as_ref()
            .filter(|p| !p.wait_for_compaction)
            .map(|pending| pending.turn.clone());
        self.session_usage = Some(usage.clone());
        if let Some(p) = self.pending.as_mut() {
            p.usage = turn.is_some();
        }
        if self.is_task() {
            return;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| !pending.associated && !pending.wait_for_compaction)
        {
            // Partial counters cannot acknowledge input. Keep them for this
            // turn's eventual terminal sample.
            return;
        }
        let _ = self
            .source()
            .report_session_usage_sample(usage, turn.as_deref())
            .await;
    }

    async fn commit_turn_session_usage(&mut self, turn: &str) -> Result<()> {
        if !self.pending.as_ref().is_some_and(|p| p.usage) {
            return Ok(());
        }
        let Some(usage) = self.session_usage.clone() else {
            return Ok(());
        };
        self.commit(
            "session.usage",
            turn,
            "terminal",
            json!({"usage": usage, "boundary_turn_id": turn}),
        )
        .await?;
        Ok(())
    }

    async fn flush_message(&mut self) -> Result<()> {
        let p = self.pending.as_mut().expect("active turn");
        let mut message = std::mem::take(&mut p.message);
        message.append(&self.policy, "", true);
        self.commit_assistant_message(&message.text).await
    }
    async fn commit_assistant_message(&mut self, text: &str) -> Result<()> {
        if is_blank_native_text(text) {
            return Ok(());
        }
        let pending = self.pending.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                format!("{} turn is absent", super::vendor::label()),
            )
        })?;
        pending.message_seq += 1;
        let native_id = event_id(
            &self.conversation,
            &pending.turn,
            &format!("assistant:{}", pending.message_seq),
            "message.completed",
            super::vendor::vendor().id_prefix,
            super::vendor::label(),
        )?;
        let mut data = json!({
            "turn_id": pending.turn,
            "text": text,
        });
        if let Some(command) = pending.command.as_deref() {
            data["command_id"] = json!(command);
        }
        self.policy.redact_values(&mut data);
        if let Some(source) = &self.task_source {
            source.retain("message.completed", native_id, data).await?;
        } else {
            self.source().commit_message(native_id, data).await?;
        }
        Ok(())
    }

    fn compact_failure(
        &self,
        marked_failed: bool,
        reason: Option<String>,
        status: &str,
        failure: Option<&Value>,
    ) -> (eliot_core::CompactionFailureStage, String) {
        use eliot_core::CompactionFailureStage::{Lifecycle, NativeEvent, NativeReply};
        let (stage, message) = if let Some(f) = failure {
            let mut msg = f["native_error"]["message"]
                .as_str()
                .unwrap_or("native prompt refused")
                .to_owned();
            if let Some(kind) = f["provider_restriction"]["kind"].as_str() {
                msg.push_str(&format!(" (provider {kind})"));
            }
            (NativeReply, msg)
        } else if marked_failed {
            (
                NativeEvent,
                reason.unwrap_or_else(|| "native compaction failed".into()),
            )
        } else if matches!(status, "failed" | "cancelled") {
            (
                NativeEvent,
                format!("prompt ended {status} without compacting"),
            )
        } else {
            (
                Lifecycle,
                "prompt ended without a compaction marker; nothing was compacted".into(),
            )
        };
        (
            stage,
            self.policy.redact_text(&format!(
                "{} compact failed: {message}",
                super::vendor::label()
            )),
        )
    }

    async fn settle_prompt(&mut self, value: Value, failure: Option<Value>) -> Result<()> {
        let raw = value["stopReason"]
            .as_str()
            .ok_or_else(|| Error::new(ErrorCode::NativeProtocol, "Missing ACP stopReason"))?;
        let (status, native_status) =
            match PromptResponse::deserialize(&value).map(|r| r.stop_reason) {
                Ok(StopReason::EndTurn | StopReason::MaxTokens | StopReason::MaxTurnRequests) => {
                    ("completed", raw)
                }
                Ok(StopReason::Refusal) => ("failed", raw),
                Ok(StopReason::Cancelled) => ("cancelled", raw),
                _ => {
                    self.record_unclassified("session.prompt.stopReason", raw)
                        .await?;
                    ("interrupted", "other")
                }
            };
        if self.compacting() {
            // Store binds turn.started only to SEND. The command owns a
            // session boundary, not a chat turn or any claimed NextInput.
            let pending = self.pending.as_ref().expect("pending compact");
            let turn = pending.turn.clone();
            let command = pending.command.clone();
            let completed = native_status == "end_turn"
                && matches!(pending.compaction, Some(ManualCompaction::Completed));
            // A prompt that ends normally without any compaction marker
            // proves nothing was compacted: the harness answered the
            // prompt instead of compacting. Settle failed so the chat
            // keeps its SEND gate. Only a lost observation stays unknown.
            let unmarked = matches!(pending.compaction, None | Some(ManualCompaction::Requested));
            let (marked_failed, marked_reason) = match &pending.compaction {
                Some(ManualCompaction::Failed(reason)) => (true, reason.clone()),
                _ => (false, None),
            };
            let state = if completed {
                self.commit(
                    "session.context.compacted",
                    &turn,
                    "manual-compact",
                    json!({"command_id": command, "trigger": "manual"}),
                )
                .await?;
                "applied"
            } else if marked_failed
                || matches!(status, "failed" | "cancelled")
                || (status == "completed" && unmarked)
            {
                "failed"
            } else {
                "unknown"
            };
            self.record_settlement(turn.clone(), status == "cancelled");
            if let Some(reply) = self.pending.take().and_then(|p| p.reply) {
                let mut outcome = json!({
                    "state": state, "command_id": command, "turn_id": turn,
                    "compaction": {"completed": completed, "receipt_id": completed.then_some(&turn)}
                });
                if state == "failed" {
                    let (stage, message) = self.compact_failure(
                        marked_failed,
                        marked_reason,
                        status,
                        failure.as_ref(),
                    );
                    outcome["compaction_failure"] =
                        json!(eliot_core::CompactionFailure { stage, message });
                }
                let _ = reply.send(Ok(outcome));
            }
            return Ok(());
        }
        let turn = self
            .active_turn()
            .ok_or_else(|| Error::new(ErrorCode::NativeProtocol, "Prompt without an active turn"))?
            .to_owned();
        self.finish_turn(
            &turn,
            status,
            native_status.to_owned(),
            failure,
            prompt_turn_usage(&value),
        )
        .await
    }

    async fn finish_turn(
        &mut self,
        turn: &str,
        mut status: &str,
        native_status: String,
        failure: Option<Value>,
        usage: Option<eliot_core::TurnUsage>,
    ) -> Result<()> {
        let p = self.pending.as_mut().expect("active turn");
        let command = p.command.clone();
        let native = command.is_none();
        let mut message = std::mem::take(&mut p.message);
        message.append(&self.policy, "", true);
        let text = self.policy.redact_text(&message.text);
        let hint = super::vendor::vendor()
            .text_quota_hint
            .filter(|_| {
                (native || failure.is_none())
                    && !message.truncated
                    && matches!(status, "completed" | "failed")
            })
            .and_then(|hint| hint(&text));
        let quota = hint.is_some();
        if quota {
            status = "failed";
        }
        let unavailable = (status == "completed" && is_blank_native_text(&text))
            .then_some("empty_native_response");
        let compacted = status == "completed"
            && native_status == "end_turn"
            && (matches!(p.compaction, Some(ManualCompaction::Completed))
                || (p.compaction.is_some()
                    && super::vendor::extensions().is_none()
                    && super::vendor::vendor().hooks.is_none()));
        let include_session = p.usage && super::vendor::extensions().is_some();
        let outcome = match status {
            "completed" => "success",
            "failed" => "failure",
            _ => "interrupted",
        };
        let mut data =
            json!({"turn_id":turn,"status":status,"outcome":outcome,"native_status":native_status});
        if let Some(id) = &command {
            data["command_id"] = json!(id);
        }
        if let Some(hint) = hint {
            data["native_error"] = quota_warning_error();
            self.attach_quota_evidence(&mut data, hint).await;
        } else {
            if let Some(Value::Object(fields)) = failure {
                data.as_object_mut().unwrap().extend(fields);
            }
            if status == "failed" && (native || data["native_error"].is_null()) {
                crate::session::attach_failure_origin(
                    &mut data,
                    super::vendor::vendor().harness,
                    eliot_core::FailureOrigin::Harness,
                    if native {
                        "Stop hook reported a failure"
                    } else {
                        "native ACP terminal refusal"
                    },
                    &self.policy,
                );
            }
        }
        // Keep terminal evidence for snapshot even if publication fails.
        self.last_turn = Some(TurnFacts {
            command_id: command.clone(),
            turn_id: turn.to_owned(),
            status: status.into(),
            native_status,
            final_text: String::new(),
            native_error: data.get("native_error").cloned(),
            final_text_unavailable: unavailable,
            terminal: true,
        });
        self.associate().await?;
        if compacted {
            self.commit(
                "session.context.compacted",
                turn,
                "manual-compact",
                json!({"turn_id":turn,"trigger":"manual","command_id":command}),
            )
            .await?;
        }
        self.close_pending_requests(Some(turn)).await?;
        self.close_open_tools_at_terminal(status == "completed")
            .await?;
        if status == "completed" && !self.background_tools.is_empty() {
            data["native_followup_pending"] = json!(true);
        }
        if !quota && !(native && status == "failed") {
            self.commit_assistant_message(&text).await?;
        }
        if let Some(marker) = unavailable {
            data["final_text_unavailable"] = json!(marker);
        }
        if include_session && self.is_task() {
            data["session_usage"] = json!(self.session_usage);
        }
        if let Some(usage) = usage {
            data["usage"] = json!(usage);
        }
        if !quota && (message.truncated || !is_blank_native_text(&text)) {
            attach_final_text(&mut data, &text);
        }
        let final_text = self.commit_turn_completed(turn, data).await?;
        let session_usage = self.commit_turn_session_usage(turn).await;
        self.reject_pending_steer("Turn ended before its next steer point");
        if let Some(last) = &mut self.last_turn {
            last.final_text = final_text;
        }
        self.record_settlement(
            turn.to_owned(),
            status == "cancelled" || (native && status == "interrupted"),
        );
        self.pending = None;
        session_usage
    }
    fn prompt_failure(&self, mut error: Value) -> Option<Value> {
        let code = error["code"].as_i64()?;
        let message = error["message"].as_str()?;
        let vendor = super::vendor::vendor();
        let mut fields = (vendor.prompt_failure)(&error, &self.policy).unwrap_or_else(|| {
            let mut fields = json!({});
            crate::session::attach_failure_origin(
                &mut fields,
                vendor.harness,
                eliot_core::FailureOrigin::Harness,
                "ACP prompt error",
                &self.policy,
            );
            fields
        });
        if fields.get("native_error").is_none() {
            crate::session::attach_native_error_with_code(
                &mut fields,
                Some(message),
                Some(&code.to_string()),
                &self.policy,
            );
        }
        if let Some(data) = error.get_mut("data") {
            self.policy.redact_values(data);
            if !self.policy.contains_payload_secret(data)
                && serde_json::to_vec(data).is_ok_and(|bytes| bytes.len() <= MAX_EVENT_BYTES / 2)
            {
                fields["native_error"]["data"] = data.take();
            } else {
                fields["native_error"]["truncated"] = json!(true);
            }
        }
        Some(fields)
    }

    pub async fn ended(&mut self) -> Result<()> {
        if !self.stopped {
            if self.pending.is_some() {
                self.lose(&format!(
                    "{} stopped with an unresolved input",
                    super::vendor::label()
                ))
                .await;
            }
            self.commit("session.ended", "session", "ended", json!({}))
                .await?;
            self.stopped = true;
        }
        // Process exit never proves the missing native reply.
        Ok(())
    }

    async fn commit_turn_completed(&mut self, turn: &str, mut data: Value) -> Result<String> {
        self.policy.redact_values(&mut data);
        let final_text = data
            .get("final_text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        self.commit_redacted("turn.completed", turn, "completed", data)
            .await?;
        Ok(final_text)
    }

    async fn commit(&mut self, kind: &str, turn: &str, item: &str, mut data: Value) -> Result<()> {
        // The initial-send receipt may still be crossing the host when the
        // first native ask or retry arrives. Bind it to the frozen input.
        if self.is_task()
            && kind == "turn.notice"
            && data.get("command_id").is_none()
            && let Some(pending) = self.pending.as_ref().filter(|p| p.turn == turn)
            && let Some(command) = &pending.command
        {
            data["command_id"] = json!(command);
        }
        self.policy.redact_values(&mut data);
        self.commit_redacted(kind, turn, item, data).await
    }

    async fn commit_redacted(
        &mut self,
        kind: &str,
        turn: &str,
        item: &str,
        data: Value,
    ) -> Result<()> {
        if self.task_source.is_some() && eliot_core::TaskSourceBatch::is_progress_kind(kind) {
            return Ok(());
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                format!(
                    "{} normalized fact exceeds event bound",
                    super::vendor::label()
                ),
            ));
        }
        let id = event_id(
            &self.conversation,
            turn,
            item,
            kind,
            super::vendor::vendor().id_prefix,
            super::vendor::label(),
        )?;
        if let Some(source) = &self.task_source {
            return source.retain(kind, id, data).await;
        }
        self.source().commit_event(kind, id, data).await
    }

    async fn record_unclassified(&mut self, site: &'static str, native_tag: &str) -> Result<()> {
        let item = format!("native-unclassified-{}", Ulid::generate());
        let native_tag = if native_tag.is_empty() {
            "empty"
        } else {
            native_tag
        };
        self.commit(
            crate::native_data::UNCLASSIFIED_NATIVE_EVENT,
            "session",
            &item,
            crate::native_data::unclassified(site, native_tag),
        )
        .await
    }

    pub async fn lose(&mut self, reason: &str) {
        self.lose_inner(reason, true).await;
    }

    async fn lose_observation(&mut self, error: &Error) {
        self.lose_inner(
            &error.message,
            error.failure_where.as_deref() != Some("plugin.events.put"),
        )
        .await;
    }

    async fn lose_inner(&mut self, reason: &str, report_gap: bool) {
        // A failed Store write can already have marked the source unknown.
        // Release local waiters independently of further publication.
        let error = Error::new(
            ErrorCode::Unknown,
            format!("ACP observation lost: {reason}"),
        );
        if let Some(reply) = self.loading.take() {
            let _ = reply.send(Err(error.clone()));
        }
        self.fail_pending_steer(error.clone());
        if let Some(p) = self.pending.as_mut() {
            p.fence = None;
            if let Some(reply) = p.reply.take() {
                let _ = reply.send(Err(error));
            }
            let turn = p.turn.clone();
            self.record_settlement(turn, false);
        }
        if self.source_unknown && self.failure.is_some() {
            return;
        }
        if !self.writes_blocked
            && self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.associated)
        {
            // Reconcile the still-bound tool lifecycle before publishing loss
            // and allowing Store to settle the prompt unknown.
            let _ = self.close_open_tools_at_terminal(false).await;
            // A cancel notification can be followed by stream loss without a
            // prompt terminal. Keep the observed usage without inferring a turn outcome.
            if self.cancellation_for_pending().is_some()
                && let Some(turn) = self.pending.as_ref().map(|pending| pending.turn.clone())
            {
                let _ = self.commit_turn_session_usage(&turn).await;
            }
        }
        self.source_unknown = true;
        if report_gap && !self.gap_reported && !self.writes_blocked {
            if self.is_task() {
                let _ = self.record_coverage_gap(reason, FAMILIES).await;
            } else {
                let _ = self.source().record_gap(reason).await;
            }
        }
        if report_gap && !self.is_task() {
            let update = SourceHealthUpdate::new(&self.agent, self.generation, "stream", "stale");
            if let Ok(mut request) = serde_json::to_value(update) {
                request["credential"] = json!(self.credential);
                let _ = self
                    .host
                    .call("source.health", request, Instant::now() + EVENT_DEADLINE)
                    .await;
            }
        }
        if report_gap
            && !self.writes_blocked
            && let Some((turn, command)) = self.pending.as_ref().and_then(|pending| {
                pending
                    .associated
                    .then(|| (pending.turn.clone(), pending.command.clone()))
            })
        {
            // The source gap fences new input first; the exact terminal fact
            // then settles the affected turn without inventing a native reply.
            let mut data = json!({
                "turn_id": turn,"status":"interrupted","outcome":"interrupted",
                "reason": eliot_core::limits::NATIVE_TERMINAL_UNCONFIRMED_REASON,
                "detail": reason,
            });
            if let Some(command) = command {
                data["command_id"] = json!(command);
            }
            let _ = self
                .commit("turn.completed", &turn, "interrupted", data)
                .await;
        }
        self.failure.get_or_insert_with(|| reason.to_owned());
    }

    async fn output_gap(&mut self, reason: &str, family: &str) -> Result<()> {
        if std::mem::replace(&mut self.output_gap_reported, true) {
            return Ok(());
        }
        self.record_coverage_gap(reason, &[family]).await
    }

    async fn record_coverage_gap(&mut self, reason: &str, families: &[&str]) -> Result<()> {
        if self.is_task() {
            self.gap_reported = true;
            let item = format!("gap-{}", Ulid::generate());
            let turn = self.active_turn().map(str::to_owned);
            return self.commit(
                "turn.notice", turn.as_deref().unwrap_or("session"), &item,
                json!({"code": "native_source_gap", "turn_id": turn, "reason": reason, "families": families}),
            ).await;
        }
        self.source().record_coverage_gap(reason, families).await
    }

    fn source(&mut self) -> StreamSource<'_> {
        StreamSource {
            sink: &mut self.sink,
            host: &self.host,
            credential: &self.credential,
            agent_id: &self.agent,
            generation: self.generation,
            harness: super::vendor::label(),
            id_prefix: super::vendor::vendor().id_prefix,
            families: FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        }
    }
}

pub(crate) fn spawn(
    mut frames: NativeFrameReceiver<AcpFrame>,
    mut stream: watch::Receiver<StreamState>,
    state: Shared,
    client: AcpChannel,
    hooks: Option<HookServer>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use futures_util::{StreamExt, stream};
        // Keep an in-flight accept alive across frames. While a native Stop
        // drains, leave the next invocation queued on the listener.
        let callbacks = stream::unfold(hooks, |hooks| async move {
            let hooks = hooks?;
            Some((hooks.accept().await.ok()?, Some(hooks)))
        })
        .fuse();
        tokio::pin!(callbacks);
        let mut stream_open = true;
        loop {
            let stopping = state
                .lock()
                .await
                .pending
                .as_ref()
                .is_some_and(|p| p.command.is_none() && p.fence.is_some());
            tokio::select! {
                biased;
                frame=frames.recv()=>{
                    let Some(frame)=frame else {break;};
                    let mut state=state.lock().await;
                    if let Err(e)=state.observe(frame,&client).await{state.lose_observation(&e).await;}
                }
                changed=stream.changed(), if stream_open=>stream_open=changed.is_ok(),
                Some(callback)=callbacks.next(),if !stopping=>{
                    if let Err(e)=handle_hook_callback(callback,&state,&client).await{
                        state.lock().await.lose_observation(&e).await;
                    }
                }
            }
            let current = *stream.borrow();
            if frames.is_empty() {
                note_stream_fault(&state, current, false).await;
            }
        }
        let current = *stream.borrow();
        note_stream_fault(&state, current, true).await;
    })
}

async fn note_stream_fault(state: &Shared, current: StreamState, eof: bool) {
    let reason = match current {
        StreamState::Overflow => "Native queue overflowed".into(),
        StreamState::Malformed(fault) => format!("Invalid native frame ({})", fault.describe()),
        _ if eof && !state.lock().await.stopping => {
            "Native stream closed outside a planned stop".into()
        }
        _ => return,
    };
    state.lock().await.lose(&reason).await;
}

async fn handle_hook_callback(
    callback: HookCallback,
    state: &Shared,
    client: &AcpChannel,
) -> Result<()> {
    let input = callback.input().clone();
    let origin = *callback.origin();
    let mut current = state.lock().await;
    let valid = current.writable()
        && current.conversation == input.conversation_id
        && process_birth_identity(origin.pid).is_ok_and(|id| id == origin);
    let start =
        valid && current.pending.is_none() && !current.is_task() && input.starts_execution();
    let turn = if start {
        current.begin_native_run(origin, client).await?
    } else {
        current
            .pending
            .as_ref()
            .filter(|p| valid && origin.start_time > p.opened_at)
            .map(|p| p.turn.clone())
    };
    let Some(turn) = turn else {
        drop(current);
        let _ = callback.respond(HookOutput::empty()).await;
        return Ok(());
    };
    current.observe_checkpoints(&input).await?;
    if input.is_stop() || current.is_task() {
        drop(current);
        let _ = callback.respond(HookOutput::empty()).await;
        if input.is_stop() {
            state
                .lock()
                .await
                .observe_stop(&input, &turn, client)
                .await?;
        }
        return Ok(());
    }
    current.associate().await?;
    let steer = current.pending_steer.take();
    let host = current.host.clone();
    let credential = current.credential.clone();
    drop(current);
    let consumer_id = Ulid::generate().to_string();
    let event = HookEvent {
        hook: "before_model".into(),
        turn_id: turn.clone(),
        consumer_id: consumer_id.clone(),
    };
    let selection = host
        .hook_event(event, &credential, Instant::now() + EVENT_DEADLINE)
        .await;
    let mut output = HookOutput::empty();
    if let Ok(selected) = &selection {
        output.inject_steps.extend(
            selected
                .context
                .iter()
                .map(|i| HookStep::system_message(i.text.clone())),
        );
    }
    if let Some(s) = &steer {
        output
            .inject_steps
            .push(HookStep::system_message(s.text.clone()));
    }
    if !state.lock().await.hook_turn_is_live(&turn) {
        let _ = callback.respond(HookOutput::empty()).await;
        if let Some(s) = steer {
            let _ = s.reply.send(Err(Error::new(
                ErrorCode::StaleTurn,
                "Prompt ended before steer",
            )));
        }
        return Ok(());
    }
    if start {
        super::session::await_newer_hook_tick(
            origin.start_time,
            Instant::now() + Duration::from_millis(100),
        )
        .await?;
    }
    let delivered = callback.respond(output).await.is_ok();
    if let Some(s) = steer {
        let mut result = json!({"command_id":s.command_id,"turn_id":turn,"mechanism":steer_mechanism(),"native_hook":"PreInvocation","state":"applied"});
        if !delivered {
            result["state"] = json!("unknown");
            result["reason"] = json!("Hook output not confirmed");
        }
        let _ = s.reply.send(Ok(result));
    }
    if delivered && selection.is_ok() {
        state
            .lock()
            .await
            .commit(
                "hook.before_model",
                &turn,
                &consumer_id,
                json!({"turn_id":turn,"consumer_id":consumer_id}),
            )
            .await?;
    }
    Ok(())
}

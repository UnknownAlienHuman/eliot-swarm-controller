mod control;
mod turn;

use crate::{
    host::{deadline, new_uuid},
    native::{ClaudeClient, ClaudeFrame},
};
use eliot_core::{
    CommandScope, ContextEditPath, Error, ErrorCode, NativeEvent, Result, SecretPolicy,
    TaskInputCorrections, TurnUsage,
};
use eliot_plugin::{
    AgentStartParams, CommitSink, PeerClient,
    peer::{
        journal::Journal,
        task_source::{self, TaskPublisher},
    },
    runtime_progress::RuntimeProgressPulse,
    session::{self, StreamSource},
    turn_preview::PreviewSender,
    usage::FirstCallUsage,
};
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Arc};

pub(crate) type TaskSource = Arc<Source>;

pub(crate) struct Source {
    pub role: Option<eliot_core::AttemptRole>,
    pub scope: CommandScope,
    pub publisher: TaskPublisher,
    worker: tokio::task::JoinHandle<Result<()>>,
    policy: SecretPolicy,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Source {
    pub fn start(
        task: &eliot_core::TaskAttemptStartParams,
        journal: Journal,
        credential: String,
        peer: PeerClient,
        daemon: tokio::sync::watch::Receiver<Option<PeerClient>>,
        policy: SecretPolicy,
    ) -> TaskSource {
        let (publisher, worker) = TaskPublisher::start(
            journal,
            credential,
            peer,
            daemon,
            eliot_plugin::session::EVENT_DEADLINE,
            "Claude",
        );
        Arc::new(Self {
            scope: task.scope.clone(),
            role: task.role,
            publisher,
            worker,
            policy,
        })
    }

    pub fn check_scope(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.execution_scope() != self.scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Claude command names another Attempt",
            ));
        }
        Ok(())
    }

    pub async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
        input: Option<&TaskInput>,
    ) -> Result<()> {
        if eliot_core::TaskSourceBatch::is_progress_kind(kind) {
            return Ok(());
        }
        if self.worker.is_finished() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Claude Task publisher ended",
            ));
        }
        task_source::redact(&self.policy, &native_id, &mut data)?;
        let mut events = vec![NativeEvent {
            kind: kind.into(),
            native_id,
            data,
            ts: None,
        }];
        if kind == "turn.started"
            && let Some(corrections) = input.and_then(|input| input.corrections.as_ref())
        {
            events.push(task_source::correction_receipt(
                corrections,
                &events[0].data["turn_id"],
            ));
        }
        let scope = input.map_or(&self.scope, |input| &input.scope);
        self.publisher.retain(scope.clone(), events).await
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TaskInput {
    pub scope: CommandScope,
    pub previous_turn_id: Option<String>,
    pub corrections: Option<TaskInputCorrections>,
}

pub(crate) struct Reply {
    pub peer: PeerClient,
    pub id: Value,
}

impl Reply {
    async fn send(self, value: Result<Value>) {
        // An old daemon may already be gone. The event remains in the Runtime journal.
        let _ = self.peer.respond(self.id, value, deadline()).await;
    }
}

struct Input {
    uuid: String,
    command: String,
    task: Option<TaskInput>,
    reply: Reply,
    compact: bool,
    overlaps_wake: bool,
}

#[derive(Default)]
pub(crate) struct Turn {
    pub id: String,
    pub command: Option<String>,
    input: Option<String>,
    interrupted: bool,
    tools: HashMap<String, Tool>,
    requests: HashMap<String, Value>,
    preview: Option<String>,
    model: Option<String>,
    text: Option<String>,
    first: FirstCallUsage,
    prefix: Option<TurnUsage>,
    context: Option<i64>,
    failure: Option<(String, String)>,
    rate_limit: Option<Option<i64>>,
    manual_compact: bool,
    empty_hooks: u64,
}

struct Tool {
    name: String,
    path: Option<ContextEditPath>,
    read_offset: Option<u64>,
    read_limit: Option<u64>,
    cwd: Option<String>,
}

pub(crate) struct Events {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub peer: PeerClient,
    pub client: ClaudeClient,
    pub task: Option<TaskSource>,
    task_attempt: bool,
    pub task_input: Option<TaskInput>,
    pub turn: Option<Turn>,
    pub last: Value,
    pub models: Value,
    pub auto_mode: bool,
    pub skill_load: &'static str,
    pub source_unknown: bool,
    pub batch_unknown: bool,
    workspace: String,
    skill: PathBuf,
    mcp: Option<Value>,
    pending: Option<Input>,
    notified: bool,
    background: HashMap<String, String>,
    sink: CommitSink,
    credential: String,
    preview: PreviewSender,
    progress: RuntimeProgressPulse,
    writes_blocked: bool,
    gap_reported: bool,
    gap_number: u64,
    failure: Option<String>,
}

impl Events {
    pub fn new(
        p: &AgentStartParams,
        id: String,
        skill: PathBuf,
        client: ClaudeClient,
        sink: CommitSink,
        peer: PeerClient,
        credential: String,
    ) -> Self {
        let preview = PreviewSender::new(
            peer.clone(),
            credential.clone(),
            p.agent_id.clone(),
            p.generation,
        );
        Self {
            id,
            agent: p.agent_id.clone(),
            generation: p.generation,
            workspace: p.workspace.clone().unwrap_or_default(),
            skill,
            client,
            peer,
            sink,
            credential,
            task: None,
            task_attempt: p.task_attempt,
            preview,
            task_input: None,
            turn: None,
            last: Value::Null,
            models: Value::Null,
            auto_mode: false,
            skill_load: "unverified",
            mcp: None,
            pending: None,
            notified: false,
            background: HashMap::new(),
            progress: RuntimeProgressPulse::default(),
            writes_blocked: false,
            gap_reported: false,
            gap_number: 0,
            source_unknown: false,
            batch_unknown: false,
            failure: None,
        }
    }

    pub fn source(&mut self) -> StreamSource<'_> {
        StreamSource {
            sink: &mut self.sink,
            host: &self.peer,
            credential: &self.credential,
            agent_id: &self.agent,
            generation: self.generation,
            harness: "Claude",
            id_prefix: "claude",
            families: &["session", "turn", "message", "request", "tool"],
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        }
    }

    pub async fn commit(&mut self, kind: &str, id: String, data: Value) -> Result<()> {
        if let Some(task) = &self.task {
            task.retain(kind, id, data, self.task_input.as_ref()).await
        } else if kind == "message.completed" {
            self.source().commit_message(id, data).await.map(drop)
        } else {
            self.source().commit_event(kind, id, data).await
        }
    }

    async fn emit(&mut self, kind: &str, key: &str, data: Value) -> Result<()> {
        self.commit(kind, format!("claude:{}:{key}:{kind}", self.id), data)
            .await
    }

    async fn unknown(&mut self, site: &'static str, tag: &str) -> Result<()> {
        self.emit(
            eliot_plugin::native_data::UNCLASSIFIED_NATIVE_EVENT,
            &new_uuid(),
            eliot_plugin::native_data::unclassified(site, tag),
        )
        .await
    }

    pub fn between_turns(&self) -> bool {
        self.turn.is_none() && self.pending.is_none()
    }

    pub fn idle(&self) -> bool {
        self.between_turns() && !self.notified
    }

    pub async fn send(
        &mut self,
        command: String,
        text: String,
        compact: bool,
        task: Option<TaskInput>,
        reply: Reply,
    ) -> Result<Option<Value>> {
        if self.pending.is_some()
            || self
                .turn
                .as_ref()
                .is_some_and(|t| compact || t.command.is_some() || t.interrupted)
        {
            return Ok(Some(session::rejected_control("Claude is busy")));
        }
        let uuid = new_uuid();
        let frame = json!({
            "type":"user", "uuid":uuid, "session_id":self.id, "parent_tool_use_id":null,
            "message":{"role":"user","content":text}
        });
        if let Err(error) = self.client.write(frame, deadline()).await
            && session::native_no_write(error.code.as_str())
        {
            return if task.is_some() {
                Err(error)
            } else {
                Ok(Some(session::rejected_control(&error.message)))
            };
        }
        // A timed-out write can still produce a lifecycle event. Keep its UUID
        // until Claude answers or the stream closes; never repeat the write.
        self.pending = Some(Input {
            uuid,
            command,
            compact,
            task,
            reply,
            overlaps_wake: self.turn.is_some() || self.notified,
        });
        Ok(None)
    }

    async fn admit(&mut self) -> Result<()> {
        let input = self.pending.take().unwrap();
        let turn = self.turn.get_or_insert_with(|| Turn {
            id: input.uuid.clone(),
            ..Default::default()
        });
        let id = turn.id.clone();
        turn.command = Some(input.command.clone());
        turn.input = Some(input.uuid.clone());
        let mut data = turn.data();
        let kind = if id == input.uuid {
            "turn.started"
        } else {
            data["input_id"] = json!(input.uuid);
            "turn.input_bound"
        };
        self.task_input = input.task;
        self.emit(kind, &input.uuid, data).await?;
        let barrier = self.sink.publication_barrier();
        let response = if self.task.is_some() {
            json!({"turn_id":id})
        } else {
            json!({"state":"applied","turn_id":id})
        };
        tokio::spawn(async move {
            input.reply.send(barrier.await.map(|_| response)).await;
        });
        Ok(())
    }

    async fn lifecycle(&mut self, r: &Value) -> Result<()> {
        let id = &r["command_uuid"];
        match r["state"].as_str().unwrap_or_default() {
            "queued" | "started" => {
                if self.pending.as_ref().is_some_and(|p| {
                    id == &p.uuid
                        && !p.compact
                        && !(p.overlaps_wake && self.turn.is_none() && r["state"] == "queued")
                }) {
                    self.admit().await?;
                }
            }
            "cancelled" => {
                if self.pending.as_ref().is_some_and(|p| id == &p.uuid) {
                    let p = self.pending.take().unwrap();
                    p.reply
                        .send(Err(Error::new(
                            ErrorCode::NativeNotDispatched,
                            "Claude cancelled queued input",
                        )))
                        .await;
                } else if let Some(turn) = &mut self.turn
                    && turn.input.as_ref().is_some_and(|input| id == input)
                {
                    if id == &turn.id || turn.prefix.is_some() {
                        self.complete(&json!({"terminal_reason":"cancelled"}))
                            .await?;
                    } else {
                        turn.input = None;
                    }
                }
            }
            "completed" => {}
            state => {
                self.unknown("claude.command_lifecycle.state", state)
                    .await?
            }
        }
        Ok(())
    }

    pub async fn handle(&mut self, (r, gap): ClaudeFrame) -> Result<()> {
        let kind = r["type"].as_str().unwrap_or_default();
        if matches!(kind, "assistant" | "user" | "stream_event" | "result")
            && (!main_thread(&r) || !main_thread(&r["message"]))
        {
            return Ok(());
        }
        if r["session_id"].as_str().is_some_and(|id| id != self.id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Claude stream changed session",
            ));
        }
        if let Some(turn) = &self.turn
            && !matches!(kind, "result" | "stream_event")
        {
            self.progress.pulse(
                Some(self.peer.clone()),
                &turn.id,
                &self.credential,
                self.task_input.as_ref().map(|i| json!(i.scope)),
            );
        }
        match kind {
            "control_request" => self.control(&r).await?,
            "control_cancel_request" => {
                self.close_request(r["request_id"].as_str().unwrap_or_default(), None)
                    .await?
            }
            "command_lifecycle" => self.lifecycle(&r).await?,
            "system" => self.system(&r).await?,
            "stream_event" => self.preview(&r["event"], gap),
            "assistant" | "user" if self.turn.is_some() => self.message(&r).await?,
            "assistant" | "user" | "tool_progress" => {}
            "result" => self.result(&r).await?,
            "rate_limit_event" => {
                if let Some(turn) = &mut self.turn {
                    let protocol = crate::settings::load_or_defaults().protocol;
                    let info = &r["rate_limit_info"];
                    let status = info["status"].as_str().unwrap_or_default();
                    if status == protocol.rate_limit_rejected_status {
                        turn.rate_limit =
                            Some(info["resetsAt"].as_i64().map(|at| at.saturating_mul(1000)));
                    } else if protocol
                        .rate_limit_ok_statuses
                        .iter()
                        .any(|ok| ok == status)
                    {
                        turn.rate_limit = None;
                    } else {
                        self.unknown("claude.rate_limit_info.status", status)
                            .await?;
                    }
                }
            }
            tag => self.unknown("claude.record.type", tag).await?,
        }
        Ok(())
    }

    async fn system(&mut self, r: &Value) -> Result<()> {
        let uuid = r["uuid"].as_str().unwrap_or_default();
        match r["subtype"].as_str() {
            Some("task_notification") => {
                self.notified = true;
                if let Some(input) = &mut self.pending {
                    input.overlaps_wake = true;
                }
                if let Some(item) = r["tool_use_id"].as_str()
                    && let Some(turn) = self.background.remove(item)
                {
                    self.emit(
                        "tool.background_ended",
                        item,
                        json!({"turn_id":turn,"item_id":item}),
                    )
                    .await?;
                }
            }
            Some("init") if main_thread(r) => {
                self.inventory(r);
                if std::mem::take(&mut self.notified)
                    && self.turn.is_none()
                    && self.task.is_none()
                    && r["user_message_uuids"].as_array().is_none_or(Vec::is_empty)
                {
                    let native_id = format!("claude:{}:{uuid}:turn.started", self.id);
                    let cancel = self
                        .source()
                        .commit_native_wake(native_id, uuid, "task-notification")
                        .await?;
                    self.turn = Some(Turn {
                        id: uuid.into(),
                        ..Default::default()
                    });
                    if cancel.is_some() {
                        self.interrupt(uuid).await?;
                    }
                }
            }
            Some("compact_boundary") if main_thread(r) => {
                let protocol = crate::settings::load_or_defaults().protocol;
                let trigger = &r["compact_metadata"]["trigger"];
                let mut data = json!({});
                if let Some(turn) = &mut self.turn {
                    data["turn_id"] = json!(turn.id);
                    turn.manual_compact =
                        trigger.as_str() == Some(protocol.compact_trigger_manual.as_str());
                }
                if !trigger.is_null() {
                    data["trigger"] = trigger.clone();
                }
                self.emit("session.context.compacted", uuid, data).await?;
                if trigger.as_str() != Some(protocol.compact_trigger_auto.as_str())
                    && self.pending.as_ref().is_some_and(|p| p.compact)
                {
                    let p = self.pending.take().unwrap();
                    p.reply
                        .send(Ok(json!({
                            "state":"applied","command_id":p.command,
                            "compaction":{"completed":true,"receipt_id":uuid}
                        })))
                        .await;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn result(&mut self, r: &Value) -> Result<()> {
        let ids = || {
            r["user_message_uuid"].as_str().into_iter().chain(
                r["user_message_uuids"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str),
            )
        };
        if let Some(input) = &self.pending
            && ids().any(|id| id == input.uuid)
        {
            if input.compact {
                let p = self.pending.take().unwrap();
                p.reply
                    .send(Ok(json!({
                        "state":"unknown","command_id":p.command,
                        "reason":"Claude completed without a compact boundary",
                        "compaction":{"completed":false}
                    })))
                    .await;
                return Ok(());
            }
            self.admit().await?;
        }
        if let Some(turn) = &mut self.turn {
            if let Some(input) = &turn.input
                && ids().next().is_some()
                && !ids().any(|id| id == input)
            {
                if turn.id != *input {
                    turn.prefix = TurnUsage::sum_native(
                        "main_loop_turn",
                        turn.prefix.take().into_iter().chain(turn::result_usage(r)),
                    );
                }
                return Ok(());
            }
            self.complete(r).await?;
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> Result<()> {
        self.close_requests().await?;
        if let Some(p) = self.pending.take() {
            p.reply
                .send(Err(Error::new(
                    ErrorCode::Unknown,
                    "Claude stopped before replying",
                )))
                .await;
        }
        self.turn = None;
        if let Some(task) = &self.task {
            task.publisher.require_settled("Claude").await
        } else {
            let id = self.id.clone();
            self.source().commit_session_end(Some(&id)).await
        }
    }
}

fn main_thread(r: &Value) -> bool {
    r["parent_tool_use_id"].is_null() && r["agent_id"].is_null()
}

impl Turn {
    fn data(&self) -> Value {
        let mut data = json!({"turn_id":self.id});
        if let Some(id) = &self.command {
            data["command_id"] = json!(id);
        }
        data
    }
}

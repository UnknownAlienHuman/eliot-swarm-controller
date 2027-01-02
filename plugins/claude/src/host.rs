mod launch;
mod task;

use crate::{
    events::{Events, Reply, Source},
    native::{ClaudeMcpConfigFile, ClaudeProcess},
};
use eliot_core::{CommandScope, Error, ErrorCode, ExecutionScope, Result, TaskAttemptStartParams};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    InitializeParams, Peer, PeerClient, PluginManifest, RpcRequest,
    peer::{
        RuntimeAttachment,
        journal::{Binding, Journal},
    },
    protocol::stream_sources,
    session::{self, decode, rejected_control},
    start_classification::{StartPoint, start_failure},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};
use tokio::{sync::mpsc, time::Instant};

pub(crate) fn deadline() -> Instant {
    Instant::now() + session::EVENT_DEADLINE
}

struct ClaudePlugin {
    runtime: Option<(Binding, RuntimeAttachment)>,
    initialized: Option<InitializeParams>,
    session: Option<Session>,
}

struct Session {
    native: ClaudeProcess,
    events: Events,
    config: Option<ClaudeMcpConfigFile>,
    scope: String,
    start: String,
    stop: Option<String>,
}

pub(crate) async fn run() -> Result<()> {
    Peer::serve_stdio(|requests| run_attached(requests, None)).await
}

// A single owner serializes commands with stream records. The transport pump
// routes control replies independently, including during initialize/interrupt.
pub(crate) async fn run_attached(
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    runtime: Option<(Binding, RuntimeAttachment)>,
) -> Result<()> {
    let attachment = runtime.as_ref().map(|(_, attachment)| attachment.clone());
    let mut plugin = ClaudePlugin {
        runtime,
        initialized: None,
        session: None,
    };
    loop {
        let live = plugin.session.as_mut().filter(|s| s.config.is_some());
        let (request, client) = tokio::select! {
            biased;
            loss = RuntimeAttachment::wait_if_detached(attachment.as_ref()) => {
                if let Some(session) = &mut plugin.session {
                    let _ = session.close(true).await;
                }
                return loss;
            }
            frame = async {
                match live {
                    Some(s) => s.native.frames.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let session = plugin.session.as_mut().unwrap();
                match frame {
                    Some(frame) => session.events.handle(frame).await?,
                    None => return session.stream_closed().await,
                }
                continue;
            }
            request = requests.recv() => match request {
                Some(pair) => pair,
                None => {
                    if let Some(session) = &mut plugin.session {
                        let _ = session.close(true).await;
                    }
                    return Err(eliot_plugin::native_lifecycle::input_closed("Claude"));
                }
            }
        };
        if client.is_retired() {
            continue;
        }
        let result = match Box::pin(plugin.dispatch(&request, &client)).await {
            Ok(None) => continue,
            Ok(Some(value)) => Ok(value),
            Err(error) => Err(error),
        };
        let shutdown = request.method == "shutdown" && (result.is_ok() || attachment.is_none());
        let result = if let Some(session) = &plugin.session {
            session::attach_reply_diagnostics(
                result,
                &request.method,
                "Claude",
                |e| session.native.client().diagnostic_error(e),
                |_| Error::new(ErrorCode::Unknown, ""),
            )
        } else {
            result
        };
        let sent = client.respond(request.id, result, deadline()).await;
        if attachment.is_none() {
            sent?;
        }
        if shutdown {
            return Ok(());
        }
    }
}

impl ClaudePlugin {
    fn init(&self) -> Result<&InitializeParams> {
        self.initialized
            .as_ref()
            .ok_or_else(|| session::not_initialized("Claude"))
    }

    async fn dispatch(&mut self, r: &RpcRequest, client: &PeerClient) -> Result<Option<Value>> {
        let raw = &r.params;
        let method = r.method.as_str();
        let task = self
            .runtime
            .as_ref()
            .is_some_and(|(b, _)| matches!(b.scope, ExecutionScope::TaskAttempt { .. }));
        if task
            && !matches!(method, "initialize" | "runtime.start_readback" | "shutdown")
            && !method.starts_with("task.")
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Agent command cannot address a Claude Task",
            ));
        }
        let value = match method {
            "initialize" => {
                let params: InitializeParams = decode(raw, "Invalid Claude initialize")?;
                let protocol = params.select_protocol()?;
                if !session::initialize_fields_valid(&params) {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "Invalid Claude instance or credential",
                    ));
                }
                if let Some(config_file) = &params.config_file {
                    eliot_plugin::harness_settings::set_config_file(config_file.clone());
                }
                self.initialized = Some(params);
                json!(claude_manifest().with_protocol(protocol))
            }
            "quota.read" => {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Claude does not provide read-only quota readback",
                ));
            }
            "discover" => {
                session::ensure_dedicated_reader(self.session.is_some(), "Claude", method)?;
                crate::history::discover(raw)?
            }
            "model.list" | "native.delete" => {
                session::ensure_dedicated_reader(self.session.is_some(), "Claude", method)?;
                if method == "model.list" {
                    crate::native::models::read(raw, Path::new(&self.init()?.instance_dir)).await?
                } else {
                    crate::history::delete(raw).await?
                }
            }
            "agent.validate_start" => {
                let params = decode(raw, "Invalid Claude start")?;
                session::validate_start_identity(&params, "Claude")?;
                launch::prepare(self.init()?, &params, None, true)?;
                json!({"validated":true})
            }
            "task.start" | "agent.start" => self.start(r, client.clone()).await?,
            "runtime.start_readback" | "task.start_readback" => {
                let binding = if method == "task.start_readback" {
                    Binding::from(&decode::<CommandScope>(raw, "Invalid Task scope")?)
                } else {
                    decode(raw, "Invalid Runtime binding")?
                };
                if self.runtime.as_ref().map(|(b, _)| b) != Some(&binding) {
                    return Err(Error::new(ErrorCode::ScopeMismatch, "Wrong Claude Runtime"));
                }
                let init = self.init()?;
                match &self.session {
                    Some(s) if s.config.is_some() => {
                        json!({
                            "native_scope": s.scope, "native_ref": s.events.id,
                            "instance_dir": init.instance_dir,
                            "manifest": claude_manifest().with_protocol(init.select_protocol()?),
                        })
                    }
                    _ => Value::Null,
                }
            }
            "shutdown" => {
                if task {
                    let scope: CommandScope = decode(raw, "Invalid Task shutdown")?;
                    if self.runtime.as_ref().unwrap().0.scope != scope.execution_scope() {
                        return Err(Error::new(ErrorCode::ScopeMismatch, "Wrong Claude Attempt"));
                    }
                    if let Some(s) = &mut self.session {
                        s.stop_task(&scope).await?;
                    }
                }
                if let Some(s) = &mut self.session {
                    s.close(true).await?;
                }
                json!({"state":"shutdown"})
            }
            "agent.stop"
            | "agent.snapshot"
            | "agent.command"
            | "task.initial_send"
            | "task.initial_readback"
            | "task.turn_control" => {
                let s = self
                    .session
                    .as_mut()
                    .ok_or_else(|| Error::new(ErrorCode::BadState, "Claude session not started"))?;
                let reply = Reply {
                    peer: client.clone(),
                    id: r.id.clone(),
                };
                match method {
                    "agent.snapshot" => s.snapshot(decode(raw, "Invalid Claude snapshot")?)?,
                    "agent.stop" => {
                        let p: AgentStopParams = decode(raw, "Invalid Claude stop")?;
                        s.check(&p.agent_id, p.generation, &p.command_id)?;
                        s.stop = Some(p.command_id);
                        s.close(false).await?;
                        json!({"state":"applied"})
                    }
                    "agent.command" => {
                        return s
                            .command(decode(raw, "Invalid Claude command")?, reply)
                            .await;
                    }
                    _ => return s.task_dispatch(r, reply).await,
                }
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Unsupported Claude operation",
                ));
            }
        };
        Ok(Some(value))
    }

    async fn start(&mut self, r: &RpcRequest, mut peer: PeerClient) -> Result<Value> {
        session::ensure_fresh_start(self.session.is_some(), "Claude")?;
        let init = self.init()?;
        let task = (r.method == "task.start")
            .then(|| decode::<TaskAttemptStartParams>(&r.params, "Invalid Claude Task"))
            .transpose()?;
        let params = if let Some(t) = &task {
            t.validate()?;
            session::task_launch_params(t, &t.scope.task)
        } else {
            let p = decode(&r.params, "Invalid Claude start")?;
            session::validate_start_identity(&p, "Claude")?;
            p
        };
        let mut source = None;
        if let Some((binding, attachment)) = &self.runtime {
            let offered = task
                .as_ref()
                .map_or_else(|| Binding::from(&params), |t| Binding::from(&t.scope));
            if *binding != offered {
                return Err(Error::new(ErrorCode::ScopeMismatch, "Wrong Claude Runtime"));
            }
            let root =
                init.store_root.as_deref().map(Path::new).ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "Missing Runtime root")
                })?;
            if let Some(t) = &task
                && !session::paths_equal(root, &Path::new(&t.task_data_root).join("plugins"))
            {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Wrong Claude Task workspace or data root",
                ));
            }
            let journal = Journal::open(binding.path(root)?, binding.clone(), false)
                .await?
                .ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "Missing Claude Runtime journal")
                })?;
            if let Some(limits) = params.deadlines {
                attachment.deadlines.send_replace(limits);
            }
            peer = peer.following(attachment.peer.clone());
            source = Some((journal, attachment.peer.clone()));
        } else if task.is_some() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Claude Task needs its Runtime",
            ));
        }

        let before = |phase, point, error: Error| {
            if task.is_some() {
                Err(error
                    .with_code(ErrorCode::NativeNotDispatched)
                    .with_where("task.start.before_session"))
            } else {
                start_failure(&params, "claude", phase, point, error, None, None)
            }
        };
        let plan = match launch::prepare(init, &params, task.as_ref(), false) {
            Ok(plan) => plan,
            Err(error) => return before("plan", StartPoint::BeforeSpawn, error),
        };
        let mut sink = eliot_plugin::CommitSink::new(peer.clone(), init.credential.clone());
        let mut publisher = None;
        if let Some((journal, daemon)) = source {
            if let Some(t) = &task {
                publisher = Some(Source::start(
                    t,
                    journal,
                    init.credential.clone(),
                    peer.clone(),
                    daemon,
                    plan.policy.clone(),
                ));
            } else {
                sink.bind_agent_journal(journal, daemon, plan.policy.clone());
                sink.start_agent_publication(session::EVENT_DEADLINE);
            }
        }
        let mut native = match ClaudeProcess::spawn(plan.native, plan.policy).await {
            Ok(native) => native,
            Err(error) => return before("spawn", StartPoint::SpawnRefused, error),
        };
        let pid = native.transport.pid();
        let mut events = Events::new(
            &params,
            plan.id,
            plan.skill,
            native.client().clone(),
            sink,
            peer,
            init.credential.clone(),
        );
        events.task = publisher;
        let ready = async {
            if task.is_none() {
                session::register_native_process(
                    &events.peer,
                    &init.credential,
                    &params.agent_id,
                    params.generation,
                    pid,
                    "Claude",
                    "CLI",
                    "session",
                    session::EVENT_DEADLINE,
                )
                .await?;
            }
            let effective = launch::initialize(&mut events, &plan.requested, plan.resume).await?;
            let (id, data) = session::ready_event(
                "claude",
                plan.scope.clone(),
                events.id.clone(),
                effective.clone(),
            );
            events.commit("session.ready", id, data).await?;
            Ok(effective)
        }
        .await;
        let effective = match ready {
            Ok(v) => v,
            Err(error) => {
                native.terminate(true, deadline()).await?;
                let error = native.client().diagnostic_error(error);
                if task.is_some() {
                    return Err(error);
                }
                return start_failure(
                    &params,
                    "claude",
                    "initialize",
                    StartPoint::AfterDispatch,
                    error,
                    Some((&plan.scope, &events.id)),
                    pid,
                );
            }
        };
        let result = session::start_ready_result(
            &params,
            &plan.scope,
            &events.id,
            session::start_requested_plan(plan.requested),
            effective,
        );
        self.session = Some(Session {
            native,
            events,
            config: plan.config,
            scope: plan.scope,
            start: params.command_id,
            stop: None,
        });
        if task.is_some() {
            session::task_start_receipt(&result, "Claude")
        } else {
            Ok(result)
        }
    }
}

impl Session {
    fn check(&self, agent: &str, generation: i64, command: &str) -> Result<()> {
        session::validate_identity(agent, generation, command, "Claude")?;
        session::validate_binding(
            &self.events.agent,
            self.events.generation,
            agent,
            generation,
            "Claude",
        )
    }

    async fn command(&mut self, p: AgentCommandParams, reply: Reply) -> Result<Option<Value>> {
        self.check(&p.agent_id, p.generation, &p.command_id)?;
        if self.config.is_none() {
            return Ok(Some(rejected_control("Claude has stopped")));
        }
        let e = &mut self.events;
        let value = match p.verb {
            AgentCommandVerb::Send | AgentCommandVerb::Compact => {
                let compact = matches!(p.verb, AgentCommandVerb::Compact);
                let text = if compact {
                    crate::settings::load_or_defaults().protocol.compact_command
                } else {
                    let text = p.input_text().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "Claude send requires text")
                    })?;
                    match session::with_claimed_context(text, &p.context, "Claude") {
                        Ok(content) => content,
                        Err(error) => return Ok(Some(rejected_control(&error.message))),
                    }
                };
                return e.send(p.command_id, text, compact, None, reply).await;
            }
            AgentCommandVerb::Configure => e.configure(&p.args).await?,
            AgentCommandVerb::Interrupt => {
                if let Some(turn) = &p.turn_id {
                    let response = e.interrupt(turn).await?;
                    let mut value = json!({
                        "state": if p.owner_control { "applied" } else { "acknowledged" },
                        "command_id": p.command_id, "turn_id": turn
                    });
                    if let Some(ids) = response.get("still_queued") {
                        value["still_queued"] = ids.clone();
                    }
                    value
                } else {
                    session::idle_interrupt_result(
                        &p.command_id,
                        p.owner_control && e.between_turns(),
                    )?
                }
            }
            AgentCommandVerb::Approve | AgentCommandVerb::Deny => e.permission_reply(&p).await?,
            AgentCommandVerb::Steer => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Claude steer uses tool callbacks",
                ));
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Unsupported Claude command",
                ));
            }
        };
        Ok(Some(value))
    }

    fn snapshot(&self, p: AgentSnapshotParams) -> Result<Value> {
        self.check(&p.agent_id, p.generation, &p.command_id)?;
        let e = &self.events;
        let stopped = self.config.is_none();
        let mut last = e.last.clone();
        let mut evidence = None;
        if let Some(turn) = p.turn_id.as_deref() {
            let command = (p.command_id != self.start).then_some(&p.command_id);
            if e.turn
                .as_ref()
                .is_some_and(|t| t.id == turn && t.command.as_ref() == command)
            {
                evidence = Some("stream-json active turn without result");
                last = json!({"turn_id":turn,"terminal":false,"status":"running"});
                if let Some(id) = command {
                    last["command_id"] = json!(id);
                }
            } else if last["turn_id"] == turn && last["command_id"] == json!(command) {
                evidence = Some("stream-json result");
            } else {
                return session::unknown_snapshot(&p, "Claude has no matching turn");
            }
        } else if p.command_id != self.start && self.stop.as_ref() != Some(&p.command_id) {
            return session::unknown_snapshot(&p, "Claude has no matching command");
        }
        let state = if stopped {
            "stopped"
        } else if e.turn.is_some() {
            "busy"
        } else if !e.idle() {
            "waiting"
        } else {
            "idle"
        };
        Ok(
            json!({"agent_id":e.agent,"generation":e.generation,"command_id":p.command_id,
            "native_scope":self.scope,"native_ref":e.id,"state":state,"last_turn":last,
            "active_turn":e.turn.as_ref().map(|t|&t.id),"turn_evidence":evidence,"process_exited":stopped,
            "source_unknown":e.source_unknown,"batch_unknown":e.batch_unknown,"result_known":last["final_text"].is_string(),
            "eliot_skill_plugin_load":e.skill_load}),
        )
    }

    async fn stream_closed(&mut self) -> Result<()> {
        use eliot_plugin::native_transport::StreamState;
        let reason = match *self.native.stream.borrow() {
            StreamState::Malformed(fault) => format!("Invalid Claude stream: {}", fault.describe()),
            StreamState::Overflow => "Claude stream overflow".into(),
            _ => "Claude stream closed unexpectedly".into(),
        };
        self.events.close_requests().await?;
        if let Some(task) = &self.events.task {
            if let Some(turn) = &self.events.turn {
                task.retain(
                    "turn.completed",
                    format!("claude:{}:turn.interrupted", turn.id),
                    json!({"turn_id":turn.id, "status":"interrupted", "outcome":"interrupted", "reason":reason}),
                    self.events.task_input.as_ref(),
                )
                .await?;
            }
            task.publisher.require_settled("Claude").await?;
        } else {
            self.events.source().record_gap(&reason).await?;
        }
        Err(Error::new(ErrorCode::TransportClosed, reason))
    }

    async fn close(&mut self, force: bool) -> Result<()> {
        if self.config.is_none() {
            return Ok(());
        }
        let until = deadline();
        let (exit, tail) = tokio::join!(
            self.native.transport.terminate_dropping_input(force, until),
            tokio::time::timeout_at(until, async {
                while let Some(frame) = self.native.frames.recv().await {
                    if frame.0["type"] != "control_request" {
                        self.events.handle(frame).await?;
                    }
                }
                self.events.finish().await
            })
        );
        exit?;
        tail.map_err(|_| Error::new(ErrorCode::Unknown, "Claude output drain timed out"))??;
        self.config = None;
        Ok(())
    }
}

fn claude_manifest() -> PluginManifest {
    PluginManifest::per_agent(
        "claude",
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
            "stop",
        ],
        eliot_plugin::protocol::ManifestFeatures {
            start_requires_input: false,
            native_children: false,
            discover: true,
            observe: false,
            task_live_edits: false,
        },
        BTreeMap::from([(
            "controlled".to_owned(),
            stream_sources(&["message", "request", "session", "tool", "turn"]),
        )]),
        "none",
    )
}

pub(crate) fn new_uuid() -> String {
    let bits = ulid::Ulid::generate().0;
    let hex = format!("{bits:032x}");
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

use eliot_core::ErrorCode;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use eliot_core::{
    CommandScope, Error, Result, RuntimeDeadlines, TaskAttemptStartParams, TaskNativeSession,
};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    InitializeParams, Peer, PeerClient, PluginManifest, RpcRequest,
    peer::journal::{self, Binding, Journal},
    protocol::{ManifestFeatures, NativeDeleteParams, PluginProtocolVersion, stream_sources},
    session::{
        decode, ensure_dedicated_reader, ensure_reader_harness, initialize_fields_valid,
        model_catalogue_profile, not_initialized, required_native_cmd, validate_binding,
        validate_identity,
    },
};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, watch},
    time::{Duration, Instant},
};

use crate::{
    events::FAMILIES,
    hooks::HookServer,
    session::{DeferredSteer, Session, SteerStart, unknown_steer},
    task,
};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);

fn manifest(protocol: PluginProtocolVersion) -> PluginManifest {
    PluginManifest::per_agent(
        "antigravity",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "configure",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "stop",
        ],
        ManifestFeatures {
            start_requires_input: false,
            native_children: false,
            discover: false,
            observe: false,
            task_live_edits: true,
        },
        BTreeMap::from([("controlled".into(), stream_sources(FAMILIES))]),
        "none",
    )
    .with_protocol(protocol)
}

#[derive(Default)]
struct Plugin {
    binding: Option<Binding>,
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
    deadlines: Option<watch::Sender<RuntimeDeadlines>>,
    initialized: Option<InitializeParams>,
    session: Option<Session>,
    task: Option<task::TaskRuntime>,
    /// Set once the start reaches its pre-spawn latch; the daemon sends
    /// agent.start exactly once per plugin process and never replays it.
    start: Option<()>,
}

enum DispatchOutcome {
    Immediate(Value),
    Deferred(DeferredSteer),
}

struct DeferredCompletion {
    peer: PeerClient,
    request_id: Value,
    generation: i64,
    command_id: String,
    turn_id: String,
    outcome: Result<Value>,
}

pub(crate) async fn run() -> Result<()> {
    let (tx, requests) = mpsc::channel(16);
    let reader = tokio::spawn(async move {
        Peer::stdio().forward_requests(tx).await;
    });
    let result = run_attached(None, requests, None).await;
    reader.abort();
    let _ = reader.await;
    result
}

pub(crate) async fn run_attached_antigravity(
    binding: Binding,
    requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    daemon: watch::Receiver<Option<PeerClient>>,
) -> Result<()> {
    run_attached(Some(binding), requests, Some(daemon)).await
}

async fn run_attached(
    binding: Option<Binding>,
    requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
) -> Result<()> {
    let (deadlines, limits) = watch::channel(RuntimeDeadlines::from(
        &eliot_core::api::LimitsDefinition::default(),
    ));
    let mut plugin = Plugin {
        binding,
        daemon,
        deadlines: Some(deadlines),
        ..Plugin::default()
    };
    run_loop(&mut plugin, requests, limits).await
}

async fn run_loop(
    plugin: &mut Plugin,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    limits: watch::Receiver<RuntimeDeadlines>,
) -> Result<()> {
    let outage = watch_daemon_outage(plugin.daemon.clone(), limits);
    tokio::pin!(outage);
    let (deferred_tx, mut deferred_rx) = mpsc::channel(16);
    let mut deferred_count = 0_usize;
    let mut shutdown_requested = false;
    let mut shutdown = false;
    let mut native_endpoint_retired = false;
    let mut native_retirement = Ok(());
    let mut transport_closed = false;
    let mut pending_request = None;
    while !shutdown_requested || deferred_count > 0 {
        enum Next {
            DaemonLost(Result<()>),
            NativeExit,
            Request(Option<(RpcRequest, PeerClient)>),
            Deferred(Option<DeferredCompletion>),
        }
        let next = if let Some(request) = pending_request.take() {
            Next::Request(Some(request))
        } else {
            tokio::select! {
                biased;
                result = &mut outage => Next::DaemonLost(result),
                () = async {
                    match plugin.session.as_mut() {
                        Some(session) => session.wait_for_native_exit().await,
                        None if let Some(task) = plugin.task.as_mut() => task.session.wait_for_native_exit().await,
                        None => std::future::pending().await,
                    }
                }, if !shutdown_requested => Next::NativeExit,
                request = requests.recv(), if !shutdown_requested => Next::Request(request),
                completed = deferred_rx.recv(), if deferred_count > 0 => Next::Deferred(completed),
            }
        };
        match next {
            Next::DaemonLost(outage) => {
                let until = Instant::now() + TIMEOUT;
                let evidence = if outage.is_ok() {
                    tokio::time::timeout_at(until, plugin.record_daemon_loss())
                        .await
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Unknown,
                                "Antigravity daemon-loss evidence timed out",
                            )
                        })
                        .and_then(|result| result)
                } else {
                    Ok(())
                };
                let session = plugin
                    .session
                    .as_mut()
                    .or_else(|| plugin.task.as_mut().map(|task| &mut task.session));
                if let Some(session) = session {
                    tokio::time::timeout_at(until, session.terminate(true))
                        .await
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Unknown,
                                "Antigravity daemon-loss cleanup timed out",
                            )
                        })??;
                }
                outage?;
                evidence?;
                return Err(Error::new(
                    ErrorCode::TransportClosed,
                    "Antigravity Runtime daemon-loss deadline elapsed",
                ));
            }
            Next::NativeExit => {
                if let Some(session) = plugin.session.as_mut() {
                    native_retirement = session.retire_native_exit().await;
                } else if let Some(task) = plugin.task.as_mut() {
                    native_retirement = task.session.retire_native_exit().await;
                }
                native_endpoint_retired = true;
                shutdown_requested = true;
            }
            Next::Request(Some((request, client))) => {
                let stopping = request.method == "shutdown";
                let dispatch = if request.method == "agent.snapshot" {
                    match eliot_plugin::preemptible_snapshot(
                        &mut requests,
                        plugin.dispatch(&request, &client),
                    )
                    .await
                    {
                        eliot_plugin::SnapshotDispatch::Ready(result) => result,
                        eliot_plugin::SnapshotDispatch::Preempted(next) => {
                            let result = client
                                .respond(
                                    request.id,
                                    Err(Error::new(
                                        ErrorCode::Busy,
                                        "Antigravity snapshot was preempted by a host request",
                                    )),
                                    Instant::now() + TIMEOUT,
                                )
                                .await;
                            if result.is_err() && !(plugin.binding.is_some() && client.is_retired())
                            {
                                transport_closed = true;
                                break;
                            }
                            let Some(next) = next else {
                                transport_closed = true;
                                break;
                            };
                            pending_request = Some(next);
                            continue;
                        }
                    }
                } else {
                    plugin.dispatch(&request, &client).await
                };
                match dispatch {
                    Ok(DispatchOutcome::Immediate(result)) => {
                        if client
                            .respond(request.id, Ok(result), Instant::now() + TIMEOUT)
                            .await
                            .is_err()
                        {
                            if plugin.binding.is_some() && client.is_retired() {
                                continue;
                            }
                            transport_closed = true;
                            break;
                        }
                        if stopping {
                            shutdown_requested = true;
                            shutdown = true;
                        }
                    }
                    Ok(DispatchOutcome::Deferred(deferred)) => {
                        let request_id = request.id;
                        let generation = deferred.generation;
                        let command_id = deferred.command_id.clone();
                        let turn_id = deferred.turn_id.clone();
                        let sender = deferred_tx.clone();
                        deferred_count += 1;
                        tokio::spawn(async move {
                            let outcome = match deferred.receiver.await {
                                Ok(outcome) => outcome,
                                Err(_) => Ok(unknown_steer(
                                    &command_id,
                                    &turn_id,
                                    "PreInvocation response outcome is unknown",
                                )),
                            };
                            let _ = sender
                                .send(DeferredCompletion {
                                    peer: client.clone(),
                                    request_id,
                                    generation,
                                    command_id,
                                    turn_id,
                                    outcome,
                                })
                                .await;
                        });
                    }
                    Err(error) => {
                        if client
                            .respond(request.id, Err(error), Instant::now() + TIMEOUT)
                            .await
                            .is_err()
                        {
                            if plugin.binding.is_some() && client.is_retired() {
                                continue;
                            }
                            transport_closed = true;
                            break;
                        }
                        if stopping {
                            shutdown_requested = true;
                        }
                    }
                }
            }
            Next::Request(None) => break,
            Next::Deferred(Some(completion)) => {
                deferred_count = deferred_count.saturating_sub(1);
                let outcome = plugin.settle_steer(
                    completion.generation,
                    &completion.command_id,
                    &completion.turn_id,
                    completion.outcome,
                );
                if completion
                    .peer
                    .respond(completion.request_id, outcome, Instant::now() + TIMEOUT)
                    .await
                    .is_err()
                {
                    if plugin.binding.is_some() && completion.peer.is_retired() {
                        continue;
                    }
                    transport_closed = true;
                    break;
                }
            }
            Next::Deferred(None) => {
                transport_closed = true;
                break;
            }
        }
    }
    if !native_endpoint_retired && let Some(session) = &mut plugin.session {
        let _ = session.terminate(true).await;
    }
    if !native_endpoint_retired && let Some(task) = &mut plugin.task {
        let _ = task.session.terminate(true).await;
    }
    if native_endpoint_retired && !transport_closed {
        native_retirement
    } else if shutdown && !transport_closed {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::TransportClosed,
            "Antigravity plugin input closed before shutdown completed",
        ))
    }
}

#[cfg(windows)]
type ActiveClock = u64;
#[cfg(not(windows))]
type ActiveClock = std::time::Instant;

async fn watch_daemon_outage(
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
    mut limits: watch::Receiver<RuntimeDeadlines>,
) -> Result<()> {
    let Some(mut daemon) = daemon else {
        return std::future::pending().await;
    };
    let mut lost_at: Option<ActiveClock> = None;
    loop {
        let bound = limits.borrow_and_update().daemon_loss_ms;
        let wake = if daemon
            .borrow_and_update()
            .as_ref()
            .is_some_and(|peer| !peer.is_retired())
        {
            lost_at = None;
            None
        } else {
            #[cfg(windows)]
            let now = match eliot_plugin::native_transport::process_birth_boundary() {
                Ok(now) => now,
                Err(error) => return Err(error),
            };
            #[cfg(not(windows))]
            let now = std::time::Instant::now();
            let since = *lost_at.get_or_insert(now);
            #[cfg(windows)]
            let elapsed = now.saturating_sub(since) / 10_000;
            #[cfg(not(windows))]
            let elapsed =
                u64::try_from(now.saturating_duration_since(since).as_millis()).unwrap_or(u64::MAX);
            if elapsed >= bound {
                return Ok(());
            }
            let Some(deadline) = Instant::now().checked_add(Duration::from_millis(bound - elapsed))
            else {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Antigravity Runtime daemon-loss bound exceeds the local timer range",
                ));
            };
            Some(deadline)
        };
        tokio::select! {
            changed = daemon.changed() => {
                if changed.is_err() {
                    return Err(Error::new(ErrorCode::TransportClosed, "Antigravity Runtime attachment monitor closed"));
                }
            }
            _ = limits.changed() => {}
            () = eliot_plugin::retry::wait_until(wake) => {}
        }
    }
}

impl Plugin {
    async fn record_daemon_loss(&self) -> Result<()> {
        if let (Some(binding), Some(initialized)) = (&self.binding, &self.initialized)
            && let Some(journal) = Journal::open(
                binding.path(runtime_journal_root(initialized)?)?,
                binding.clone(),
                false,
            )
            .await?
        {
            journal
                .begin(
                    binding.start_op_id.clone(),
                    binding.start_rev,
                    "runtime.deadline.daemon_loss",
                    &json!({}),
                )
                .await?;
        }
        Ok(())
    }

    async fn dispatch(
        &mut self,
        request: &RpcRequest,
        peer: &PeerClient,
    ) -> Result<DispatchOutcome> {
        match request.method.as_str() {
            "initialize" => self
                .initialize(&request.params)
                .map(DispatchOutcome::Immediate),
            "runtime.start_readback" => self
                .runtime_start_readback(&request.params)
                .map(DispatchOutcome::Immediate),
            "quota.read" => crate::install::quota_read(&request.params)
                .await
                .map(DispatchOutcome::Immediate),
            "profile.store" => Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity exposes no verified metadata-only native-store readback",
            )),
            "model.list" => self
                .model_list(&request.params)
                .await
                .map(DispatchOutcome::Immediate),
            "native.delete" => self
                .native_delete(&request.params)
                .await
                .map(DispatchOutcome::Immediate),
            "agent.validate_start" => self
                .validate_start(&request.params)
                .map(DispatchOutcome::Immediate),
            "agent.start" => self
                .start(&request.params, peer)
                .await
                .map(DispatchOutcome::Immediate),
            "task.start" => self
                .task_start(&request.params, peer)
                .await
                .map(DispatchOutcome::Immediate),
            "task.start_readback"
            | "task.initial_send"
            | "task.initial_readback"
            | "task.turn_control" => self
                .task_dispatch(&request.method, &request.params)
                .await
                .map(DispatchOutcome::Immediate),
            "agent.command" => {
                let params: AgentCommandParams =
                    decode(&request.params, "Invalid Antigravity command")?;
                validate_identity(
                    &params.agent_id,
                    params.generation,
                    &params.command_id,
                    "Antigravity",
                )?;
                let session = self.bound(&params.agent_id, params.generation)?;
                if params.verb == AgentCommandVerb::Steer {
                    match session.begin_steer(params).await? {
                        SteerStart::Deferred(waiter) => Ok(DispatchOutcome::Deferred(waiter)),
                    }
                } else {
                    session
                        .command(params)
                        .await
                        .map(DispatchOutcome::Immediate)
                }
            }
            "agent.snapshot" => {
                let params: AgentSnapshotParams =
                    decode(&request.params, "Invalid Antigravity snapshot")?;
                validate_identity(
                    &params.agent_id,
                    params.generation,
                    &params.command_id,
                    "Antigravity",
                )?;
                self.bound(&params.agent_id, params.generation)?
                    .snapshot(params)
                    .await
                    .map(DispatchOutcome::Immediate)
            }
            "agent.stop" => {
                let params: AgentStopParams = decode(&request.params, "Invalid Antigravity stop")?;
                validate_identity(
                    &params.agent_id,
                    params.generation,
                    &params.command_id,
                    "Antigravity",
                )?;
                self.bound(&params.agent_id, params.generation)?
                    .stop(params)
                    .await
                    .map(DispatchOutcome::Immediate)
            }
            "shutdown" => {
                if let Some(session) = &mut self.session {
                    session.terminate(true).await?;
                }
                if let Some(task) = &mut self.task {
                    let scope: CommandScope =
                        decode(&request.params, "invalid Antigravity Task shutdown")?;
                    if scope.task != task.scope.task
                        || scope.r#gen != task.scope.r#gen
                        || scope.attempt_id != task.scope.attempt_id
                        || scope.rev != task.scope.rev
                    {
                        return Err(Error::new(
                            ErrorCode::ScopeMismatch,
                            "Antigravity Task shutdown names another Attempt",
                        ));
                    }
                    let stop_result = task.session.task_stop(&scope.op_id).await;
                    let settled_result = task.source.require_settled().await;
                    task.session.terminate(true).await?;
                    stop_result?;
                    settled_result?;
                }
                Ok(DispatchOutcome::Immediate(json!({"state": "shutdown"})))
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity method is unconnected",
            )),
        }
    }

    fn settle_steer(
        &mut self,
        generation: i64,
        command_id: &str,
        turn_id: &str,
        outcome: Result<Value>,
    ) -> Result<Value> {
        self.session
            .as_mut()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Antigravity session is no longer retained",
                )
            })?
            .settle_steer(generation, command_id, turn_id, outcome)
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// reader instance runs the frozen snapshot `cmd` with exact argv
    /// `models`, bounded by [`crate::native::MODELS_TIMEOUT`] and the output
    /// cap, with the same environment construction as the launch path. No
    /// session, no turn, no input and no inference. Ids are returned verbatim;
    /// `agy models` names no default, so `default` stays null.
    async fn model_list(&self, raw: &Value) -> Result<Value> {
        let snapshot = model_catalogue_profile(
            raw,
            self.session.is_some() || self.start.is_some(),
            "antigravity",
            "Antigravity",
            false,
        )?;
        let program = required_native_cmd(
            snapshot,
            "Antigravity model.list requires a frozen native cmd",
        )?;
        let environment = crate::profile::reader_environment(snapshot)?;
        // The catalogue errors are static typed strings (stderr is discarded,
        // like every other helper), so there is no native text to redact.
        let models = crate::native::run_models(
            std::ffi::OsStr::new(program),
            &environment.variables,
            Instant::now() + crate::native::MODELS_TIMEOUT,
        )
        .await?;
        Ok(json!({"models": models, "default": Value::Null}))
    }

    /// Delete one retained conversation through `agy conversations clean`.
    /// A dedicated reader plugin instance runs the frozen snapshot `cmd`
    /// with no session, no turn and no inference. A missing conversation
    /// counts as deleted so cleanup replays stay idempotent. Used by Swarm
    /// cleanup for terminal Swarm-created Antigravity Agents; raw store
    /// files are never touched.
    async fn native_delete(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.start.is_some(),
            "Antigravity",
            "native.delete",
        )?;
        let params: NativeDeleteParams =
            decode(raw, "Antigravity native.delete params are invalid")?;
        ensure_reader_harness(
            &params.profile,
            "antigravity",
            "Antigravity",
            "native.delete",
        )?;
        if params
            .native_scope
            .as_deref()
            .is_some_and(|scope| scope.contains(crate::profile::ISOLATED_GEMINI_SCOPE))
        {
            // Isolated sessions live in a Swarm-managed `--gemini-dir` the
            // conversations CLI cannot address (no dir flag, home-scoped
            // store). Nothing in the shared harness store names this ref,
            // so there is nothing for the harness mechanism to delete.
            // Refuse before any native effect; the isolated data stays
            // resumable until instance reaping removes its directory.
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "Antigravity session lives in an isolated store outside the shared conversations",
            ));
        }
        let program = required_native_cmd(
            &params.profile,
            "Antigravity native.delete requires a frozen native cmd",
        )?;
        let environment = crate::profile::reader_environment(&params.profile)?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Antigravity"))?;
        crate::native::run_conversation_clean(
            std::ffi::OsStr::new(program),
            &environment.variables,
            &params.native_ref,
            std::slice::from_ref(&initialized.credential),
            Instant::now() + crate::native::DELETE_TIMEOUT,
        )
        .await?;
        Ok(json!({"deleted": true}))
    }

    fn bound(&mut self, agent: &str, generation: i64) -> Result<&mut Session> {
        self.initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Antigravity"))?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Antigravity session is not retained")
        })?;
        validate_binding(
            &session.agent,
            session.generation,
            agent,
            generation,
            "Antigravity",
        )?;
        Ok(session)
    }

    fn initialize(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams = decode(raw, "Invalid Antigravity initialization")?;
        let protocol = params.select_protocol()?;
        if !initialize_fields_valid(&params) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity requires a private instance directory and credential",
            ));
        }
        let instance_dir = PathBuf::from(&params.instance_dir);
        if !instance_dir.is_absolute() || !instance_dir.is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity requires an existing absolute private instance directory",
            ));
        }
        if let Some(existing) = &self.initialized {
            if existing.select_protocol()? != protocol
                || existing.instance_dir != params.instance_dir
                || existing.credential != params.credential
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Antigravity already belongs to another instance",
                ));
            }
        } else {
            self.initialized = Some(params);
        }
        serde_json::to_value(manifest(protocol))
            .map_err(|_| Error::new(ErrorCode::Internal, "Could not encode Antigravity manifest"))
    }

    fn runtime_start_readback(&self, raw: &Value) -> Result<Value> {
        let offered: Binding = decode(raw, "invalid Antigravity Runtime start readback")?;
        if self.binding.as_ref() != Some(&offered) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Runtime readback differs from its original start binding",
            ));
        }
        let Some(initialized) = &self.initialized else {
            return Ok(Value::Null);
        };
        let identity = match &offered.scope {
            eliot_core::ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => self
                .session
                .as_ref()
                .filter(|session| &session.agent == agent_id && session.generation == *generation)
                .and_then(|session| session.runtime_agent_start_identity(&offered.start_op_id)),
            eliot_core::ExecutionScope::TaskAttempt { .. } => self
                .task
                .as_ref()
                .filter(|task| task.native.is_some())
                .and_then(|task| task.session.runtime_start_identity(&offered.start_op_id)),
        };
        let Some((native_scope, native_ref)) = identity else {
            return Ok(Value::Null);
        };
        Ok(json!({
            "native_scope": native_scope,
            "native_ref": native_ref,
            "instance_dir": initialized.instance_dir,
            "manifest": manifest(initialized.select_protocol()?),
        }))
    }

    fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params = agent_start_params(raw)?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Antigravity"))?;
        // The owned reader shares the real hook directory's parent, so the
        // retained minimal-mode namespace is checked without staging hooks.
        let instance =
            crate::session::without_verbatim_prefix(Path::new(&initialized.instance_dir));
        let plan = crate::profile::Plan::new(&params, &initialized.credential, None, &instance)?;
        crate::session::hook_helper_path()?;
        plan.mcp_server_entry()?;
        let program = Path::new(&plan.launch.program);
        if !eliot_plugin::install::is_native_executable(program) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "The pinned Antigravity CLI is unavailable or cannot execute",
            )
            .with_origin(
                eliot_core::FailureOrigin::Swarm,
                "local frozen profile validation",
            ));
        }
        Ok(json!({"validated": true}))
    }

    async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params = agent_start_params(raw)?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Antigravity"))?;
        let credential = initialized.credential.clone();
        let instance_dir = PathBuf::from(&initialized.instance_dir);
        // The daemon sends agent.start exactly once per freshly spawned
        // plugin process: a bound or settled plugin never starts again.
        if self.session.is_some() || self.start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Antigravity plugin already received agent.start",
            ));
        }
        let hooks = HookServer::bind().await?;
        // Stage the dedicated hook-discovery root before planning: it is the
        // only `--add-dir` native root, and the private instance directory
        // is never exposed to the native CLI.
        let helper = crate::session::hook_helper_path()?;
        let workspace_path = params
            .workspace
            .as_deref()
            .map_or_else(PathBuf::new, PathBuf::from);
        // The bundled skill stages from the daemon-owned copy resolved
        // through the scoped integration environment; a missing copy fails the
        // start rather than starting an Agent without its skill.
        let data_dir = params
            .mcp_environment
            .as_ref()
            .and_then(serde_json::Value::as_object)
            .and_then(|environment| environment.get("ELIOT_HOME"))
            .and_then(serde_json::Value::as_str)
            .map(std::path::PathBuf::from)
            .filter(|path| path.is_absolute() && path.is_dir())
            .ok_or_else(|| {
                eliot_core::Error::new(
                    ErrorCode::NotAllowed,
                    "Antigravity skill staging requires the Agent-bound Eliot data root",
                )
            })?;
        let runtime_binding = if let Some(binding) = &self.binding {
            let offered = Binding {
                scope: eliot_core::ExecutionScope::AgentGeneration {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                },
                start_op_id: params.command_id.clone(),
                start_rev: None,
            };
            if binding != &offered {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Antigravity Agent start differs from its Runtime binding",
                ));
            }
            let journal = Journal::open(
                binding.path(runtime_journal_root(initialized)?)?,
                binding.clone(),
                false,
            )
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity Agent Runtime journal is missing",
                )
            })?;
            let daemon = self.daemon.clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Antigravity Runtime attachment monitor is missing",
                )
            })?;
            Some((journal, daemon))
        } else {
            None
        };
        if let Some((sender, limits)) = self.deadlines.as_ref().zip(params.deadlines) {
            sender.send_replace(limits);
        }
        let hook_config =
            crate::session::stage_hook_config(&instance_dir, &workspace_path, &helper, &data_dir)
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        let plan = crate::profile::Plan::new(
            &params,
            &credential,
            Some(hooks.token()),
            hook_config.root(),
        )?;
        let mcp_config = crate::mcp::install(&plan, &instance_dir)
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        // Latch before creating a native conversation: this generation
        // never starts a second process on retry.
        self.start = Some(());
        match Session::spawn(
            &params,
            &plan,
            peer,
            &credential,
            hook_config,
            hooks,
            mcp_config,
        )
        .await
        {
            Ok(session) => {
                self.session = Some(session);
                let session = self.session.as_mut().ok_or_else(|| {
                    Error::new(ErrorCode::Internal, "Antigravity session disappeared")
                })?;
                if let Some((journal, daemon)) = runtime_binding {
                    session.bind_agent_journal(journal, daemon).await;
                }
                let result = session
                    .start(&plan, peer, &credential, params.owner_rules.as_deref())
                    .await;
                match result {
                    Err(error) if error.code == ErrorCode::NativeModelUnavailable => {
                        if session.terminate(true).await.is_ok() {
                            let error = eliot_plugin::session::classify_start_failure(
                                error,
                                "antigravity",
                                "session",
                            );
                            let value = eliot_plugin::session::failed_start_value(&params, error);
                            Ok(value)
                        } else {
                            Err(Error::new(
                                ErrorCode::Unknown,
                                "Antigravity start failed and owned cleanup is unconfirmed",
                            ))
                        }
                    }
                    Err(_) if session.terminate(true).await.is_err() => Err(Error::new(
                        ErrorCode::Unknown,
                        "Antigravity start failed and owned cleanup is unconfirmed",
                    )),
                    other => other,
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: TaskAttemptStartParams = decode(raw, "invalid Antigravity Task start")?;
        params.validate()?;
        let binding = Binding::from(&params.scope);
        if self.binding.as_ref() != Some(&binding) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Task start differs from its Runtime binding",
            ));
        }
        if let Some(sender) = &self.deadlines {
            sender.send_replace(params.deadlines);
        }
        let digest = journal::digest(raw)?;
        if let Some(task) = &self.task {
            if task.start_digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Antigravity Task start ID was reused with different input",
                ));
            }
            return task.start_receipt().await;
        }
        if self.session.is_some() || self.start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Antigravity plugin already received an Agent start",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Antigravity"))?;
        let instance_dir = PathBuf::from(&initialized.instance_dir);
        let data_dir = PathBuf::from(&params.task_data_root);
        let workspace_path = PathBuf::from(&params.workspace);
        if !data_dir.is_absolute()
            || !data_dir.is_dir()
            || !workspace_path.is_absolute()
            || !workspace_path.is_dir()
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Task workspace or data root is unavailable",
            ));
        }
        let hooks = HookServer::bind().await?;
        let helper = crate::session::hook_helper_path()?;
        let hook_config =
            crate::session::stage_hook_config(&instance_dir, &workspace_path, &helper, &data_dir)
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        let mut agent_params = AgentStartParams::new(
            params.scope.attempt_id.clone(),
            params.scope.r#gen,
            params.scope.op_id.clone(),
        );
        agent_params.deadlines = Some(params.deadlines);
        agent_params.profile = Some(params.profile.clone());
        agent_params.workspace = Some(params.workspace.clone());
        agent_params.target_environment = Some(params.target_environment.clone());
        agent_params.mcp_environment = Some(json!({"ELIOT_HOME": params.task_data_root}));
        let plan = crate::profile::Plan::for_task(
            &agent_params,
            &initialized.credential,
            hooks.token(),
            hook_config.root(),
            &params,
        )?;
        let mcp_config = crate::mcp::install(&plan, &instance_dir)
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        let daemon = self.daemon.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::TransportClosed,
                "Antigravity Task Runtime attachment monitor is missing",
            )
        })?;
        let (source, publisher) = task::TaskSource::open(
            params.scope.clone(),
            runtime_journal_root(initialized)?,
            initialized.credential.clone(),
            params.task_credential.clone(),
            peer.clone(),
            daemon,
        )
        .await?;
        let session = match Session::spawn_task(
            &params,
            &agent_params,
            &plan,
            peer,
            (hook_config, hooks),
            mcp_config,
            source.clone(),
        )
        .await
        {
            Ok(session) => session,
            Err(error) => {
                publisher.abort();
                return Err(error);
            }
        };
        self.start = Some(());
        let task_runtime = task::TaskRuntime {
            scope: params.scope.clone(),
            native: None,
            start_digest: digest,
            source,
            publisher,
            initial_send: std::collections::HashMap::new(),
            current_turn: None,
            session,
        };
        self.task = Some(task_runtime);
        let task = self.task.as_mut().expect("Task Runtime was installed");
        let result = task
            .session
            .start(
                &plan,
                peer,
                &params.task_credential,
                agent_params.owner_rules.as_deref(),
            )
            .await?;
        let native_scope = result
            .get("native_scope")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Antigravity Task start did not prove its native scope",
                )
            })?
            .to_owned();
        let native_ref = result
            .get("native_ref")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Antigravity Task start did not prove its native session",
                )
            })?
            .to_owned();
        let native = TaskNativeSession {
            native_scope,
            native_ref,
        };
        native.validate()?;
        task.native = Some(native);
        task.start_receipt().await
    }

    async fn task_dispatch(&mut self, method: &str, raw: &Value) -> Result<Value> {
        let Some(task) = self.task.as_mut() else {
            return if method.ends_with("readback") {
                Ok(Value::Null)
            } else {
                Err(Error::new(
                    ErrorCode::BadState,
                    "Antigravity Task has no retained native session",
                ))
            };
        };
        match method {
            "task.start_readback" => {
                let scope: CommandScope = decode(raw, "invalid Antigravity Task start readback")?;
                task.readback(&scope)
            }
            "task.initial_send" => task.send(raw).await,
            "task.initial_readback" => task.initial_readback(raw).await,
            "task.turn_control" => task.control(raw).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity Task operation is unsupported",
            )),
        }
    }
}

fn agent_start_params(raw: &Value) -> Result<AgentStartParams> {
    let params: AgentStartParams = decode(raw, "Invalid Antigravity start")?;
    validate_identity(
        &params.agent_id,
        params.generation,
        &params.command_id,
        "Antigravity",
    )?;
    Ok(params)
}

fn runtime_journal_root(params: &InitializeParams) -> Result<&Path> {
    params
        .store_root
        .as_deref()
        .map(Path::new)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity Runtime store root is unavailable",
            )
        })
}

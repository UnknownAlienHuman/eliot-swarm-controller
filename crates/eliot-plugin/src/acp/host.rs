use eliot_core::ErrorCode;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use crate::{
    AgentCommandParams, AgentCommandVerb, AgentSnapshotParams, AgentStartParams, AgentStopParams,
    InitializeParams, Peer, PeerClient, PluginManifest, RpcRequest,
    peer::journal::{self, Binding, Journal},
    protocol::{ManifestFeatures, NativeDeleteParams, PluginProtocolVersion, stream_sources},
    session::{
        decode, ensure_dedicated_reader, ensure_reader_harness, initialize_fields_valid,
        model_catalogue_profile, not_initialized, validate_binding, validate_identity,
    },
};
use eliot_core::{
    CommandScope, Error, Result, RuntimeDeadlines, TaskAttemptStartParams, TaskNativeSession,
};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, watch},
    time::{Duration, Instant},
};

use super::{
    events::FAMILIES,
    hooks::HookServer,
    session::{DispatchOutcome, Session, unknown_steer},
    task,
    vendor::{AcpPlan, AcpVendor, OwnedNativeConfig, PlanInput, vendor},
};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);
// Preparation, native setup and admission share one start envelope.
const START_ENVELOPE: Duration = Duration::from_secs(75);
const BASE_VERBS: &[&str] = &[
    "launch",
    "resume",
    "send",
    "configure",
    "interrupt",
    "approve",
    "deny",
    "answer",
    "stop",
];
const STEER_VERBS: &[&str] = &[
    "launch",
    "resume",
    "send",
    "configure",
    "steer",
    "interrupt",
    "approve",
    "deny",
    "answer",
    "stop",
];

use super::vendor::error;

fn manifest(protocol: PluginProtocolVersion) -> PluginManifest {
    let verbs: &[&str] = if let Some(ext) = super::vendor::extensions() {
        ext.verbs
    } else if vendor().hooks.is_some() || super::vendor::settings().steer_mechanism.is_some() {
        STEER_VERBS
    } else {
        BASE_VERBS
    };
    PluginManifest::per_agent(
        vendor().harness,
        env!("CARGO_PKG_VERSION"),
        verbs,
        ManifestFeatures {
            start_requires_input: false,
            native_children: false,
            discover: vendor().inventory.is_some(),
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

struct DeferredCompletion {
    peer: PeerClient,
    request_id: Value,
    generation: i64,
    verb: AgentCommandVerb,
    outcome: Result<Value>,
}

enum Reply {
    Accepted,
    Retired,
    Closed,
}

impl Reply {
    fn closed(self) -> bool {
        matches!(self, Self::Closed)
    }
}

async fn reply(plugin: &Plugin, client: &PeerClient, id: Value, outcome: Result<Value>) -> Reply {
    if client
        .respond(id, outcome, Instant::now() + TIMEOUT)
        .await
        .is_ok()
    {
        Reply::Accepted
    } else if plugin.binding.is_some() && client.is_retired() {
        Reply::Retired
    } else {
        Reply::Closed
    }
}

/// Serve one ACP harness plugin over stdio.
pub async fn run(vendor: &'static AcpVendor) -> Result<()> {
    super::vendor::install(vendor)?;
    Peer::serve_stdio(|requests| run_attached(None, requests, None)).await
}

/// Serve one ACP harness Runtime attached to the daemon.
pub async fn run_attached_runtime(
    vendor: &'static AcpVendor,
    binding: Binding,
    requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    daemon: crate::peer::RuntimeAttachment,
) -> Result<()> {
    super::vendor::install(vendor)?;
    run_attached(Some(binding), requests, Some(daemon)).await
}

async fn run_attached(
    binding: Option<Binding>,
    requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    attachment: Option<crate::peer::RuntimeAttachment>,
) -> Result<()> {
    let mut plugin = Plugin {
        binding,
        daemon: attachment.as_ref().map(|a| a.peer.clone()),
        deadlines: attachment.as_ref().map(|a| a.deadlines.clone()),
        ..Plugin::default()
    };
    run_loop(&mut plugin, requests, attachment).await
}

async fn run_loop(
    plugin: &mut Plugin,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    attachment: Option<crate::peer::RuntimeAttachment>,
) -> Result<()> {
    let (deferred_tx, mut deferred_rx) = mpsc::channel(16);
    let mut deferred_count = 0_usize;
    let mut shutdown_requested = false;
    let mut retirement = None;
    let mut transport_closed = false;
    let mut pending_request = None;
    while !shutdown_requested || deferred_count > 0 {
        enum Next {
            DaemonLost(Result<()>),
            NativeExit,
            Request(Option<(RpcRequest, PeerClient)>),
            Deferred(Option<DeferredCompletion>),
        }
        let next = {
            tokio::select! {
                biased;
                result = crate::peer::RuntimeAttachment::wait_if_detached(attachment.as_ref()) => Next::DaemonLost(result),
                Some(request) = std::future::ready(pending_request.take()) => Next::Request(Some(request)),
                () = async {
                    match plugin.runtime_session() {
                        Some(session) => session.wait_for_native_exit().await,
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
                        .map_err(|_| error(ErrorCode::Unknown, "daemon-loss evidence timed out"))
                        .and_then(|result| result)
                } else {
                    Ok(())
                };
                if let Some(session) = plugin.runtime_session() {
                    tokio::time::timeout_at(until, session.terminate(true))
                        .await
                        .map_err(|_| {
                            error(ErrorCode::Unknown, "daemon-loss cleanup timed out")
                        })??;
                }
                outage?;
                evidence?;
                return Err(error(
                    ErrorCode::TransportClosed,
                    "Runtime daemon-loss deadline elapsed",
                ));
            }
            Next::NativeExit => {
                retirement = Some(match plugin.runtime_session() {
                    Some(session) => session.retire_native_exit().await,
                    None => Ok(()),
                });
                shutdown_requested = true;
            }
            Next::Request(Some((request, client))) => {
                if plugin.binding.is_some() && client.is_retired() {
                    continue;
                }
                let stopping = request.method == "shutdown";
                let dispatch = if request.method == "agent.snapshot" {
                    match crate::preemptible_snapshot(
                        &mut requests,
                        plugin.dispatch(&request, &client),
                    )
                    .await
                    {
                        crate::SnapshotDispatch::Ready(result) => result,
                        crate::SnapshotDispatch::Preempted(next) => {
                            if reply(
                                plugin,
                                &client,
                                request.id,
                                Err(error(
                                    ErrorCode::Busy,
                                    "snapshot was preempted by a host request",
                                )),
                            )
                            .await
                            .closed()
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
                let outcome = match dispatch {
                    Ok(DispatchOutcome::Deferred(deferred)) => {
                        let request_id = request.id;
                        let sender = deferred_tx.clone();
                        deferred_count += 1;
                        tokio::spawn(async move {
                            let outcome = match deferred.receiver.await {
                                Ok(outcome) => outcome,
                                Err(_) if deferred.verb == AgentCommandVerb::Compact => {
                                    Err(Error::new(
                                        ErrorCode::Unknown,
                                        "ACP compaction terminal was lost",
                                    ))
                                }
                                Err(_) => Ok(unknown_steer(
                                    &deferred.command_id,
                                    &deferred.turn_id,
                                    "PreInvocation response outcome is unknown",
                                )),
                            };
                            let _ = sender
                                .send(DeferredCompletion {
                                    peer: client.clone(),
                                    request_id,
                                    generation: deferred.generation,
                                    verb: deferred.verb,
                                    outcome,
                                })
                                .await;
                        });
                        continue;
                    }
                    Ok(DispatchOutcome::Immediate(value)) => Ok(value),
                    Err(e) => Err(e),
                };
                let success = outcome.is_ok();
                match reply(plugin, &client, request.id, outcome).await {
                    Reply::Retired => continue,
                    Reply::Closed => {
                        transport_closed = true;
                        break;
                    }
                    Reply::Accepted if stopping => {
                        shutdown_requested = true;
                        retirement = success.then_some(Ok(()));
                    }
                    _ => (),
                }
            }
            Next::Request(None) => break,
            Next::Deferred(Some(completion)) => {
                deferred_count -= 1;
                let outcome = plugin.settle_control(
                    completion.generation,
                    completion.verb,
                    completion.outcome,
                );
                if reply(plugin, &completion.peer, completion.request_id, outcome)
                    .await
                    .closed()
                {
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
    if let Some(result) = retirement {
        if !transport_closed {
            return result;
        }
    } else if let Some(session) = plugin.runtime_session() {
        let _ = session.terminate(true).await;
    }
    Err(crate::native_lifecycle::input_closed(vendor().label))
}

impl Plugin {
    fn runtime_session(&mut self) -> Option<&mut Session> {
        self.session
            .as_mut()
            .or_else(|| self.task.as_mut().map(|task| &mut task.session))
    }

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
            "discover" => {
                let init = self
                    .initialized
                    .as_ref()
                    .ok_or_else(|| not_initialized(vendor().label))?;
                super::probe::discover(init, &request.params)
                    .await
                    .map(DispatchOutcome::Immediate)
            }
            "quota.read" => match vendor().quota_read {
                Some(read) => read(request.params.clone())
                    .await
                    .map(DispatchOutcome::Immediate),
                None => Err(error(
                    ErrorCode::Unsupported,
                    "exposes no native quota readback",
                )),
            },
            "profile.store" => Err(error(
                ErrorCode::Unsupported,
                "exposes no verified metadata-only native-store readback",
            )),
            method @ ("native.archive" | "native.session_presence" | "model.list") => {
                let value = if let Some(ext) = super::vendor::extensions() {
                    ensure_dedicated_reader(
                        self.session.is_some() || self.start.is_some() || self.task.is_some(),
                        vendor().label,
                        method,
                    )?;
                    let init = self
                        .initialized
                        .as_ref()
                        .ok_or_else(|| not_initialized(vendor().label))?;
                    (ext.reader)(init, method, &request.params).await?
                } else if method == "model.list" {
                    self.model_list(&request.params).await?
                } else {
                    return Err(Error::new(ErrorCode::Unsupported, "No ACP archive reader"));
                };
                Ok(DispatchOutcome::Immediate(value))
            }
            "agent.models" if super::vendor::extensions().is_some() => {
                let params: crate::protocol::AgentModelsParams =
                    decode(&request.params, "Invalid session catalogue binding")?;
                let models = self
                    .bound(&params.agent_id, params.generation, None)?
                    .catalogue()
                    .await?;
                Ok(DispatchOutcome::Immediate(json!(
                    crate::protocol::AgentModelCatalogue {
                        binding: params,
                        models
                    }
                )))
            }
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
                let params: AgentCommandParams = decode(
                    &request.params,
                    &format!("Invalid {} command", super::vendor::label()),
                )?;
                self.bound(
                    &params.agent_id,
                    params.generation,
                    Some(&params.command_id),
                )?
                .command(params)
                .await
            }
            "agent.snapshot" => {
                let params: AgentSnapshotParams = decode(
                    &request.params,
                    &format!("Invalid {} snapshot", super::vendor::label()),
                )?;
                self.bound(
                    &params.agent_id,
                    params.generation,
                    Some(&params.command_id),
                )?
                .snapshot(params)
                .await
                .map(DispatchOutcome::Immediate)
            }
            "agent.stop" => {
                let params: AgentStopParams = decode(
                    &request.params,
                    &format!("Invalid {} stop", super::vendor::label()),
                )?;
                self.bound(
                    &params.agent_id,
                    params.generation,
                    Some(&params.command_id),
                )?
                .stop(params)
                .await
                .map(DispatchOutcome::Immediate)
            }
            "shutdown" => {
                let settlement = if let Some(task) = &mut self.task {
                    let scope: CommandScope = decode(
                        &request.params,
                        &format!("invalid {} Task shutdown", super::vendor::label()),
                    )?;
                    if scope.task != task.scope.task
                        || scope.r#gen != task.scope.r#gen
                        || scope.attempt_id != task.scope.attempt_id
                        || scope.rev != task.scope.rev
                    {
                        return Err(error(
                            ErrorCode::ScopeMismatch,
                            "Task shutdown names another Attempt",
                        ));
                    }
                    let stop_result = task.session.task_stop(&scope.op_id).await;
                    stop_result.and(task.source.require_settled().await)
                } else {
                    Ok(())
                };
                if let Some(session) = self.runtime_session() {
                    session.terminate(true).await?;
                }
                settlement?;
                Ok(DispatchOutcome::Immediate(json!({"state": "shutdown"})))
            }
            _ => Err(error(ErrorCode::Unsupported, "method is unconnected")),
        }
    }

    fn settle_control(
        &mut self,
        generation: i64,
        verb: AgentCommandVerb,
        outcome: Result<Value>,
    ) -> Result<Value> {
        self.session
            .as_mut()
            .ok_or_else(|| error(ErrorCode::Unknown, "session is no longer retained"))?
            .settle_control(generation, verb, outcome)
    }

    /// Read-only native model catalogue for `harness.models`, read by a
    /// dedicated reader instance with no session, turn or inference.
    async fn model_list(&self, raw: &Value) -> Result<Value> {
        let snapshot = model_catalogue_profile(
            raw,
            self.session.is_some() || self.start.is_some(),
            vendor().harness,
            vendor().label,
            false,
        )?;
        let mut snapshot = snapshot.clone();
        if let Some(environment) = raw.get("target_environment") {
            snapshot["target_environment"] = environment.clone();
        }
        (vendor().model_list)(snapshot).await
    }

    /// Delete one retained native session from a dedicated reader instance
    /// with no session, turn or inference. Used by Swarm cleanup for
    /// terminal Swarm-created Agents; raw store files are never touched.
    async fn native_delete(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.start.is_some(),
            vendor().label,
            "native.delete",
        )?;
        let params: NativeDeleteParams = decode(
            raw,
            &format!("{} native.delete params are invalid", vendor().label),
        )?;
        ensure_reader_harness(
            &params.profile,
            vendor().harness,
            vendor().label,
            "native.delete",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized(vendor().label))?;
        (vendor().native_delete)(params, initialized.credential.clone()).await
    }

    fn bound(
        &mut self,
        agent: &str,
        generation: i64,
        command: Option<&str>,
    ) -> Result<&mut Session> {
        if let Some(command) = command {
            validate_identity(agent, generation, command, super::vendor::label())?;
        }
        self.initialized
            .as_ref()
            .ok_or_else(|| not_initialized(super::vendor::label()))?;
        let session = self
            .session
            .as_mut()
            .ok_or_else(|| error(ErrorCode::NotFound, "session is not retained"))?;
        validate_binding(
            &session.agent,
            session.generation,
            agent,
            generation,
            super::vendor::label(),
        )?;
        Ok(session)
    }

    fn initialize(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams = decode(
            raw,
            &format!("Invalid {} initialization", super::vendor::label()),
        )?;
        let protocol = params.select_protocol()?;
        if !initialize_fields_valid(&params) {
            return Err(error(
                ErrorCode::Invalid,
                "requires a private instance directory and credential",
            ));
        }
        if let Some(config_file) = &params.config_file {
            crate::harness_settings::set_config_file(config_file.clone());
        }
        super::vendor::load_settings()?;
        let instance_dir = PathBuf::from(&params.instance_dir);
        if !instance_dir.is_absolute() || !instance_dir.is_dir() {
            return Err(error(
                ErrorCode::Invalid,
                "requires an existing absolute private instance directory",
            ));
        }
        if let Some(existing) = &self.initialized {
            if existing.select_protocol()? != protocol
                || existing.instance_dir != params.instance_dir
                || existing.store_root != params.store_root
                || existing.credential != params.credential
            {
                return Err(error(
                    ErrorCode::BadState,
                    "already belongs to another instance",
                ));
            }
        } else {
            self.initialized = Some(params);
        }
        serde_json::to_value(manifest(protocol)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                format!("Could not encode {} manifest", super::vendor::label()),
            )
        })
    }

    fn runtime_start_readback(&self, raw: &Value) -> Result<Value> {
        let offered: Binding = decode(
            raw,
            &format!("invalid {} Runtime start readback", super::vendor::label()),
        )?;
        if self.binding.as_ref() != Some(&offered) {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Runtime readback differs from its original start binding",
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
            .ok_or_else(|| not_initialized(vendor().label))?;
        // A dry plan over the instance directory: nothing is staged.
        let plan = (vendor().plan)(PlanInput {
            store_root: initialized.store_root.as_deref().map(Path::new),
            params: &params,
            credential: &initialized.credential,
            hook_token: None,
            root: Path::new(&initialized.instance_dir),
            task: None,
        })?;
        if vendor().hooks.is_some() {
            super::hooks::hook_helper_path()?;
        }
        plan.mcp().map(|m| m.entry()).transpose()?;
        let program = Path::new(&plan.launch().program);
        if !crate::install::is_native_executable(program) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "The pinned {} CLI is unavailable or cannot execute",
                    vendor().label
                ),
            )
            .with_origin(
                eliot_core::FailureOrigin::Swarm,
                "local frozen profile validation",
            ));
        }
        Ok(json!({"validated": true}))
    }

    async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let deadline = Instant::now() + START_ENVELOPE;
        let params = agent_start_params(raw)?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized(super::vendor::label()))?;
        let credential = initialized.credential.clone();
        let instance_dir = PathBuf::from(&initialized.instance_dir);
        crate::session::ensure_fresh_start(
            self.session.is_some() || self.start.is_some(),
            vendor().label,
        )?;
        let workspace_path = params
            .workspace
            .as_deref()
            .map_or_else(PathBuf::new, PathBuf::from);
        let runtime_binding = if let Some(binding) = &self.binding {
            let offered = Binding::from(&params);
            if binding != &offered {
                return Err(error(
                    ErrorCode::ScopeMismatch,
                    "Agent start differs from its Runtime binding",
                ));
            }
            let journal = Journal::open(
                binding.path(runtime_journal_root(initialized)?)?,
                binding.clone(),
                false,
            )
            .await?
            .ok_or_else(|| {
                error(
                    ErrorCode::SourceIntegrity,
                    "Agent Runtime journal is missing",
                )
            })?;
            let daemon = self.daemon.clone().ok_or_else(|| {
                error(
                    ErrorCode::TransportClosed,
                    "Runtime attachment monitor is missing",
                )
            })?;
            Some((journal, daemon))
        } else {
            None
        };
        if let Some((sender, limits)) = self.deadlines.as_ref().zip(params.deadlines) {
            sender.send_replace(limits);
        }
        let hooks = if vendor().hooks.is_some() {
            let data_dir = hook_data_root(&params)?;
            stage_hooks(&instance_dir, &workspace_path, &data_dir).await?
        } else {
            None
        };
        let (plan, mcp_config) = prepare_launch(
            initialized,
            &instance_dir,
            &params,
            &credential,
            hooks.as_ref(),
            None,
            deadline,
        )
        .await?;
        // Latch before creating a native conversation: this generation
        // never starts a second process on retry.
        self.start = Some(());
        let session = self.session.insert(
            Session::spawn(&params, plan.as_ref(), peer, &credential, hooks, mcp_config).await?,
        );
        if let Some((journal, daemon)) = runtime_binding {
            session.bind_agent_journal(journal, daemon).await;
        }
        let result = session
            .start(
                plan.as_ref(),
                peer,
                &credential,
                params.owner_rules.as_deref(),
                deadline,
            )
            .await;
        let Err(start_error) = result else {
            return result;
        };
        session.terminate(true).await.map_err(|_| {
            error(
                ErrorCode::Unknown,
                "start failed and owned cleanup is unconfirmed",
            )
        })?;
        if start_error.code == ErrorCode::NativeModelUnavailable {
            let classified =
                crate::session::classify_start_failure(start_error, vendor().harness, "session");
            return Ok(crate::session::failed_start_value(&params, classified));
        }
        Err(start_error)
    }

    async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let deadline = Instant::now() + START_ENVELOPE;
        let params: TaskAttemptStartParams = decode(
            raw,
            &format!("invalid {} Task start", super::vendor::label()),
        )?;
        params.validate()?;
        let binding = Binding::from(&params.scope);
        if self.binding.as_ref() != Some(&binding) {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task start differs from its Runtime binding",
            ));
        }
        if let Some(sender) = &self.deadlines {
            sender.send_replace(params.deadlines);
        }
        let digest = journal::start_digest(
            raw,
            self.task.as_ref().map(|task| task.start_digest),
            &format!("{} Task start", vendor().label),
        )?;
        if let Some(task) = &self.task {
            return task.start_receipt().await;
        }
        if self.session.is_some() || self.start.is_some() {
            return Err(error(
                ErrorCode::BadState,
                "plugin already received an Agent start",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized(super::vendor::label()))?;
        let instance_dir = PathBuf::from(&initialized.instance_dir);
        let data_dir = PathBuf::from(&params.task_data_root);
        let workspace_path = PathBuf::from(&params.workspace);
        if !data_dir.is_absolute()
            || !data_dir.is_dir()
            || !workspace_path.is_absolute()
            || !workspace_path.is_dir()
        {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task workspace or data root is unavailable",
            ));
        }
        let hooks = stage_hooks(&instance_dir, &workspace_path, &data_dir).await?;
        let mut agent_params =
            crate::session::task_launch_params(&params, &params.scope.attempt_id);
        agent_params.mcp_environment = Some(json!({"ELIOT_HOME": params.task_data_root}));
        let (plan, mcp_config) = prepare_launch(
            initialized,
            &instance_dir,
            &agent_params,
            &initialized.credential,
            hooks.as_ref(),
            Some(&params),
            deadline,
        )
        .await?;
        let daemon = self.daemon.clone().ok_or_else(|| {
            error(
                ErrorCode::TransportClosed,
                "Task Runtime attachment monitor is missing",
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
            plan.as_ref(),
            peer,
            hooks,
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
                plan.as_ref(),
                peer,
                &params.task_credential,
                agent_params.owner_rules.as_deref(),
                deadline,
            )
            .await?;
        task.native = Some(task_native(&result)?);
        task.start_receipt().await
    }

    async fn task_dispatch(&mut self, method: &str, raw: &Value) -> Result<Value> {
        let Some(task) = self.task.as_mut() else {
            return if method.ends_with("readback") {
                Ok(Value::Null)
            } else {
                Err(error(
                    ErrorCode::BadState,
                    "Task has no retained native session",
                ))
            };
        };
        match method {
            "task.start_readback" => {
                let scope: CommandScope = decode(
                    raw,
                    &format!("invalid {} Task start readback", super::vendor::label()),
                )?;
                task.readback(&scope)
            }
            "task.initial_send" => task.send(raw).await,
            "task.initial_readback" => task.initial_readback(raw).await,
            "task.turn_control" => task.control(raw).await,
            _ => Err(error(
                ErrorCode::Unsupported,
                "Task operation is unsupported",
            )),
        }
    }
}

fn not_dispatched(error: Error) -> Error {
    error.with_code(ErrorCode::NativeNotDispatched)
}

async fn stage_hooks(
    instance_dir: &Path,
    workspace: &Path,
    data_dir: &Path,
) -> Result<Option<(Box<dyn OwnedNativeConfig>, HookServer)>> {
    let Some(hook_vendor) = &vendor().hooks else {
        return Ok(None);
    };
    let server = HookServer::bind().await?;
    let config = (hook_vendor.stage)(instance_dir, workspace, data_dir).map_err(not_dispatched)?;
    Ok(Some((config, server)))
}

fn hook_data_root(params: &AgentStartParams) -> Result<PathBuf> {
    params
        .mcp_environment
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|environment| environment.get("ELIOT_HOME"))
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            error(
                ErrorCode::NotAllowed,
                "skill staging requires the Agent-bound Eliot data root",
            )
        })
}

async fn prepare_launch(
    initialized: &InitializeParams,
    instance_dir: &Path,
    params: &AgentStartParams,
    credential: &str,
    hooks: Option<&(Box<dyn OwnedNativeConfig>, HookServer)>,
    task: Option<&TaskAttemptStartParams>,
    deadline: Instant,
) -> Result<(Box<dyn AcpPlan>, Option<Box<dyn OwnedNativeConfig>>)> {
    let mut plan = (vendor().plan)(PlanInput {
        store_root: initialized.store_root.as_deref().map(Path::new),
        params,
        credential,
        hook_token: hooks.map(|(_, server)| server.token()),
        root: hook_root(hooks, instance_dir),
        task,
    })?;
    plan.prepare(deadline).await.map_err(not_dispatched)?;
    let mcp_config = plan
        .install_native_config(instance_dir)
        .map_err(not_dispatched)?;
    Ok((plan, mcp_config))
}

fn task_native(result: &Value) -> Result<TaskNativeSession> {
    let field = |key: &str, description: &str| -> Result<String> {
        result
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                error(
                    ErrorCode::NativeReadback,
                    format!("Task start did not prove its {description}"),
                )
            })
    };
    let native = TaskNativeSession {
        native_scope: field("native_scope", "native scope")?,
        native_ref: field("native_ref", "native session")?,
    };
    native.validate()?;
    Ok(native)
}

/// The staged hook-discovery root, else the private instance directory.
fn hook_root<'a>(
    hooks: Option<&'a (Box<dyn OwnedNativeConfig>, HookServer)>,
    instance_dir: &'a Path,
) -> &'a Path {
    hooks
        .and_then(|(config, _)| config.root())
        .unwrap_or(instance_dir)
}

fn agent_start_params(raw: &Value) -> Result<AgentStartParams> {
    let params: AgentStartParams =
        decode(raw, &format!("Invalid {} start", super::vendor::label()))?;
    crate::session::validate_start_identity(&params, vendor().label)?;
    Ok(params)
}

fn runtime_journal_root(params: &InitializeParams) -> Result<&Path> {
    params
        .store_root
        .as_deref()
        .map(Path::new)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            error(
                ErrorCode::SourceIntegrity,
                "Runtime store root is unavailable",
            )
        })
}

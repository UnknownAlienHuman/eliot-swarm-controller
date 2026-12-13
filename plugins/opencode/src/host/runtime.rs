use super::*;
use eliot_core::RuntimeDeadlines;

pub(super) const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Default)]
pub(super) struct OpenCodePlugin {
    pub(super) initialized: Option<Initialized>,
    pub(super) session: Option<AgentSession>,
    pub(super) failed_start: Option<FailedStart>,
    pub(super) binding: Option<Binding>,
    pub(super) daemon: Option<watch::Receiver<Option<PeerClient>>>,
    pub(super) deadlines: Option<watch::Sender<RuntimeDeadlines>>,
    original_start: Option<[u8; 32]>,
    start_response: Option<Value>,
    pub(super) task: Option<task::TaskSession>,
}

pub(super) struct Initialized {
    pub(super) protocol: eliot_plugin::protocol::PluginProtocolVersion,
    pub(super) credential: String,
    pub(super) instance_dir: String,
    pub(super) store_root: String,
}

/// One start already settled failed: the daemon retires this plugin
/// process and never re-sends agent.start.
pub(super) struct FailedStart;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionPhase {
    Ready,
    Unknown,
    Stopped,
}

pub(super) fn native_io_blocked(session: &AgentSession) -> bool {
    session.resources_proved_closed || session.stop_end_ack_proved
}

/// Identity gate and retained-session binding shared by snapshot and stop.
pub(super) fn retained_session<'a>(
    slot: &'a mut Option<AgentSession>,
    agent_id: &str,
    generation: i64,
    command_id: &str,
) -> Result<&'a mut AgentSession> {
    validate_identity(agent_id, generation, command_id, "OpenCode")?;
    let session = slot.as_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "OpenCode Agent session is not retained",
        )
    })?;
    validate_binding(
        &session.agent_id,
        session.generation,
        agent_id,
        generation,
        "OpenCode",
    )?;
    Ok(session)
}

pub(super) struct AgentSession {
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) start_command_id: String,
    pub(super) phase: SessionPhase,
    pub(super) session_id: Option<String>,
    pub(super) server: OwnedServer,
    pub(super) events: EventHandle,
    pub(super) stop_command_id: Option<String>,
    pub(super) resources_proved_closed: bool,
    pub(super) stop_end_ack_proved: bool,
    pub(super) local_provider: Option<LocalProvider>,
    pub(super) secret_policy: SecretPolicy,
}

/// A snapshot request that passed its guards: the resolved turn (if any)
/// and the proven session id.
struct SnapshotRequest {
    turn_id: Option<String>,
    session_id: String,
}

fn is_preemptible_read(method: &str) -> bool {
    matches!(method, "agent.snapshot" | "agent.models")
}

pub async fn run_opencode() -> Result<()> {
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
    // Bound the pre-start window and legacy starts without deadline evidence.
    let (deadlines, limits) = watch::channel(RuntimeDeadlines::from(
        &eliot_core::api::LimitsDefinition::default(),
    ));
    let agent_expiry = wait_for_agent_attachment_loss(binding.as_ref(), daemon.clone(), limits);
    tokio::pin!(agent_expiry);
    let mut plugin = OpenCodePlugin {
        binding: binding.clone(),
        daemon,
        deadlines: Some(deadlines),
        ..OpenCodePlugin::default()
    };
    let mut native_endpoint_retired = false;
    let mut native_retirement = Ok(());
    let mut pending_request = None;
    loop {
        let request = if let Some(request) = pending_request.take() {
            Some(request)
        } else {
            tokio::select! {
                biased;
                result = &mut agent_expiry => {
                    native_retirement = match result {
                        Ok(()) => plugin.retire_lost_agent().await,
                        Err(error) => Err(error),
                    };
                    native_endpoint_retired = true;
                    break;
                }
                result = async {
                    match (plugin.session.as_mut(), plugin.task.as_mut()) {
                        (Some(session), _) => {
                            session.server.wait_for_process_exit().await;
                            Ok(())
                        }
                        (_, Some(session)) => session.wait_for_exit().await,
                        _ => std::future::pending().await,
                    }
                } => {
                    if let Err(error) = result {
                        // The Runtime process owns the family. Its exit preserves
                        // pending source frames for the next custody readback.
                        native_retirement = Err(error);
                        native_endpoint_retired = true;
                        break;
                    }
                    let owned = match (plugin.session.as_mut(), plugin.task.as_mut()) {
                        (Some(session), _) => Some((&session.events, &mut session.server)),
                        (_, Some(session)) => Some((&session.events, &mut session.server)),
                        _ => None,
                    };
                    if let Some((events, server)) = owned {
                        let deadline = Instant::now() + RPC_TIMEOUT;
                        native_retirement = timeout_at(deadline, async {
                            events.drain_native().await?;
                            events.close().await;
                            Ok(())
                        }).await.unwrap_or_else(|_| Err(Error::new(ErrorCode::Unknown, "OpenCode native event tail settlement timed out")));
                        server.finish_diagnostics(deadline).await;
                    }
                    native_endpoint_retired = true;
                    break;
                }
                request = requests.recv() => request,
            }
        };
        let Some((request, client)) = request else {
            break;
        };
        let is_shutdown = request.method == "shutdown";
        let result = if is_preemptible_read(&request.method) {
            match eliot_plugin::preemptible_snapshot(
                &mut requests,
                plugin.dispatch(&request, &client),
            )
            .await
            {
                eliot_plugin::SnapshotDispatch::Ready(result) => result,
                eliot_plugin::SnapshotDispatch::Preempted(next) => {
                    let preempted = client
                        .respond(
                            request.id.clone(),
                            Err(Error::new(
                                ErrorCode::Busy,
                                format!("{} read was preempted by a host request", request.method),
                            )),
                            Instant::now() + RPC_TIMEOUT,
                        )
                        .await;
                    if preempted.is_err() && !detached {
                        break;
                    }
                    let Some(next) = next else { break };
                    pending_request = Some(next);
                    continue;
                }
            }
        } else {
            plugin.dispatch(&request, &client).await
        };
        let response = client
            .respond(request.id, result, Instant::now() + RPC_TIMEOUT)
            .await;
        if is_shutdown {
            // The effect has already run. A lost reply must not initiate
            // another interrupt or shutdown behind the original Stop.
            return response;
        }
        if response.is_err() && !detached {
            break;
        }
    }

    if native_endpoint_retired {
        return native_retirement;
    }
    let _ = plugin.shutdown_paths(true).await;
    Err(Error::new(
        ErrorCode::TransportClosed,
        "OpenCode plugin input closed before shutdown completed",
    ))
}

async fn wait_for_agent_attachment_loss(
    binding: Option<&Binding>,
    daemon: Option<watch::Receiver<Option<PeerClient>>>,
    mut limits: watch::Receiver<RuntimeDeadlines>,
) -> Result<()> {
    let (
        Some(Binding {
            scope: ExecutionScope::AgentGeneration { .. },
            ..
        }),
        Some(mut daemon),
    ) = (binding, daemon)
    else {
        return std::future::pending().await;
    };
    let attachment_closed = |_| {
        Error::new(
            ErrorCode::TransportClosed,
            "OpenCode Runtime attachment closed",
        )
    };
    loop {
        let connected = daemon
            .borrow_and_update()
            .as_ref()
            .is_some_and(|peer| !peer.is_retired());
        if connected {
            daemon.changed().await.map_err(attachment_closed)?;
            continue;
        }
        let lost_at = task::ActiveInstant::now()?;
        loop {
            let left = lost_at.time_left(limits.borrow_and_update().daemon_loss_ms)?;
            if left == 0 {
                // A ready reattachment or a closed watch is not an expiry.
                if daemon
                    .borrow_and_update()
                    .as_ref()
                    .is_some_and(|peer| !peer.is_retired())
                {
                    break;
                }
                if daemon.has_changed().map_err(attachment_closed)? {
                    continue;
                }
                return Ok(());
            }
            let wake = Instant::now()
                .checked_add(std::time::Duration::from_millis(left))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "OpenCode daemon-loss bound exceeds the local timer range",
                    )
                })?;
            tokio::select! {
                biased;
                changed = daemon.changed() => {
                    changed.map_err(attachment_closed)?;
                    if daemon.borrow_and_update().as_ref().is_some_and(|peer| !peer.is_retired()) {
                        break;
                    }
                }
                changed = limits.changed() => changed.map_err(attachment_closed)?,
                () = eliot_plugin::retry::wait_until(Some(wake)) => {}
            }
        }
    }
}

impl OpenCodePlugin {
    async fn retire_lost_agent(&mut self) -> Result<()> {
        // Preserve the retirement marker/result even when leader exit cannot
        // be proved. No Store ACK or drain is attempted without attachment.
        let error = self
            .record_agent_retirement()
            .await
            .err()
            .unwrap_or_else(|| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "OpenCode Agent daemon-loss deadline elapsed",
                )
            });
        if let Some(session) = self.session.as_mut()
            && session
                .server
                .terminate(true, Instant::now() + RPC_TIMEOUT)
                .await
                .is_err()
        {
            let message = format!("{}; OpenCode serve exit was not confirmed", error.message);
            return Err(error.with_message(message));
        }
        Err(error)
    }

    async fn record_agent_retirement(&self) -> Result<()> {
        if let (Some(binding), Some(instance)) = (&self.binding, &self.initialized)
            && let Some((journal, _)) = self.runtime_source(Path::new(&instance.store_root)).await?
        {
            journal
                .begin(
                    binding.start_op_id.clone(),
                    None,
                    "runtime.deadline.daemon_loss",
                    &json!({}),
                )
                .await?;
        }
        Ok(())
    }

    /// A detached Runtime may see the same start again after losing its reply.
    /// Bind before launch and replay only the original scope's native receipt.
    pub(super) fn retained_start(
        &mut self,
        offered: Binding,
        raw: &Value,
    ) -> Result<Option<Value>> {
        match &self.binding {
            None if matches!(offered.scope, ExecutionScope::AgentGeneration { .. }) => {
                return Ok(None);
            }
            Some(bound) if *bound == offered => {}
            _ => {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "OpenCode start differs from its Runtime binding",
                ));
            }
        }
        let digest = journal::digest(raw)?;
        let Some(original) = self.original_start else {
            self.original_start = Some(digest);
            return Ok(None);
        };
        if digest != original {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "OpenCode Runtime start ID was reused with different input",
            ));
        }
        if let Some(task) = &self.task {
            return task.start_receipt().map(Some);
        }
        self.start_response.clone().map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Original OpenCode Runtime start outcome is unresolved",
            )
        })
    }

    fn runtime_start_readback(&self, raw: &Value) -> Result<Value> {
        let offered: Binding = decode(raw, "invalid OpenCode Runtime start readback")?;
        if self.binding.as_ref() != Some(&offered) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Runtime readback differs from its start binding",
            ));
        }
        let Some(initialized) = &self.initialized else {
            return Ok(Value::Null);
        };
        let (native_scope, native_ref) = if let Some(task) = &self.task {
            (
                task.native.native_scope.as_str(),
                task.native.native_ref.as_str(),
            )
        } else {
            // Unknown preserves the identity only after a confirmed start.
            // A fresh slot retained to permit Stop is not an adoption receipt.
            let Some(session) = self.session.as_ref().filter(|session| {
                session.start_command_id == offered.start_op_id
                    && (session.phase == SessionPhase::Ready
                        || (session.phase == SessionPhase::Unknown
                            && self.start_response.as_ref().is_some_and(|response| {
                                response["state"] == "ready"
                                    && response["native_scope"].as_str()
                                        == Some(session.server.native_scope())
                                    && response["native_ref"].as_str()
                                        == session.session_id.as_deref()
                            })
                            && session.stop_command_id.is_none()
                            && !native_io_blocked(session)))
            }) else {
                return Ok(Value::Null);
            };
            let Some(native_ref) = session.session_id.as_ref() else {
                return Ok(Value::Null);
            };
            (session.server.native_scope(), native_ref.as_str())
        };
        let manifest = opencode_manifest().with_protocol(initialized.protocol);
        Ok(json!({"native_scope":native_scope,"native_ref":native_ref,
            "instance_dir":initialized.instance_dir,"manifest":manifest}))
    }

    async fn dispatch(&mut self, request: &RpcRequest, client: &PeerClient) -> Result<Value> {
        let result = match request.method.as_str() {
            "initialize" => self.initialize(&request.params),
            "model.list" => self.model_list(&request.params).await,
            "quota.read" => crate::quota::read(&request.params).await,
            "native.archive" => self.native_archive(&request.params, false).await,
            "native.session_presence" => self.native_archive(&request.params, true).await,
            "native.delete" => self.native_delete(&request.params).await,
            "agent.validate_start" => self.validate_start(&request.params),
            "agent.start" => {
                let result = Box::pin(self.start(&request.params, client)).await;
                if self.binding.is_some()
                    && let Ok(value) = &result
                {
                    self.start_response = Some(value.clone());
                }
                result
            }
            "runtime.start_readback" => self.runtime_start_readback(&request.params),
            "agent.command" => self.command(&request.params).await,
            "agent.models" => self.session_models(&request.params).await,
            "agent.snapshot" => self.snapshot(&request.params).await,
            "agent.stop" => self.stop(&request.params).await,
            "task.start" => Box::pin(self.task_start(&request.params, client)).await,
            "task.start_readback"
            | "task.initial_readback"
            | "task.initial_send"
            | "task.turn_control" => self.task_dispatch(&request.method, &request.params).await,
            "shutdown" => self.shutdown_paths(false).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode plugin method is not implemented",
            )),
        };
        let Some(session) = self.session.as_ref() else {
            return result;
        };
        // The attached error names the plugin method and the value's own
        // reason: an empty harness tail stays honest (empty text), but the
        // outcome still says which plugin method produced it and with what
        // reason.
        attach_reply_diagnostics(
            result,
            &request.method,
            "OpenCode",
            |error| session.server.diagnostic_error(error),
            |value| {
                Error::new(
                    ErrorCode::Unknown,
                    value
                        .get("reason")
                        .and_then(Value::as_str)
                        .filter(|reason| !reason.trim().is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| {
                            format!("OpenCode {} produced an uncertain outcome", request.method)
                        }),
                )
                .with_where(format!("plugin.opencode.command.{}", request.method))
            },
        )
    }

    fn initialize(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams =
            decode(raw, "OpenCode plugin initialize params are invalid")?;
        let store_root = params.store_root.clone().unwrap_or_default();
        let protocol = params.select_protocol()?;
        if !initialize_fields_valid(&params)
            || params.store_root.is_none()
            || !Path::new(&store_root).is_absolute()
            || store_root.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "OpenCode plugin initialize requires a private instance directory, absolute store root, and credential",
            ));
        }
        if let Some(existing) = &self.initialized {
            if existing.protocol != protocol
                || existing.credential != params.credential
                || existing.instance_dir != params.instance_dir
                || existing.store_root != store_root
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "OpenCode plugin is already initialized for another instance",
                ));
            }
        } else {
            self.initialized = Some(Initialized {
                protocol,
                credential: params.credential,
                instance_dir: params.instance_dir,
                store_root,
            });
        }
        serde_json::to_value(opencode_manifest().with_protocol(protocol)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "OpenCode plugin manifest could not be encoded",
            )
        })
    }

    pub(super) async fn runtime_source(
        &self,
        root: &Path,
    ) -> Result<Option<(Journal, watch::Receiver<Option<PeerClient>>)>> {
        let Some(binding) = self.binding.as_ref() else {
            return Ok(None);
        };
        let daemon = self.daemon.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::TransportClosed,
                "OpenCode Runtime attachment monitor is missing",
            )
        })?;
        let journal = Journal::open(binding.path(root)?, binding.clone(), false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "OpenCode Runtime start journal is missing",
                )
            })?;
        Ok(Some((journal, daemon)))
    }

    async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentSnapshotParams =
            decode(raw, "OpenCode agent.snapshot params are invalid")?;
        let session = retained_session(
            &mut self.session,
            &params.agent_id,
            params.generation,
            &params.command_id,
        )?;
        let event_status = match session.events.current_status().await {
            Ok(status) => status,
            Err(_) => {
                return unknown_snapshot(&params, "OpenCode event status is unavailable");
            }
        };
        if let Some(receipt) = Self::snapshot_stop_receipt(session, &params, &event_status) {
            return Ok(receipt);
        }
        if native_io_blocked(session) {
            // Closed resources block new native I/O regardless of the last
            // semantic phase; an Unknown-phase session with a proved exit
            // never gets a readback/reply/interrupt write after closure.
            return unknown_snapshot(
                &params,
                "OpenCode native resources are closed; native readback is unavailable",
            );
        }
        let request = match Self::resolve_snapshot_request(session, &params, &event_status) {
            Ok(request) => request,
            Err(reason) => return unknown_snapshot(&params, reason),
        };
        let deadline = Instant::now() + RPC_TIMEOUT;
        if !session
            .server
            .http()
            .get_session(&request.session_id, deadline)
            .await
            .is_ok_and(|native| native.id == request.session_id)
        {
            return unknown_snapshot(
                &params,
                "OpenCode session readback did not prove the exact owned session",
            );
        }
        let native_turn = if let Some(input) = event_status.turn_input.as_ref().filter(|input| {
            request.turn_id.as_deref() == Some(input.turn_id.as_str())
                && params.command_id == input.command_id
                && event_status
                    .active_turn_id
                    .as_ref()
                    .is_none_or(|active| active == &input.turn_id)
        }) {
            events::read_turn_messages(session.server.http(), &request.session_id, input, deadline)
                .await
                .ok()
                .filter(|readback| {
                    !matches!(readback, events::TurnReadback::Running)
                        || event_status.active_turn_id.as_deref() == Some(input.turn_id.as_str())
                })
        } else {
            None
        };
        let turn_evidence = native_turn
            .as_ref()
            .map(|_| "GET /api/session/{id}+GET /api/session/{id}/message");
        let active_turn = if matches!(&native_turn, Some(events::TurnReadback::Terminal(_))) {
            None
        } else {
            event_status.active_turn_id.clone()
        };
        let last_turn = match native_turn {
            Some(events::TurnReadback::Running) => json!({
                "command_id": params.command_id,
                "turn_id": request.turn_id,
                "status": "inProgress",
                "terminal": false,
            }),
            Some(events::TurnReadback::Terminal(terminal)) => {
                let mut turn = json!({
                    "command_id": params.command_id,
                    "turn_id": request.turn_id,
                    "status": terminal.outcome,
                    "terminal": true,
                    "final_text": null,
                    "native_error": terminal.idle_error.map(|error| error.message),
                });
                if let Some(text) = terminal.final_text {
                    eliot_plugin::session::attach_final_text(
                        &mut turn,
                        &session.secret_policy.redact_text(&text),
                    );
                }
                turn
            }
            None => match Self::snapshot_turn_facts(
                &event_status,
                &params,
                request.turn_id.as_deref(),
                &session.start_command_id,
                session.stop_command_id.as_deref(),
            ) {
                Ok(facts) => serde_json::to_value(facts).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "OpenCode turn snapshot could not be encoded",
                    )
                })?,
                Err(reason) => return unknown_snapshot(&params, reason),
            },
        };
        let state = if active_turn.is_some() {
            "busy"
        } else {
            "idle"
        };
        let result_known = last_turn["final_text"].is_string();
        Ok(json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": state,
            "native_scope": session.server.native_scope(),
            "native_ref": request.session_id,
            "active_turn": active_turn,
            "last_turn": last_turn,
            "turn_evidence": turn_evidence,
            "batch_unknown": event_status.batch_unknown,
            "source_unknown": event_status.source_unknown,
            "result_known": result_known,
        }))
    }

    /// Snapshot phase 1, stop receipt: the stop command's own snapshot after
    /// its stop applied.
    fn snapshot_stop_receipt(
        session: &AgentSession,
        params: &AgentSnapshotParams,
        event_status: &EventStatus,
    ) -> Option<Value> {
        if session.stop_command_id.as_deref() == Some(params.command_id.as_str())
            && session.phase == SessionPhase::Stopped
            && params.turn_id.is_none()
        {
            let native_ref = session
                .session_id
                .clone()
                .or_else(|| event_status.session_id.clone());
            return Some(json!({
                "agent_id": params.agent_id,
                "generation": params.generation,
                "command_id": params.command_id,
                "state": "stopped",
                "native_scope": session.server.native_scope(),
                "native_ref": native_ref,
                "active_turn": null,
                "last_turn": event_status.last_turn,
                "batch_unknown": event_status.batch_unknown,
                "source_unknown": event_status.source_unknown,
            }));
        }
        None
    }

    /// Snapshot phase 2, guards: resolve the requested turn and prove the
    /// read. `Err(reason)` renders as an unknown snapshot with that reason.
    fn resolve_snapshot_request(
        session: &AgentSession,
        params: &AgentSnapshotParams,
        event_status: &EventStatus,
    ) -> std::result::Result<SnapshotRequest, &'static str> {
        let turn_id = params.turn_id.as_deref().map(str::to_owned);
        if session.phase == SessionPhase::Stopped {
            return Err("OpenCode native server is stopped; native readback is unavailable");
        }
        let Some(session_id) = session
            .session_id
            .as_deref()
            .or(event_status.session_id.as_deref())
        else {
            return Err("OpenCode session identity was not acknowledged");
        };
        Ok(SnapshotRequest {
            turn_id,
            session_id: session_id.to_owned(),
        })
    }

    /// The requested turn from the committed stream fold. Only the native
    /// session's start and stop commands can request session-level facts.
    fn snapshot_turn_facts(
        event_status: &EventStatus,
        params: &AgentSnapshotParams,
        turn_id: Option<&str>,
        start_command_id: &str,
        stop_command_id: Option<&str>,
    ) -> std::result::Result<Option<TurnFacts>, &'static str> {
        match turn_id {
            Some(requested) => {
                if event_status.active_turn_id.as_deref() == Some(requested) {
                    Ok(Some(TurnFacts {
                        command_id: params.command_id.clone(),
                        turn_id: requested.to_owned(),
                        status: None,
                        final_text: None,
                        terminal: false,
                    }))
                } else if event_status
                    .last_turn
                    .as_ref()
                    .is_some_and(|turn| turn.turn_id == requested)
                {
                    Ok(event_status.last_turn.clone())
                } else {
                    Err("OpenCode readback did not prove the exact requested turn")
                }
            }
            None if params.command_id == start_command_id
                || stop_command_id == Some(params.command_id.as_str()) =>
            {
                Ok(event_status.last_turn.clone())
            }
            None => Err("OpenCode command has no exact native turn association"),
        }
    }

    async fn stop(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentStopParams = decode(raw, "OpenCode agent.stop params are invalid")?;
        let session = retained_session(
            &mut self.session,
            &params.agent_id,
            params.generation,
            &params.command_id,
        )?;
        // Latch once before native I/O. An uncertain close is never replayed.
        if begin_stop(
            &mut session.stop_command_id,
            session.phase == SessionPhase::Stopped,
            &params.command_id,
            "OpenCode",
        )? {
            return Ok(json!({"state": "applied"}));
        }
        // The router owns interrupt and the wait. The adapter closes the
        // native source while the daemon owns process custody.
        terminate_session(session, false).await?;
        Ok(json!({"state": "applied"}))
    }

    async fn shutdown_paths(&mut self, best_effort: bool) -> Result<Value> {
        if self.task.is_some() {
            return eliot_plugin::session::shutdown_session(
                self.task.as_mut(),
                best_effort,
                async |task| task.stop(best_effort).await,
                async |task| task.events.close().await,
            )
            .await;
        }
        eliot_plugin::session::shutdown_session(
            self.session.as_mut(),
            best_effort,
            async |session| {
                // Shutdown with proved resource closure ends the owned path
                // without replaying native control. An already-acked End is
                // likewise never repeated.
                if session.phase == SessionPhase::Stopped || session.resources_proved_closed {
                    Ok(())
                } else {
                    terminate_session(session, true).await
                }
            },
            async |session| {
                session.events.close().await;
            },
        )
        .await
    }
}

impl OwnedServer {
    pub(super) async fn verify_retention(&self, id: &str, deadline: Instant) -> Result<()> {
        if !id.is_empty() && self.http().get_session(id, deadline).await?.id == id {
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::Unknown,
            "OpenCode session retention was not confirmed",
        ))
    }
}

/// Preserve the exact native session for resume and drain its event source.
/// The daemon owns the server's process exit after an ordinary stop.
async fn terminate_session(session: &mut AgentSession, force: bool) -> Result<()> {
    use eliot_plugin::session::{RetainedStopStep, stop_retained_session};

    let deadline = Instant::now() + RPC_TIMEOUT;
    let result = stop_retained_session("OpenCode", force, async |step| match step {
        RetainedStopStep::Begin => session.events.begin_stop().await,
        RetainedStopStep::VerifyRetention => {
            session
                .server
                .verify_retention(session.session_id.as_deref().unwrap_or_default(), deadline)
                .await
        }
        RetainedStopStep::Drain | RetainedStopStep::End => {
            let result = match step {
                RetainedStopStep::Drain => session.events.drain_stop().await,
                _ => session.events.end_stop().await,
            };
            if result.is_ok() {
                session.stop_end_ack_proved = true;
            }
            result
        }
        RetainedStopStep::Process => {
            let exit = session.server.terminate_leader(force, deadline).await;
            if exit.is_ok() {
                session.resources_proved_closed = true;
            }
            exit
        }
        RetainedStopStep::Diagnostics => {
            session.server.finish_diagnostics(deadline).await;
            Ok(())
        }
    })
    .await;
    session.phase = if result.is_ok() {
        SessionPhase::Stopped
    } else {
        SessionPhase::Unknown
    };
    result
}

fn opencode_manifest() -> PluginManifest {
    PluginManifest::per_agent(
        "opencode",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "configure",
            "compact",
            "models",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "answer",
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

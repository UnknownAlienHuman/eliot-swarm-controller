use super::*;
use eliot_core::StderrSnapshot;
use eliot_plugin::session::{
    attach_reply_diagnostics, begin_stop, initialize_fields_valid, shutdown_session,
    stop_owned_session,
};
use eliot_plugin::{AgentStopParams, InitializeParams, Peer, RpcRequest};
use tokio::sync::mpsc;

const STOP_SETTLEMENT_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);
const STOP_RESPONSE_RESERVE: std::time::Duration = std::time::Duration::from_secs(5);

fn request_deadline(received_at: Instant) -> Instant {
    received_at + RPC_TIMEOUT
}

enum HostLoopEvent {
    Request(Option<(RpcRequest, PeerClient)>),
    NativeExit,
    ContainRuntime,
    DaemonLost(Result<()>),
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
    // Bound the pre-start window and legacy starts without deadline evidence.
    let (deadlines, limits) = watch::channel(eliot_core::RuntimeDeadlines::from(
        &eliot_core::api::LimitsDefinition::default(),
    ));
    let outage = watch_muse_attachment(daemon.clone(), limits);
    tokio::pin!(outage);
    let mut plugin = MusePlugin {
        binding,
        daemon,
        deadlines: Some(deadlines),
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
    mut limits: watch::Receiver<eliot_core::RuntimeDeadlines>,
) -> Result<()> {
    let Some(mut attachment) = attachment else {
        return std::future::pending().await;
    };
    let attachment_closed = |_| {
        Error::new(
            ErrorCode::TransportClosed,
            "Muse Runtime attachment monitor closed",
        )
    };
    loop {
        let online = attachment
            .borrow_and_update()
            .as_ref()
            .is_some_and(|peer| !peer.is_retired());
        if online {
            attachment.changed().await.map_err(attachment_closed)?;
            continue;
        }
        let lost = crate::events::task::ActiveInstant::now()?;
        loop {
            let limit = limits.borrow_and_update().daemon_loss_ms;
            let left = limit.saturating_sub(lost.elapsed_ms()?);
            if left == 0 {
                if attachment
                    .borrow_and_update()
                    .as_ref()
                    .is_some_and(|peer| !peer.is_retired())
                {
                    break;
                }
                if attachment.has_changed().map_err(attachment_closed)? {
                    continue;
                }
                return Err(Error::new(
                    ErrorCode::TransportClosed,
                    "Muse Runtime daemon-loss deadline elapsed",
                ));
            }
            let wake = Instant::now()
                .checked_add(std::time::Duration::from_millis(left))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "Muse daemon-loss bound exceeds the local timer range",
                    )
                })?;
            tokio::select! {
                biased;
                changed = attachment.changed() => {
                    changed.map_err(attachment_closed)?;
                    if attachment.borrow_and_update().as_ref().is_some_and(|peer| !peer.is_retired()) {
                        break;
                    }
                }
                changed = limits.changed() => changed.map_err(attachment_closed)?,
                () = eliot_plugin::retry::wait_until(Some(wake)) => {}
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

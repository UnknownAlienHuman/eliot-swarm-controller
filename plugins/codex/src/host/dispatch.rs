use super::*;

pub(super) const RPC_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct CodexPlugin {
    pub(super) initialized: Option<Initialized>,
    pub(super) session: Option<AgentSession>,
    pub(super) pending_resume: Option<Box<PreparedThread>>,
    pub(super) failed_start: Option<FailedStart>,
    pub(super) task_session: Option<TaskSession>,
    pub(super) attachment: Option<eliot_plugin::peer::RuntimeAttachment>,
}

pub(super) struct Initialized {
    protocol: eliot_plugin::protocol::PluginProtocolVersion,
    pub(super) credential: String,
    pub(super) instance_dir: String,
    pub(super) journal_root: Option<PathBuf>,
    pub(super) discovery_only: bool,
}

/// One start already settled failed: the daemon retires this plugin process
/// and never re-sends agent.start.
pub(super) struct FailedStart;

#[derive(Clone, Copy)]
enum RuntimeStartView {
    Identity,
    Replay,
}

pub(super) async fn wait_task_events(actor: Option<&mut JoinHandle<Result<()>>>) -> Result<()> {
    match actor {
        Some(actor) => actor.await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Task fact source exited without a result",
            )
        })?,
        None => std::future::pending().await,
    }
}

async fn wait_agent_deadlines(guard: Option<&mut AgentDeadlineGuard>) -> Result<()> {
    match guard {
        Some(guard) => (&mut guard.worker).await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Codex Agent deadline worker exited without a result",
            )
        })?,
        None => std::future::pending().await,
    }
}

pub async fn run_codex() -> Result<()> {
    let peer = Peer::stdio();
    let (request_tx, requests) = mpsc::channel(16);
    let (mut driver, attachment) = eliot_plugin::peer::RuntimeAttachment::channel();
    let client = peer.client();
    let reader = tokio::spawn(async move {
        driver.forward(peer, request_tx).await;
        driver.accept::<()>(std::future::pending()).await
    });
    let result = run_attached(None, requests, attachment, Some(client)).await;
    reader.abort();
    let _ = reader.await;
    result
}

/// The compaction reservation key when this request starts a compact
/// verb run: preempting it must release the gate it will hold.
fn compact_reservation_id(request: &RpcRequest) -> Option<String> {
    if !eliot_plugin::is_compact_command(request) {
        return None;
    }
    request
        .params
        .get("command_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

pub(crate) async fn run_attached(
    binding: Option<eliot_plugin::peer::journal::Binding>,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    attachment: eliot_plugin::peer::RuntimeAttachment,
    stdio_attachment: Option<PeerClient>,
) -> Result<()> {
    let detached = binding.is_some();
    let mut plugin = CodexPlugin {
        attachment: Some(attachment.clone()),
        ..Default::default()
    };
    let mut completed_shutdown = false;
    let mut native_endpoint_retired = false;
    let mut native_retirement = Ok(());
    let mut pending_request = None;
    let mut original_start = None;
    let initial_start_deadline = detached.then(|| Instant::now() + Duration::from_secs(60));
    'run: loop {
        let had_task_session = plugin.task_session.is_some();
        let request = if let Some(request) = pending_request.take() {
            Some(request)
        } else {
            // Started sessions settle through their existing deadline worker
            // or Task fact actor. Failed and legacy starts may have neither.
            let no_monitor = plugin
                .session
                .as_ref()
                .is_none_or(|s| s.deadlines.is_none())
                && plugin
                    .task_session
                    .as_ref()
                    .is_none_or(|s| s.event_actor.is_none());
            let (agent_transport, agent_deadlines) = plugin
                .session
                .as_mut()
                .map(|session| (&mut session.native.transport, session.deadlines.as_mut()))
                .unzip();
            let (task_transport, task_events) = plugin
                .task_session
                .as_mut()
                .map(|session| (&mut session.native.transport, session.event_actor.as_mut()))
                .unzip();
            tokio::select! {
                biased;
                _ = attachment.wait_for_loss(), if detached && no_monitor => break,
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(
                    agent_transport
                ) => {
                    if let Some(session) = plugin.session.as_mut() {
                        native_retirement = drain_agent_runtime(session).await;
                    }
                    native_endpoint_retired = true;
                    break;
                }
                result = wait_agent_deadlines(agent_deadlines.flatten()) => {
                    if let Some(session) = plugin.session.as_mut() {
                        let stopped = retire_agent_runtime(session).await;
                        native_retirement = result.and(stopped);
                    }
                    native_endpoint_retired = true;
                    break;
                }
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(
                    task_transport
                ) => {
                    if let Some(mut session) = plugin.task_session.take()
                        && let Some(actor) = session.event_actor.as_mut()
                    {
                        native_retirement = eliot_plugin::native_lifecycle::drain_native_exit(
                            &mut session.native.transport,
                            wait_task_events(Some(actor)),
                        ).await;
                    }
                    native_endpoint_retired = true;
                    break;
                }
                result = wait_task_events(task_events.flatten()) => {
                    if let Some(mut session) = plugin.task_session.take() {
                        let _ = session.native.terminate(true, Instant::now() + RPC_TIMEOUT).await;
                    }
                    native_retirement = result;
                    native_endpoint_retired = true;
                    break;
                }
                request = requests.recv() => request,
                () = eliot_plugin::retry::wait_until(initial_start_deadline), if detached && original_start.is_none() => {
                    break;
                }
            }
        };
        let Some((request, client)) = request else {
            break;
        };
        if !detached && attachment.peer.borrow().is_none() {
            break;
        }
        if client.is_retired() {
            if detached {
                continue;
            }
            break;
        }
        let is_shutdown = request.method == "shutdown";
        let result = if request.method == "runtime.start_readback" {
            plugin.runtime_start_readback(
                binding.as_ref(),
                &request.params,
                RuntimeStartView::Identity,
            )
        } else if let Some(command_id) = compact_reservation_id(&request) {
            // Boxed (not stack-pinned) so dropping the task on preemption
            // ends its plugin borrow and the gate cleanup below compiles.
            let mut task = Box::pin(plugin.dispatch(&request, &client));
            loop {
                match eliot_plugin::poll_control(&mut requests, task.as_mut(), |(request, _)| {
                    eliot_plugin::is_control_request(request)
                })
                .await
                {
                    eliot_plugin::ControlPoll::Ready(result) => break result,
                    eliot_plugin::ControlPoll::Preempted(next) => {
                        drop(task);
                        if let Some(session) = plugin.session.as_mut() {
                            let _ = session.events.clear_compaction(command_id).await;
                        }
                        let preempted = client
                            .respond(
                                request.id.clone(),
                                Err(Error::new(
                                    ErrorCode::Busy,
                                    "compact was preempted by host control; retry the request",
                                )),
                                Instant::now() + RPC_TIMEOUT,
                            )
                            .await;
                        if preempted.is_err() && !detached {
                            break 'run;
                        }
                        let Some(next) = next else { break 'run };
                        pending_request = Some(next);
                        continue 'run;
                    }
                    eliot_plugin::ControlPoll::Busy((other, other_client)) => {
                        if other_client
                            .respond(
                                other.id,
                                Err(Error::new(
                                    ErrorCode::Busy,
                                    "plugin is busy with compaction; retry the request",
                                )),
                                Instant::now() + RPC_TIMEOUT,
                            )
                            .await
                            .is_err()
                            && !detached
                        {
                            break 'run;
                        }
                    }
                }
            }
        } else if request.method == "agent.snapshot" {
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
                                "status snapshot was preempted by a host request",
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
            match plugin.retained_start(binding.as_ref(), &request, &mut original_start) {
                Ok(Some(result)) => Ok(result),
                Ok(None) => plugin.dispatch(&request, &client).await,
                Err(error) => Err(error),
            }
        };
        let task_shutdown_error = if is_shutdown && had_task_session {
            result.as_ref().err().cloned()
        } else {
            None
        };
        let response = client
            .respond(request.id, result, Instant::now() + RPC_TIMEOUT)
            .await;
        if is_shutdown {
            if had_task_session {
                native_retirement = task_shutdown_error.map_or(response, Err);
                native_endpoint_retired = true;
            } else {
                completed_shutdown = response.is_ok();
            }
            break;
        }
        if response.is_err() && !detached {
            break;
        }
    }

    if !completed_shutdown && !native_endpoint_retired {
        if let Some(client) = stdio_attachment {
            requests.close();
            client.retire();
        }
        if let Some(mut session) = plugin.task_session.take() {
            native_retirement = tokio::select! {
                result = wait_task_events(session.event_actor.as_mut()) => {
                    let stopped = session.native.terminate(true, Instant::now() + RPC_TIMEOUT).await;
                    result.and(stopped.map(|_| ()))
                }
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(Some(&mut session.native.transport)) => {
                    if let Some(actor) = session.event_actor.as_mut() {
                        eliot_plugin::native_lifecycle::drain_native_exit(
                            &mut session.native.transport,
                            wait_task_events(Some(actor)),
                        ).await
                    } else {
                        Ok(())
                    }
                }
            };
            native_endpoint_retired = true;
        } else if let Some(session) = plugin.session.as_mut()
            && session.deadlines.is_some()
        {
            native_retirement = tokio::select! {
                () = eliot_plugin::native_lifecycle::wait_for_native_exit(Some(&mut session.native.transport)) => {
                    drain_agent_runtime(session).await
                }
                result = wait_agent_deadlines(session.deadlines.as_mut()) => {
                    let stopped = retire_agent_runtime(session).await;
                    result.and(stopped)
                }
            };
            native_endpoint_retired = true;
        } else {
            let _ = plugin.shutdown_all(None, true).await;
        }
    }
    if native_endpoint_retired {
        native_retirement
    } else if completed_shutdown {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::TransportClosed,
            "Codex plugin input closed before shutdown completed",
        ))
    }
}

fn validate_runtime_start(
    binding: Option<&eliot_plugin::peer::journal::Binding>,
    request: &RpcRequest,
) -> Result<()> {
    let Some(binding) = binding else {
        return Ok(());
    };
    let offered = match request.method.as_str() {
        "agent.start" => {
            let params: AgentStartParams = decode(&request.params, "invalid Runtime Agent start")?;
            Binding {
                scope: eliot_core::ExecutionScope::AgentGeneration {
                    agent_id: params.agent_id,
                    generation: params.generation,
                },
                start_op_id: params.command_id,
                start_rev: None,
            }
        }
        "task.start" => {
            let params: TaskAttemptStartParams =
                decode(&request.params, "invalid Runtime Task start")?;
            Binding::from(&params.scope)
        }
        _ => return Ok(()),
    };
    if &offered != binding {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "start is not bound to this Runtime",
        ));
    }
    Ok(())
}

impl CodexPlugin {
    fn retained_start(
        &self,
        binding: Option<&eliot_plugin::peer::journal::Binding>,
        request: &RpcRequest,
        original_start: &mut Option<[u8; 32]>,
    ) -> Result<Option<Value>> {
        let Some(binding) = binding else {
            return Ok(None);
        };
        if !matches!(request.method.as_str(), "agent.start" | "task.start") {
            return Ok(None);
        }
        validate_runtime_start(Some(binding), request)?;
        let digest = eliot_plugin::peer::journal::digest(&request.params)?;
        if let Some(original) = original_start {
            if *original != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Runtime start ID was reused with different input",
                ));
            }
            let params = serde_json::to_value(binding)
                .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime start binding"))?;
            let result =
                self.runtime_start_readback(Some(binding), &params, RuntimeStartView::Replay)?;
            if result.is_null() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Original Runtime start outcome is unresolved",
                ));
            }
            return Ok(Some(result));
        }
        *original_start = Some(digest);
        Ok(None)
    }

    fn runtime_start_readback(
        &self,
        binding: Option<&eliot_plugin::peer::journal::Binding>,
        params: &Value,
        view: RuntimeStartView,
    ) -> Result<Value> {
        let offered: eliot_plugin::peer::journal::Binding =
            decode(params, "invalid Runtime start readback")?;
        if binding != Some(&offered) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "readback is not bound to this Runtime start",
            ));
        }
        let Some(initialized) = &self.initialized else {
            return Ok(Value::Null);
        };
        let instance_dir = &initialized.instance_dir;
        let manifest = codex_manifest().with_protocol(initialized.protocol);
        if let Some(session) = self.session.as_ref().filter(|session| {
            // A retained failed start also has a session slot, but only
            // an acknowledged, settings-verified start records this plan.
            // Identity readback never settles a later command or a start replay.
            let retained_identity = matches!(view, RuntimeStartView::Identity)
                && session.phase == SessionPhase::Unknown
                && session.restart.is_some()
                && session.stop_command_id.is_none()
                && !session.native.transport.process_exit_observed()
                && *session.native.stream_state().borrow() == StreamState::Open
                && !session.native_scope.is_empty()
                && session
                    .thread_id
                    .as_ref()
                    .is_some_and(|thread| !thread.is_empty())
                && matches!(
                    &offered.scope,
                    eliot_core::ExecutionScope::AgentGeneration { agent_id, generation }
                        if agent_id == &session.agent_id && *generation == session.generation
                );
            session.start_command_id == offered.start_op_id
                && (session.phase == SessionPhase::Ready || retained_identity)
        }) && let Some(thread) = &session.thread_id
        {
            return Ok(
                json!({"native_scope":session.native_scope, "native_ref":thread, "instance_dir":instance_dir, "manifest":manifest}),
            );
        }
        if let Some(session) = self.task_start_subject(&offered) {
            // A pinned identity alone cannot acknowledge start or authorize input.
            if session.event_actor.is_none() {
                return match view {
                    RuntimeStartView::Identity => Ok(Value::Null),
                    RuntimeStartView::Replay => Err(Error::new(
                        ErrorCode::Unknown,
                        "Codex Task thread is retained but start readiness is unconfirmed",
                    )),
                };
            }
            return Ok(
                json!({"native_scope":session.native_scope, "native_ref":session.native_ref, "instance_dir":instance_dir, "manifest":manifest}),
            );
        }
        Ok(Value::Null)
    }

    async fn dispatch(&mut self, request: &RpcRequest, client: &PeerClient) -> Result<Value> {
        if self
            .initialized
            .as_ref()
            .is_some_and(|initialized| initialized.discovery_only)
            && !matches!(
                request.method.as_str(),
                "discover" | "discover.initialize" | "shutdown"
            )
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "credentialless Codex reader only supports discovery and shutdown",
            ));
        }
        let result = match request.method.as_str() {
            "initialize" => self.initialize(&request.params),
            "discover.initialize" => self.initialize_discovery(&request.params),
            "discover" => self.discover(&request.params).await,
            "profile.store" => self.profile_store(&request.params).await,
            "model.list" => self.model_list(&request.params).await,
            "quota.read" => self.quota_read(&request.params).await,
            "native.archive" => self.native_archive(&request.params).await,
            "native.session_presence" => self.native_session_presence(&request.params).await,
            "native.unarchive" => self.native_unarchive(&request.params).await,
            "native.delete" => self.native_delete(&request.params).await,
            "native.turn_evidence" => crate::history::read(&request.params).await,
            "task.turn_evidence" => self.task_turn_evidence(&request.params).await,
            "task.hooks.qualify" => self.task_hooks_qualify(&request.params).await,
            "agent.validate_start" => self.validate_start(&request.params),
            "agent.start" => Box::pin(self.start(&request.params, client)).await,
            "task.start" => Box::pin(self.task_start(&request.params, client)).await,
            "task.start_readback" => self.task_start_readback(&request.params),
            "task.initial_send" => self.task_initial_send(&request.params, client).await,
            "task.check_effort" => self.task_check_effort(&request.params).await,
            "task.initial_readback" => self.task_detector_readback(&request.params).await,
            "task.turn_control" => self.task_turn_control(&request.params).await,
            "agent.start.continue" => Box::pin(self.continue_start(&request.params)).await,
            "agent.command" => self.command(&request.params, client).await,
            "agent.snapshot" => self.snapshot(&request.params).await,
            "agent.stop" => self.stop(&request.params).await,
            "shutdown" => self.shutdown(&request.params).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Codex plugin method is not implemented",
            )),
        };
        let Some(session) = self.session.as_ref() else {
            return result;
        };
        attach_reply_diagnostics(
            result,
            &request.method,
            "Codex",
            |error| session.native_client.diagnostic_error(error),
            |_| Error::new(ErrorCode::Unknown, ""),
        )
    }

    fn initialize(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams = decode(raw, "Codex plugin initialize params are invalid")?;
        if !initialize_fields_valid(&params) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex plugin initialize requires a private instance directory, and credential",
            ));
        }
        self.initialize_instance(params, false)
    }

    fn initialize_discovery(&mut self, raw: &Value) -> Result<Value> {
        let params: InitializeParams =
            decode(raw, "Codex discovery initialize params are invalid")?;
        if !params.credential.is_empty() || params.instance_dir.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex discovery initialize requires a private instance directory and no credential",
            ));
        }
        if self.session.is_some() || self.task_session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex discovery initialize is unavailable after session setup",
            ));
        }
        self.initialize_instance(params, true)
    }

    fn initialize_instance(
        &mut self,
        params: InitializeParams,
        discovery_only: bool,
    ) -> Result<Value> {
        let protocol = params.select_protocol()?;
        let journal_root = params.store_root.map(PathBuf::from);
        if let Some(existing) = &self.initialized {
            if existing.protocol != protocol
                || existing.credential != params.credential
                || existing.instance_dir != params.instance_dir
                || existing.journal_root != journal_root
                || existing.discovery_only != discovery_only
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Codex plugin is already initialized for another instance",
                ));
            }
        } else {
            self.initialized = Some(Initialized {
                protocol,
                credential: params.credential,
                instance_dir: params.instance_dir,
                journal_root,
                discovery_only,
            });
        }
        serde_json::to_value(codex_manifest().with_protocol(protocol)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex plugin manifest could not be encoded",
            )
        })
    }
}

fn codex_manifest() -> PluginManifest {
    PluginManifest::per_agent(
        "codex",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "compact",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "answer",
            "inject",
            "stop",
        ],
        eliot_plugin::protocol::ManifestFeatures {
            discover: true,
            observe: false,
            start_requires_input: false,
            native_children: true,
            task_live_edits: true,
        },
        BTreeMap::from([(
            "controlled".to_owned(),
            stream_sources(&["message", "request", "session", "tool", "turn"]),
        )]),
        "responses",
    )
}

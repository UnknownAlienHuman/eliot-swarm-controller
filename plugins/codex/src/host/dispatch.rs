use super::*;

pub(super) fn rpc_timeout() -> Duration {
    crate::settings::rpc_timeout()
}

pub(super) struct CodexPlugin {
    pub(super) initialized: Option<Initialized>,
    pub(super) session: Option<AgentSession>,
    pub(super) pending_resume: Option<Box<PreparedThread>>,
    pub(super) task_session: Option<TaskSession>,
    pub(super) attachment: eliot_plugin::peer::RuntimeAttachment,
}

pub(super) struct Initialized {
    protocol: eliot_plugin::protocol::PluginProtocolVersion,
    pub(super) credential: String,
    pub(super) instance_dir: String,
    pub(super) journal_root: Option<PathBuf>,
    pub(super) discovery_only: bool,
}

pub(super) async fn wait_events(actor: Option<&mut JoinHandle<Result<()>>>) -> Result<()> {
    match actor {
        Some(actor) => actor.await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Codex event source exited without a result",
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

pub(crate) async fn run_attached(
    binding: Option<Binding>,
    mut requests: mpsc::Receiver<(RpcRequest, PeerClient)>,
    attachment: eliot_plugin::peer::RuntimeAttachment,
    stdio_attachment: Option<PeerClient>,
) -> Result<()> {
    let detached = binding.is_some();
    let mut plugin = CodexPlugin {
        attachment: attachment.clone(),
        initialized: None,
        session: None,
        pending_resume: None,
        task_session: None,
    };
    let initial = Instant::now()
        + Duration::from_secs(
            crate::settings::load_or_defaults()
                .timeouts
                .initialize_deadline_secs,
        );
    loop {
        let starting = detached && plugin.session.is_none() && plugin.task_session.is_none();
        let worker = plugin
            .session
            .as_mut()
            .filter(|s| s.phase != SessionPhase::Stopped)
            .map(|s| &mut s.events.worker)
            .or_else(|| plugin.task_session.as_mut()?.event_actor.as_mut());
        let incoming = tokio::select! {
            result = wait_events(worker) => return result,
            _ = attachment.wait_for_loss(), if starting => break,
            _ = tokio::time::sleep_until(initial), if starting => break,
            incoming = requests.recv() => incoming,
        };
        let Some((request, client)) = incoming else {
            break;
        };
        if client.is_retired() {
            continue;
        }
        let result = if request.method == "runtime.start_readback" {
            plugin.runtime_start_readback(binding.as_ref(), &request.params)
        } else if eliot_plugin::is_compact_command(&request) {
            match plugin.compact(&request, &client).await {
                Ok(None) => continue,
                Ok(Some(result)) => Ok(result),
                Err(error) => Err(error),
            }
        } else {
            plugin.dispatch(&request, &client).await
        };
        let shutdown = request.method == "shutdown";
        let error = if shutdown {
            result.as_ref().err().cloned()
        } else {
            None
        };
        let response = client
            .respond(request.id, result, Instant::now() + rpc_timeout())
            .await;
        if shutdown {
            return error.map_or(response, Err);
        }
        if !detached && response.is_err() {
            break;
        }
    }
    if let Some(client) = stdio_attachment {
        client.retire();
    }
    if let Some(session) = plugin.session.as_mut()
        && session.phase != SessionPhase::Stopped
    {
        return session.events.drain_native().await;
    }
    if let Some(session) = plugin.task_session.as_mut() {
        return wait_events(session.event_actor.as_mut()).await;
    }
    Ok(())
}

impl CodexPlugin {
    fn runtime_start_readback(&self, binding: Option<&Binding>, raw: &Value) -> Result<Value> {
        let offered: Binding = decode(raw, "invalid Runtime binding")?;
        if binding != Some(&offered) {
            return Err(Error::new(ErrorCode::ScopeMismatch, "Wrong Codex runtime"));
        }
        let Some(init) = &self.initialized else {
            return Ok(Value::Null);
        };
        let (scope, thread) = if let Some(session) = &self.session
            && session.phase == SessionPhase::Ready
        {
            (&session.native_scope, session.thread_id.as_deref())
        } else if let Some(session) = self.task_start_subject(&offered)
            && session.event_actor.is_some()
        {
            (&session.native_scope, Some(session.native_ref.as_str()))
        } else {
            return Ok(Value::Null);
        };
        Ok(
            json!({"native_scope":scope,"native_ref":thread,"instance_dir":init.instance_dir,"manifest":codex_manifest().with_protocol(init.protocol)}),
        )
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
            "initialize" => self.initialize(&request.params, false),
            "discover.initialize" => self.initialize(&request.params, true),
            "native.unarchive" => self.native_unarchive(&request.params).await,
            method @ ("discover"
            | "profile.store"
            | "model.list"
            | "quota.read"
            | "native.archive"
            | "native.session_presence"
            | "native.delete"
            | "native.session_history"
            | "task.turn_evidence") => self.reader(method, &request.params).await,
            "agent.validate_start" => self.validate_start(&request.params),
            "agent.start" => Box::pin(self.start(&request.params, client)).await,
            "task.start" => Box::pin(self.task_start(&request.params, client)).await,
            "task.start_readback" => {
                let scope: CommandScope = decode(&request.params, "invalid task scope")?;
                Ok(self.task_start_subject(&Binding::from(&scope)).map_or(
                    Value::Null,
                    |s| json!({"native_scope":s.native_scope,"native_ref":s.native_ref}),
                ))
            }
            "task.initial_send" => self.task_initial_send(&request.params).await,
            "task.check_effort" => self.task_check_effort(&request.params).await,
            "task.initial_readback" => self.task_detector_readback(&request.params).await,
            "task.turn_control" => self.task_turn_control(&request.params).await,
            "agent.start.continue" => Box::pin(self.continue_start(&request.params)).await,
            "agent.command" => self.command(&request.params).await,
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

    fn initialize(&mut self, raw: &Value, discovery_only: bool) -> Result<Value> {
        let params: InitializeParams = decode(raw, "Invalid plugin initialize request")?;
        if (!discovery_only && !initialize_fields_valid(&params))
            || discovery_only && !params.credential.is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Invalid Codex reader credentials",
            ));
        }
        if let Some(config_file) = &params.config_file {
            eliot_plugin::harness_settings::set_config_file(config_file.clone());
        }
        let protocol = params.select_protocol()?;
        self.initialized = Some(Initialized {
            protocol,
            credential: params.credential,
            instance_dir: params.instance_dir,
            journal_root: params.store_root.map(PathBuf::from),
            discovery_only,
        });
        Ok(json!(codex_manifest().with_protocol(protocol)))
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
        &crate::settings::load_or_defaults().route.wire_api,
    )
}

use super::*;
use crate::rpc_latency::StoreChecks as _;

#[derive(Debug)]
pub(crate) enum StartError {
    NotSpawned(Error),
    Uncertain(Error),
}

fn resume_source_generation(command: &Command) -> Result<i64> {
    let dispatched_generation = command.generation.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "resume has no dispatched generation",
        )
    })?;
    if dispatched_generation <= 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume requires a positive retained generation",
        ));
    }
    let previous_generation = dispatched_generation.checked_sub(1).ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "resume has no previous generation",
        )
    })?;
    if command
        .expected_generation
        .is_some_and(|expected| expected != previous_generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume expected generation differs from the dispatched target",
        ));
    }
    Ok(command.expected_generation.unwrap_or(previous_generation))
}

impl PluginHost {
    pub(crate) async fn start(
        &self,
        agent: Agent,
        command: Command,
        source_state: Option<Value>,
    ) -> std::result::Result<Value, StartError> {
        crate::platform::assert_turn_power();
        let mut may_have_spawned = false;
        self.start_inner(agent, command, source_state, &mut may_have_spawned).await.map_err(|error| {
            if may_have_spawned {
                StartError::Uncertain(error)
            } else {
                StartError::NotSpawned(error.with_where("swarm.start.pre_spawn").with_origin(
                    eliot_core::FailureOrigin::Swarm,
                    "Swarm refused this generation before creating any OS child; no native effect was dispatched",
                ))
            }
        })
    }

    async fn start_inner(
        &self,
        mut agent: Agent,
        command: Command,
        mut source_state: Option<Value>,
        may_have_spawned: &mut bool,
    ) -> Result<Value> {
        let launch_started = Instant::now();
        if agent.observe_only {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "an observed Agent cannot enter controlled startup",
            ));
        }
        if !is_start_verb(command.verb.as_str())
            || command.target.as_deref() != Some(agent.id.as_str())
            || command.generation != Some(agent.generation)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "start command does not match its Agent generation",
            ));
        }
        let workspace = agent
            .workspace
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Agent launch requires a workspace"))?;
        if !Path::new(workspace).is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Agent launch workspace must be an existing directory",
            ));
        }
        if HarnessCapabilities::for_harness(&agent.harness).is_none() || agent.generation <= 0 {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("unsupported Agent harness {}", agent.harness),
            ));
        }
        if !agent.profile_snapshot.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Agent profile snapshot must be a JSON object",
            ));
        }
        let deadlines = if HarnessCapabilities::for_harness(&agent.harness)
            .is_some_and(|caps| caps.agent_runtime_deadlines)
            && matches!(command.verb.as_str(), "launch" | "resume")
            && !agent.is_automatic_provider_probe()
            && !agent.is_harness_check()
        {
            let limits = self
                .state
                .store
                .read(|snapshot| snapshot.workflow_definition())?
                .definition
                .map(|workflow| workflow.limits)
                .unwrap_or_default();
            Some(eliot_core::RuntimeDeadlines::from(&limits))
        } else {
            None
        };
        // Only Store dispatch can mark the new generation as a fresh native
        // start after proving the initial launch input never dispatched.
        let restart_fresh_native = command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("restart_fresh_native"))
            .and_then(Value::as_bool)
            == Some(true);
        if restart_fresh_native {
            if command.verb != "resume"
                || agent.native_scope.is_some()
                || agent.native_ref.is_some()
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "fresh restart has a conflicting native subject",
                ));
            }
            source_state = None;
        }
        let resume_from = if command.verb == "resume" && !restart_fresh_native {
            let retained_generation = source_state
                .as_ref()
                .and_then(|state| state.get("retained_generation"))
                .and_then(Value::as_i64);
            let resume_generation = resume_source_generation(&command)?;
            if retained_generation != Some(resume_generation) {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "resume readback does not match the retained Agent generation",
                ));
            }
            let (Some(native_scope), Some(native_ref)) =
                (agent.native_scope.as_ref(), agent.native_ref.as_ref())
            else {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "resume requires the Agent's retained native subject",
                ));
            };
            Some(json!({
                "native_scope": native_scope,
                "native_ref": native_ref,
            }))
        } else {
            None
        };
        if HarnessCapabilities::of(&agent.harness).reader_executable_discovery {
            let cmd = agent.profile_snapshot["cmd"].as_str().unwrap_or("agy");
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            let candidate = crate::adhoc::resolve_profile_command_until(
                &agent.profile,
                &agent.harness,
                Some(cmd),
                deadline,
            )
            .await?;
            crate::adhoc::write_profile_command_snapshot(&mut agent.profile_snapshot, candidate)?;
        }
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        {
            let running = self.state.running.lock_recover();
            if running.contains_key(&key) {
                *may_have_spawned = true;
                return Err(Error::new(
                    ErrorCode::BadState,
                    "an owned plugin already exists for this Agent generation",
                ));
            }
        }

        // Validate the committed credential and frozen environment before
        // creating anything on disk; both are pure reads of admitted state.
        let (agent_token, owner_rules_receipt) = {
            let store = self.state.store.admission().await;
            let token = store
                .get_agent_token(&agent.id, agent.generation)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "Store did not commit the generation credential before plugin start",
                    )
                })?;
            let delivery = HarnessCapabilities::of(&agent.harness).owner_rules_delivery;
            let receipt = store
                .get_agent_owner_rules_delivery(&agent.id)?
                .filter(|receipt| {
                    delivery != eliot_core::api::OwnerRulesDeliveryMethod::FirstInput
                        && receipt.method == delivery
                });
            (token, receipt)
        };
        let owner_rules = owner_rules_receipt
            .map(|receipt| {
                let policy = SecretPolicy::new(self.state.secrets.lock_recover().iter());
                crate::config::settings::owner_rules_for_delivery(
                    &self.state.data_root,
                    &receipt.digest,
                    &policy,
                )
            })
            .transpose()?;
        let (mut target_environment, mcp_environment) = build_target_environment(
            &self.state.data_root,
            self.state.stand_store_root.as_deref(),
            &agent,
            &agent_token,
            true,
        )?;
        if self
            .state
            .store
            .read(|snapshot| snapshot.get_workspace(&agent.id))?
            .is_some_and(|workspace| {
                workspace.start_command_id == command.id
                    && workspace.target_generation == agent.generation
            })
            && let Some(environment) = target_environment.as_object_mut()
        {
            add_checkout_evidence_environment(environment, workspace, &command.id)?;
        }
        // A harness self-check Agent runs real tool turns, so unlike a
        // provider probe it keeps the ordinary MCP identity environment.
        let mcp_environment = if agent.is_automatic_provider_probe()
            || HarnessCapabilities::of(&agent.harness).data_root_only_mcp
        {
            Some(data_root_only_mcp_environment(&mcp_environment)?)
        } else {
            Some(mcp_environment)
        };
        let artifact_root = self
            .state
            .store
            .read(|snapshot| snapshot.agent_artifact_root(&agent.id, agent.generation))?;
        if let Some(root) = &artifact_root {
            target_environment
                .as_object_mut()
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "target environment is not an object")
                })?
                .insert(
                    "ELIOT_ARTIFACT_ROOT".to_owned(),
                    Value::String(root.path.clone()),
                );
        }
        // Cleanup closes admission, then waits for this gate before snapshotting
        // running. Cover the first filesystem effect through child ownership
        // handoff, including the awaits before registration; never hold Store.
        let prepared_at = Instant::now();
        let startup = self.state.startup_gate.lock().await;
        let gate_acquired_at = Instant::now();
        if self.state.startup_closed.load(Ordering::SeqCst) {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "controlled startup is closed",
            ));
        }
        // Another startup may have registered while this one waited for the gate.
        if self.state.running.lock_recover().contains_key(&key) {
            *may_have_spawned = true;
            return Err(Error::new(
                ErrorCode::BadState,
                "an owned plugin already exists for this Agent generation",
            ));
        }
        if let Some(root) = artifact_root
            && !agent.is_automatic_provider_probe()
            && !agent.is_harness_check()
            && target_environment
                .get(eliot_client::AGENT_DATA_SCOPE_ENV)
                .is_some()
        {
            crate::platform::data_dir::write_agent_root_locator(
                Path::new(&root.path),
                &self.state.data_root,
            )?;
        }
        let (instance_dir, credential) = self.create_instance_dir(&key)?;
        let instance_dir = match self
            .register_plugin_instance_dir(&agent, &instance_dir)
            .await
        {
            Ok(path) => path,
            Err(error) => {
                remove_empty_instance_dir(&instance_dir);
                return Err(error);
            }
        };
        let binding = eliot_plugin::peer::journal::Binding {
            scope: key.execution_scope(),
            start_op_id: command.id.clone(),
            start_rev: None,
        };
        let scratch = match crate::update_backup::prepare_runtime_temp(
            &self.state.data_root,
            &binding,
            &self.state.store,
        )
        .await?
        {
            Some(temp) => temp,
            None => {
                self.ensure_agent_scratch(&agent.id, agent.generation)
                    .await?
            }
        };
        if let Some(environment) = target_environment.as_object_mut() {
            apply_runtime_environment(environment, Path::new(workspace), Some(&scratch));
        }
        let journal = open_runtime_journal(&self.state.data_root, binding.clone(), true)
            .await?
            .expect("creating a journal returns a writer");
        let mut prepared_mcp = mcp_sources::prepare(
            &agent.harness,
            &agent.profile_snapshot,
            agent.workspace.as_deref().map(Path::new),
            &target_environment,
            &instance_dir,
        )?;
        let mut cleanup_error = |error| {
            drop(prepared_mcp.take());
            remove_empty_instance_dir(&instance_dir);
            error
        };
        {
            let mut credentials = self.state.agent_credentials.lock_recover();
            credentials.insert((key.id.clone(), key.generation), agent_token.clone());
            self.state
                .secrets
                .lock_recover()
                .insert(agent_token.clone());
        }
        // The generated directory is never given to the child on these paths
        // (spawn ignores it; the path is handed over only in the later
        // initialize RPC), so empty-only removal is safe. On Windows a failed
        // spawn may briefly create a suspended child, but it is terminated
        // before executing and never receives this path. Remove exactly the
        // generated directory, never recursively.
        let monitoring_started = Instant::now();
        self.state
            .monitoring
            .prepare_generation(&agent)
            .await
            .map_err(&mut cleanup_error)?;
        let spawn_started = Instant::now();
        // Per-spawn crash nonce, written as the plugin's first stdin line
        // (never argv or environment): only reports carrying it and the owned
        // PID count as plugin crashes.
        let crash_nonce = format!("{}{}", Ulid::generate(), Ulid::generate());
        let mut starting = match self
            .spawn_plugin(&agent, binding, Some(scratch.as_str()))
            .await
        {
            Ok(child) => {
                *may_have_spawned = true;
                child
            }
            Err(error) => {
                return Err(cleanup_error(match error {
                    AgentSpawnError::NotSpawned(error)
                    | AgentSpawnError::ProgramUnrunnable(error) => error,
                    AgentSpawnError::Uncertain(error) => {
                        *may_have_spawned = true;
                        error
                    }
                }));
            }
        };
        let spawned_at = Instant::now();
        if starting.is_detached() {
            let now = now_ms();
            let events = self
                .state
                .store
                .observe_processes(
                    &agent.id,
                    agent.generation,
                    &[eliot_core::ProcessRecord {
                        identity: starting.identity()?,
                        owner: format!("agent:{}#{}", agent.id, agent.generation),
                        role: "plugin".to_owned(),
                        state: eliot_core::ProcessState::Running,
                        exit_code: None,
                        updated_at: now,
                    }],
                    now,
                )
                .await?;
            self.state.bus.publish(&events);
        }
        let credential = starting.source_credential(credential);
        let source_credentials = source_secret_snapshot(
            &agent.profile_snapshot,
            &target_environment,
            vec![
                self.state.owner_token.clone(),
                agent_token,
                credential.clone(),
            ],
        );
        if let Some(source_state) = source_state.as_mut() {
            crate::redaction::redact_value(source_state, &source_credentials);
        }
        let stderr = starting.take_stderr()?;
        let (child, connection) = starting
            .attach(&self.state.agent_custodies, &agent.id, &crash_nonce)
            .await?;
        let observer = match child.observer() {
            Ok(observer) => observer,
            Err(error) => {
                return Err(self
                    .cleanup_startup_setup_failure(
                        child,
                        &agent,
                        &key,
                        error,
                        "swarm.start.process_observer",
                    )
                    .await);
            }
        };
        if let Err(error) = self.state.monitoring.attach(&agent, observer).await {
            return Err(self
                .cleanup_startup_setup_failure(
                    child,
                    &agent,
                    &key,
                    error,
                    "swarm.start.monitor_attach",
                )
                .await);
        }
        self.state.secrets.lock_recover().insert(credential.clone());
        let telemetry_policy = Arc::new(SecretPolicy::new(source_credentials.iter()));
        let debug_policy = Arc::clone(&telemetry_policy);
        let debug_agent = agent.id.clone();
        let debug_generation = agent.generation as u64;
        let crash_line_prefix = format!(
            "{} {crash_nonce} {} ",
            crate::crash::PLUGIN_CRASH_LINE,
            child.pid().unwrap_or_default()
        );
        let stderr_capture = spawn_plugin_stderr(
            stderr,
            telemetry_policy,
            move |line| {
                if crate::logging::is_debug()
                    && let Some(record) = eliot_plugin::parse_debug_line(line)
                {
                    let mut ids: Vec<_> = record
                        .ids
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect();
                    ids.retain(|(key, _)| *key != "agent_id" && *key != "generation");
                    ids.push(("agent_id", debug_agent.as_str()));
                    let mut fields: Vec<_> = record
                        .fields
                        .iter()
                        .map(|(k, v)| (k.as_str(), *v))
                        .collect();
                    fields.retain(|(key, _)| *key != "generation");
                    fields.push(("generation", debug_generation));
                    crate::logging::record_debug(&debug_policy, &record.code, &ids, &fields);
                }
            },
            crash_line_prefix,
        );
        let stderr_view = stderr_capture.view();

        let client = connection.client();
        let (messages, event_task) = self.install_agent(
            &key,
            connection,
            command.id.clone(),
            ["launch", "send", "stop"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            PluginEndpoint {
                client: client.clone(),
                journal: journal.clone(),
                stderr: stderr_view.clone(),
                source_credentials: Arc::clone(&source_credentials),
            },
            credential.clone(),
            CommandGuardPolicy::from_profile(&agent.profile_snapshot)?,
        )?;
        let (started_tx, started_rx) = oneshot::channel();
        let actor = AgentActorConfig {
            state: Arc::downgrade(&self.state),
            monitoring: self.state.monitoring.clone(),
            key: key.clone(),
            agent: agent.clone(),
            start_command: command.clone(),
            journal,
            owner_rules,
            instance_dir: instance_dir.to_string_lossy().into_owned(),
            store_root: self.state.data_root.join("plugins"),
            plugin_credential: credential.clone(),
            _prepared_mcp: prepared_mcp,
            target_environment,
            mcp_environment,
            pass_agent_identity_to_shell: agent
                .profile_snapshot
                .get("pass_agent_identity_to_shell")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            deadlines,
            source_credentials: Arc::clone(&source_credentials),
            resume_from,
            source_state,
            stderr: stderr_view.clone(),
        };
        let owner = tokio::spawn(async move {
            run_agent(
                actor,
                child,
                client,
                event_task,
                messages,
                started_tx,
                stderr_capture,
            )
            .await;
        });
        adopt_source_reader(&self.state, &key, owner.abort_handle());
        drop(startup);
        let registered_at = Instant::now();

        let result = match started_rx.await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "Agent plugin ended before start readiness was established",
            )),
        };
        #[cfg(any(windows, target_os = "linux"))]
        if command.verb == "resume"
            && !restart_fresh_native
            && let Some(file) = HarnessCapabilities::of(&agent.harness).retired_instance_file
            && let Ok(ready) = &result
            && ready["state"] == "ready"
            && ready["native_scope"].as_str() == agent.native_scope.as_deref()
            && ready["native_ref"].as_str() == agent.native_ref.as_deref()
        {
            let roots = self
                .state
                .store
                .read(|snapshot| snapshot.retired_plugin_instances(&agent));
            match roots {
                Ok(roots) => {
                    let mut key = key;
                    for root in roots {
                        key.generation = root.generation;
                        self.retire_instance_file(
                            &key,
                            Path::new(&root.path),
                            &root.identity,
                            file,
                        );
                    }
                }
                Err(error) => record_plugin_instance_cleanup_error(&self.state, &key, &error),
            }
        }
        let millis =
            |duration: std::time::Duration| duration.as_millis().min(u128::from(u64::MAX)) as u64;
        crate::logging::record_debug(
            &SecretPolicy::new(source_credentials.iter()),
            "agent.start_timing",
            &[("agent_id", &agent.id), ("command_id", &command.id)],
            &[
                ("prepare_ms", millis(prepared_at - launch_started)),
                ("gate_wait_ms", millis(gate_acquired_at - prepared_at)),
                ("instance_ms", millis(monitoring_started - gate_acquired_at)),
                ("monitoring_ms", millis(spawn_started - monitoring_started)),
                ("spawn_ms", millis(spawned_at - spawn_started)),
                ("register_ms", millis(registered_at - spawned_at)),
                ("ready_wait_ms", millis(registered_at.elapsed())),
                ("elapsed_ms", millis(launch_started.elapsed())),
            ],
        );
        result.map_err(|error| diagnose_error(error, &stderr_view, &source_credentials))
    }

    async fn cleanup_startup_setup_failure(
        &self,
        child: OwnedChild,
        agent: &Agent,
        key: &AgentKey,
        error: Error,
        location: &'static str,
    ) -> Error {
        let exited = terminate_child(child, &self.state.monitoring, agent).await;
        let settled = settle_owned_source_exit(
            &Arc::downgrade(&self.state),
            key,
            None,
            exited,
            "plugin_startup_setup_failed",
        )
        .await;
        let error = match settled {
            Ok(()) => error,
            Err(cleanup) => {
                let message = format!("{}; {}", error.message, cleanup.message);
                error.with_message(message)
            }
        };
        error.with_where(location).with_origin(
            eliot_core::FailureOrigin::Swarm,
            "Swarm could not set up the owned plugin before its handshake",
        )
    }
    /// New and adopted generations publish the same routes and authenticated reader.
    #[allow(
        clippy::too_many_arguments,
        reason = "The reader and command routes must use the same generation, credentials and endpoint."
    )]
    pub(super) fn install_agent(
        &self,
        key: &AgentKey,
        connection: PluginConnection,
        start_command_id: String,
        verbs: HashSet<String>,
        endpoint: PluginEndpoint,
        expected_credential: String,
        command_guard_policy: CommandGuardPolicy,
    ) -> Result<(RuntimeInbox, tokio::task::JoinHandle<()>)> {
        let source = EventSource {
            store: Arc::clone(&self.state.store),
            bus: self.state.bus.clone(),
            monitoring: self.state.monitoring.clone(),
            source_credentials: Arc::clone(&endpoint.source_credentials),
            state: Arc::downgrade(&self.state),
            key: key.clone(),
            expected_credential,
            command_guard_policy,
            journal: endpoint.journal.clone(),
        };
        self.install_runtime(
            connection,
            source.into(),
            endpoint,
            start_command_id,
            verbs,
            None,
        )
    }

    pub(super) fn install_runtime(
        &self,
        connection: PluginConnection,
        source: source_intake::IntakeSource,
        endpoint: PluginEndpoint,
        start_command_id: String,
        verbs: HashSet<String>,
        task: Option<(Box<TaskBinding>, &OwnedChild)>,
    ) -> Result<(RuntimeInbox, tokio::task::JoinHandle<()>)> {
        let scope = match &source {
            source_intake::IntakeSource::Agent(source) => source.key.execution_scope(),
            source_intake::IntakeSource::Task(source) => source.runtime.execution_scope(),
        };
        let (work, messages) = mpsc::channel(16);
        let (control, controls) = mpsc::channel(16);
        let mut running = self.state.running.lock_recover();
        let std::collections::hash_map::Entry::Vacant(slot) = running.0.entry(scope) else {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Execution already has an owned plugin",
            ));
        };
        let task = task.map(|(binding, child)| {
            // Attach before the source can report progress or detach on EOF.
            if let source_intake::IntakeSource::Task(source) = &source {
                match child.observer() {
                    Ok(observer) => self
                        .state
                        .monitoring
                        .attach_task_progress(&source.runtime, observer),
                    Err(error) => crate::logging::record(
                        &SecretPolicy::new(endpoint.source_credentials.iter()),
                        "task.progress_observation_unavailable",
                        &[("context_id", &source.runtime.task)],
                        Some(&error),
                    ),
                }
            }
            binding
        });
        slot.insert(RuntimeEntry {
            work,
            control,
            start_command_id,
            verbs,
            endpoint,
            task,
        });
        let reader = spawn_tracked_source_reader(&self.state, connection, source);
        Ok((
            RuntimeInbox {
                work: messages,
                control: controls,
            },
            reader,
        ))
    }
}

async fn run_agent(
    actor: AgentActorConfig,
    child: OwnedChild,
    client: PluginClient,
    event_task: tokio::task::JoinHandle<()>,
    messages: RuntimeInbox,
    started: oneshot::Sender<Result<Value>>,
    stderr_capture: StderrCapture,
) {
    let credentials = Arc::clone(&actor.source_credentials);
    let key = actor.key.clone();
    let state = actor.state.clone();
    let instance_dir = PathBuf::from(actor.instance_dir.clone());
    let start_command_id = actor.start_command.id.clone();
    let mut progress = state
        .upgrade()
        .map(|host_state| host_state.progress.subscribe());
    let stderr = actor.stderr.clone();
    let mut stderr_capture = Some(stderr_capture);
    let mut failure = None;
    run_agent_inner(
        actor,
        Some(child),
        client,
        event_task,
        messages,
        started,
        &mut stderr_capture,
        &mut failure,
    )
    .await;
    // All existing child/custody cleanup paths have completed or dropped their
    // owning handle. Finish the sole stderr drain before the final error view.
    let snapshot = match stderr_capture {
        Some(capture) => capture.finish(Instant::now() + STOP_GRACE).await,
        None => stderr.snapshot(),
    };
    if let Some(failure) = failure {
        let error = redact_native_error(
            failure.error.with_stderr(StderrSource::Plugin, snapshot),
            &credentials,
        );
        record_plugin_error(
            &error,
            &key.id,
            key.generation,
            &failure.command_id,
            &credentials,
        );
        if let Some(reply) = failure.reply {
            let _ = reply.send(Err(error));
        }
    }
    if let Some(progress) = progress.as_mut() {
        remove_empty_instance_dir_after_generation_end(
            &state,
            &key,
            &instance_dir,
            &start_command_id,
            progress,
        )
        .await;
    }
}

pub(super) fn initialize_params(
    credential: &str,
    instance: &str,
    store_root: &Path,
    config: Value,
) -> Value {
    json!({
        "protocol": eliot_plugin::protocol::PLUGIN_PROTOCOL,
        "protocol_range": eliot_plugin::protocol::PLUGIN_PROTOCOL_RANGE,
        "credential": credential,
        "instance_dir": instance,
        "store_root": store_root.to_string_lossy(),
        "config": config,
    })
}

pub(super) async fn initialize_agent(
    actor: &AgentActorConfig,
    client: &PluginClient,
) -> Result<Value> {
    let params = initialize_params(
        &actor.plugin_credential,
        &actor.instance_dir,
        &actor.store_root,
        json!({"harness": actor.agent.harness}),
    );
    let init = client
        .runtime_call("initialize", params)
        .await
        .map_err(|error| redact_native_error(error, &actor.source_credentials))?;
    let mut manifest = compatible_manifest(init, &actor.agent.harness)?;
    require_proxy_capability(&actor.agent.profile_snapshot, &manifest)?;
    let plan = manifest
        .sources
        .remove("controlled")
        .ok_or_else(unsupported_manifest)?;
    if !manifest
        .verbs
        .iter()
        .any(|verb| verb == &actor.start_command.verb)
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!(
                "Agent plugin does not advertise {}",
                actor.start_command.verb
            ),
        ));
    }
    PluginHost::install_runtime_verbs(
        &actor.state,
        &actor.key,
        manifest.verbs.into_iter().collect(),
    )?;
    let state = actor.state.upgrade().ok_or_else(|| {
        Error::new(
            ErrorCode::Unknown,
            "plugin host stopped during initialization",
        )
    })?;
    {
        state
            .store
            .install_plugin_sources(
                &actor.agent.id,
                actor.agent.generation,
                &actor.start_command.id,
                &plan,
            )
            .await?;
    }
    Ok(json!(plan))
}

pub(super) fn require_proxy_capability(profile: &Value, manifest: &PluginManifest) -> Result<()> {
    if profile.get("route_binding").is_some() && manifest.proxy != "responses" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "plugin does not advertise Responses-compatible proxy routing",
        ));
    }
    Ok(())
}

pub(super) async fn cleanup_startup(
    actor: &AgentActorConfig,
    child: OwnedChild,
    event_task: &mut tokio::task::JoinHandle<()>,
    stderr_capture: &mut Option<StderrCapture>,
    pending_failure: &mut Option<PendingFailure>,
    proven_no_dispatch: bool,
    origin: Option<eliot_core::FailureOrigin>,
) -> bool {
    let (exited, exit) = terminate_child_with_exit(child, &actor.monitoring, &actor.agent).await;
    // `settle_owned_source_exit` returns Ok only after positive custody exit,
    // completed reader drain, and the committed exit gap (see
    // `settle_drained_source_exit`). This failed-start path never enters the
    // actor loop, so settle the generation lost here: `mark_lost` is a no-op
    // for terminal or stale generations and fences further dispatch. A
    // proven `native_not_dispatched` refusal is excluded: inferring loss
    // would turn the dispatched start command Unknown before the router
    // classifies it, discarding the authoritative Rejected outcome.
    let settled = settle_owned_source_exit(
        &actor.state,
        &actor.key,
        Some(event_task),
        exited,
        "plugin_startup_exit",
    )
    .await;
    let exit_proved = settled.is_ok();
    if exit_proved && !proven_no_dispatch {
        // The stderr reader is independent of the source reader. Join it
        // before inspecting the final bytes of a plugin that panicked.
        let capture = stderr_capture
            .take()
            .expect("startup owns the stderr capture until cleanup");
        let crash_line_prefix = capture.view().crash_line_prefix().map(str::to_owned);
        let stderr = capture.finish(Instant::now() + STOP_GRACE).await;
        let marker = plugin_crash_marker(&stderr.text, crash_line_prefix.as_deref());
        let (origin, origin_evidence) = match marker {
            Some(marker) => {
                record_plugin_crash(&actor.state, &marker);
                (
                    Some(eliot_core::FailureOrigin::Swarm),
                    Some(marker.summary()),
                )
            }
            None => (origin, None),
        };
        mark_lost_state_with_exit(
            &actor.state,
            &actor.key,
            "plugin_startup_exit",
            AgentLossEvidence {
                exit,
                stderr_tail: Some(stderr.text),
                origin,
                origin_evidence,
            },
        )
        .await;
    } else if let Err(error) = settled {
        pending_failure.get_or_insert(PendingFailure {
            reply: None,
            error,
            command_id: actor.start_command.id.clone(),
        });
    }
    cleanup_actor(&actor.state, &actor.key, &actor.plugin_credential);
    exit_proved
}

/// Retire one validated failed-start plugin without entering the live actor
/// loop: the plugin's normal shutdown, then the owned-exit wait the existing
/// stop path uses. On proven exit the owned-exit proof path releases the
/// capacity reservation; on unproven exit the reservation is kept and the
/// custody failure is reported like the other unconfirmed paths. The
/// authoritative Failed outcome itself is preserved by the caller, which
/// already holds the validated value. Never marks the generation lost: the
/// router settles it Failed.
pub(super) async fn retire_failed_start(
    client: &PluginClient,
    child: &mut OwnedChild,
    event_task: &mut tokio::task::JoinHandle<()>,
    actor: &AgentActorConfig,
    pending_failure: &mut Option<PendingFailure>,
) {
    let deadlines = StopDeadlines::new(Instant::now());
    let (_, exited) =
        shutdown_and_wait_child(client, child, &actor.monitoring, &actor.agent, deadlines).await;
    let settled = settle_owned_source_exit(
        &actor.state,
        &actor.key,
        Some(event_task),
        exited,
        "plugin_failed_start_exit",
    )
    .await;
    if let Some(state) = actor.state.upgrade() {
        fence_runtime_generation(&state, &actor.key);
    }
    if let Err(error) = settled {
        pending_failure.get_or_insert(PendingFailure {
            reply: None,
            error,
            command_id: actor.start_command.id.clone(),
        });
    }
    cleanup_actor(&actor.state, &actor.key, &actor.plugin_credential);
}

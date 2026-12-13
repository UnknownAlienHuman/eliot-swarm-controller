use super::*;

pub(super) const TASK_RESTART_BUDGET: Duration = Duration::from_secs(55);

const TASK_REPORTING_INSTRUCTIONS: &str = r#"Call the managed Swarm tool `swarm_run` with one of these arguments:
- Progress: `{"command":"task.note","args":{"text":"<progress>"}}`
- Completion: `{"command":"task.done","args":{"text":"<summary>"}}`
- Blocker: `{"command":"task.blocked","args":{"text":"<reason>"}}`

The tool inherits this Attempt's authority. Keep the returned receipt and operation ID. If the shell can reach the daemon, `swarm task note "<progress>"`, `swarm task done "<summary>"`, and `swarm task blocked "<reason>"` also work."#;

/// A TaskAttempt native session retains its original start fence across a
/// revision change. The native source publishes under that Runtime identity.
pub(super) struct TaskSession {
    /// Immutable owner identity and original start operation. Revision
    /// changes never rewrite this fence; it is used for start readback.
    pub(super) start_scope: CommandScope,
    /// Current authorized scope. The next first-business send must use this
    /// exact scope, including its operation id.
    pub(super) authorized_scope: CommandScope,
    pub(super) native_scope: String,
    pub(super) native_ref: String,
    pub(super) selected_model: String,
    pub(super) selected_effort: Option<String>,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
    pub(super) native: NativeProcess,
    pub(super) client: NativeClient,
    principal: Option<CodexPrincipal>,
    network_permission_revoked: watch::Receiver<bool>,
    pub(super) resumed: bool,
    pub(super) last_turn: Option<TaskInitialTurn>,
    pub(super) last_detector_steer: Option<TaskDetectorSteer>,
    launch: TaskAttemptStartParams,
    pub(super) event_turn: watch::Sender<TaskEventTurn>,
    pub(super) completed_turn: watch::Receiver<Option<String>>,
    deadline_dispatch_closed: watch::Receiver<bool>,
    pub(super) event_actor: Option<JoinHandle<Result<()>>>,
    pub(super) fact_sink: std::sync::Arc<TaskFactSink>,
}

impl TaskSession {
    pub(super) fn require_deadline_turn_authority(&self) -> Result<()> {
        if self.event_actor.is_none() || *self.deadline_dispatch_closed.borrow() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task Runtime dispatch is closed while deadline or journal custody is resolved",
            ));
        }
        Ok(())
    }

    pub(super) fn restart_required(&self) -> bool {
        *self.network_permission_revoked.borrow()
            || *self.native.stream_state().borrow() == StreamState::Overflow
    }

    pub(super) async fn terminate_native(&mut self, force: bool, deadline: Instant) -> Result<()> {
        let settled = match &*self.event_turn.borrow() {
            TaskEventTurn::Idle => true,
            TaskEventTurn::Pending => false,
            TaskEventTurn::Bound { turn_id, .. } => {
                self.completed_turn.borrow().as_ref() == Some(turn_id)
            }
        };
        match self.native.terminate(force, deadline).await {
            Ok(_) => Ok(()),
            Err(error)
                if settled
                    && self.native.transport.process_exit_observed()
                    && error.failure_where.as_deref() == Some(NATIVE_QUEUE_OVERFLOW_AT_EOF) =>
            {
                // The fact actor still has to drain its retained journal prefix.
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn settle_turn_for_shutdown(&mut self, stop: &CommandScope) -> Result<()> {
        let turn = self.event_turn.borrow().clone();
        let (scope, turn_id) = match turn {
            TaskEventTurn::Idle => return Ok(()),
            TaskEventTurn::Pending => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex Task shutdown could not identify the dispatched turn",
                ));
            }
            TaskEventTurn::Bound { scope, turn_id, .. } => (scope, turn_id),
        };
        if self.completed_turn.borrow().as_ref() == Some(&turn_id) {
            return Ok(());
        }
        let params = task_interrupt_params(&self.native_ref, &turn_id)?;
        let until = Instant::now() + RPC_TIMEOUT;
        let interrupt = async {
            self.fact_sink
                .retain(
                    &scope,
                    eliot_core::NativeEvent {
                        kind: "turn.notice".to_owned(),
                        native_id: stop.op_id.clone(),
                        data: json!({"code":"task_shutdown_interrupt", "turn_id":turn_id, "stop":stop}),
                        ts: None,
                    },
                )
                .await?;
            if self
                .fact_sink
                .begin_interrupt(&stop.op_id, stop.rev, &params)
                .await?
            {
                let _ = self.client.call("turn/interrupt", params, until).await;
            }
            Ok::<_, Error>(())
        };
        // A native reply can be lost. Only source acknowledgement closes the turn.
        let settled = async {
            self.completed_turn
                .wait_for(|completed| completed.as_ref() == Some(&turn_id))
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Codex Task source closed before terminal turn acknowledgement",
                    )
                })?;
            Ok(())
        };
        tokio::pin!(settled);
        tokio::time::timeout_at(until, async {
            tokio::select! {
                biased;
                result = &mut settled => result,
                result = interrupt => { result?; settled.await }
            }
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Timeout,
                "Codex Task shutdown timed out waiting for terminal turn acknowledgement",
            )
        })?
    }
}

pub(super) fn task_interrupt_params(thread_id: &str, turn_id: &str) -> Result<Value> {
    serde_json::to_value(NativeTurnInterruptParams {
        thread_id: thread_id.to_owned(),
        turn_id: turn_id.to_owned(),
    })
    .map_err(|_| Error::new(ErrorCode::Internal, "Task interrupt could not be encoded"))
}

/// Apply Codex MCP policy without adding the Agent-scoped Swarm MCP server or
/// any Agent identity variables to a TaskAttempt's native process.
fn task_args_with_mcp_disables(
    mut args: Vec<OsString>,
    servers: &[crate::mcp::EffectiveMcpServer],
    plugins: &[String],
    project_doc_max_bytes: Option<u64>,
) -> Result<Vec<OsString>> {
    let mut overrides = Vec::new();
    if let Some(limit) = project_doc_max_bytes {
        push_task_override(&mut overrides, "project_doc_max_bytes", limit.to_string());
    }
    for plugin in plugins {
        if !crate::mcp::is_suppressible_plugin_id(plugin) {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native plugin whose id is not addressable",
            ));
        }
        push_task_override(
            &mut overrides,
            &format!("plugins.{plugin}.enabled"),
            "false".to_owned(),
        );
    }
    for server in servers {
        if !crate::mcp::is_addressable_override_name(&server.name) {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native server whose name is not addressable",
            ));
        }
        if let Some(command) = &server.command {
            push_task_override(
                &mut overrides,
                &format!("mcp_servers.{}.command", server.name),
                toml_string(command)?,
            );
        }
        if let Some(url) = &server.url {
            push_task_override(
                &mut overrides,
                &format!("mcp_servers.{}.url", server.name),
                toml_string(url)?,
            );
        }
        if server.command.is_none() && server.url.is_none() {
            return Err(local_start_plan_profile_error(
                "Codex Task cannot suppress a native server without a usable transport",
            ));
        }
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{}.enabled", server.name),
            "false".to_owned(),
        );
    }
    let position = args
        .iter()
        .position(|arg| arg == OsStr::new("app-server"))
        .ok_or_else(|| local_start_plan_profile_error("Codex app-server route is unavailable"))?;
    args.splice(position..position, overrides);
    Ok(args)
}

fn push_task_override(args: &mut Vec<OsString>, key: &str, value: String) {
    args.push(OsString::from("-c"));
    args.push(OsString::from(format!("{key}={value}")));
}

fn toml_string(value: &str) -> Result<String> {
    serde_json::to_string(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Codex Task override could not be encoded",
        )
    })
}

impl CodexPlugin {
    /// Open the native Codex thread for a TaskAttempt without entering the
    /// Agent start/event path. The exact session binding is returned before
    /// the daemon is allowed to call `task.initial_send`.
    pub(super) async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        if self.task_session.is_some() || self.session.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already owns a controlled native session",
            ));
        }
        let params: TaskAttemptStartParams =
            decode(raw, "Codex TaskAttempt start params are invalid")?;
        let start_scope = params.scope.clone();
        let session = Self::open_task_session(
            self.initialized.as_ref(),
            self.daemon_peer.as_ref(),
            params,
            &start_scope,
            None,
            None,
            peer,
        )
        .await?;
        let result =
            json!({"native_scope": session.native_scope, "native_ref": session.native_ref});
        self.task_session = Some(session);
        Ok(result)
    }

    async fn open_task_session(
        initialized: Option<&Initialized>,
        daemon_peer: Option<&watch::Receiver<Option<PeerClient>>>,
        params: TaskAttemptStartParams,
        start_scope: &CommandScope,
        retained_turn: Option<&str>,
        previous: Option<&mut TaskSession>,
        peer: &PeerClient,
    ) -> Result<TaskSession> {
        params.validate()?;
        let initialized = initialized.ok_or_else(|| not_initialized("Codex"))?;
        let journal_root = Path::new(&initialized.instance_dir)
            .parent()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "Task fact source has no owned journal root",
                )
            })?;
        let binding = eliot_plugin::peer::journal::Binding::from(start_scope);
        let journal =
            eliot_plugin::peer::journal::Journal::open(binding.path(journal_root)?, binding, false)
                .await?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task source has no journal for its committed start",
                    )
                })?;
        let profile = params.profile.as_object().ok_or_else(|| {
            local_start_plan_profile_error("TaskAttempt requires a frozen Codex profile")
        })?;
        let cyber_access_program =
            profile_cyber_access_program(profile.get("cyber_access_program"))?;
        if profile.get("harness").and_then(Value::as_str) != Some("codex") {
            return Err(local_start_plan_profile_error(
                "Codex TaskAttempt received a profile for another harness",
            ));
        }
        let route = CodexRoute::from_profile(&params.profile)?;
        let frozen_store = frozen_store_binding(profile)?;
        let fields = start_fields(&params.profile)?;
        let requested_model = fields.model;
        let daemon_model = fields.daemon_model;
        let requested_effort = fields.effort;
        let sandbox_mode = match fields.permissions {
            SandboxPermissions::ReadOnly => NativeSandboxMode::ReadOnly,
            SandboxPermissions::WorkspaceWrite => NativeSandboxMode::WorkspaceWrite,
            SandboxPermissions::DangerFullAccess => NativeSandboxMode::DangerFullAccess,
        };
        let approval_policy = fields.approval_policy.as_str().to_owned();
        let workspace = PathBuf::from(&params.workspace);
        if !workspace.is_dir() {
            return Err(local_start_plan_profile_error(
                "Codex TaskAttempt workspace must be an existing directory",
            ));
        }
        let program = profile
            .get("cmd")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .map(OsString::from)
                    .ok_or_else(|| {
                        local_start_plan_profile_error(
                            "Codex profile cmd must be one executable path",
                        )
                    })
            })
            .transpose()?
            .unwrap_or_else(|| OsString::from("codex"));
        let mut target =
            target_environment(Some(&params.target_environment), profile.get("pass_env"))?;
        target.variables.retain(|(key, _)| {
            let key = key.to_string_lossy().to_ascii_uppercase();
            !["ELIOT_AGENT_", "ELIOT_OWNER_", "ELIOT_RUN_"]
                .iter()
                .any(|prefix| key.starts_with(prefix))
        });
        for (name, value) in [
            ("ELIOT_TASK_ID", params.scope.task.as_str()),
            ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
            ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
        ] {
            target
                .variables
                .push((OsString::from(name), OsString::from(value)));
        }
        let mut secrets = target.secrets;
        let mut metadata_secrets = target.metadata_secrets;
        route.capture_client_secret(
            &target.variables,
            &mut secrets,
            &mut metadata_secrets,
            true,
        )?;
        secrets.push(initialized.credential.clone());
        secrets.push(params.task_credential.clone());
        metadata_secrets.push(initialized.credential.clone());
        metadata_secrets.push(params.task_credential.clone());
        if !params.task_stop_secret.is_empty() {
            secrets.push(params.task_stop_secret.clone());
            metadata_secrets.push(params.task_stop_secret.clone());
        }
        let base_args = route.args_with_native_subagents(fields.native_subagents.as_deref())?;
        let launch = NativeLaunch {
            program: program.clone(),
            args: base_args.clone(),
            cwd: workspace.clone(),
            environment: target.variables.clone(),
        };
        let (mcp_policy, mcp_allow) = policy_from_profile(profile)?;
        let cloud_hostname = cloud_hostname_from_profile(profile);
        let executable = std::env::current_exe().map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("resolve Eliot executable for Task MCP exclusion: {error}"),
            )
        })?;
        let executable_text = executable.to_str();
        let project_doc_max_bytes = crate::instructions::project_doc_override(profile);
        let probe_surface = crate::discovery::read_effective_mcp_surface(
            &launch,
            &frozen_store,
            &metadata_secrets,
            &secrets,
        )
        .await?;
        let (mut mcp_disables, plugin_disables) = if mcp_policy == McpPolicy::Minimal {
            (
                compute_disables(
                    &probe_surface.servers,
                    &mcp_allow,
                    "",
                    &metadata_secrets,
                    executable_text,
                    cloud_hostname.as_deref(),
                )?,
                compute_plugin_disables(&probe_surface.plugins, &mcp_allow)?,
            )
        } else {
            (
                compute_owner_disables(
                    &probe_surface.servers,
                    "",
                    executable_text,
                    cloud_hostname.as_deref(),
                    &metadata_secrets,
                )?,
                Vec::new(),
            )
        };
        for synthetic in synthetic_swarm_owner_disables() {
            if !mcp_disables
                .iter()
                .any(|existing| existing.name == synthetic.name)
            {
                mcp_disables.push(synthetic);
            }
        }
        if mcp_policy == McpPolicy::Minimal
            && let Some(apps) = synthetic_apps_disable(&mcp_allow)
            && !mcp_disables
                .iter()
                .any(|existing| existing.name == apps.name)
        {
            mcp_disables.push(apps);
        }
        let mut args = task_args_with_mcp_disables(
            base_args,
            &mcp_disables,
            &plugin_disables,
            project_doc_max_bytes,
        )?;
        let server = format!(
            "eliot_task_{}",
            params.scope.attempt_id.to_ascii_lowercase()
        );
        if !crate::mcp::is_addressable_override_name(&server) {
            return Err(local_start_plan_profile_error(
                "Task Attempt MCP identity is invalid",
            ));
        }
        let mut overrides = Vec::new();
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.command"),
            toml_string(executable_text.ok_or_else(|| {
                local_start_plan_profile_error("Task Attempt MCP executable path is not UTF-8")
            })?)?,
        );
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.args"),
            "[\"mcp\", \"--require-attempt\"]".to_owned(),
        );
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.env_vars"),
            "[\"ELIOT_TASK_CREDENTIAL\", \"ELIOT_TASK_DATA_SCOPE\", \"ELIOT_HOME\"]".to_owned(),
        );
        // Codex can require approval for write tools even when the server is
        // connected. This tool's daemon authority is limited to the Attempt.
        push_task_override(
            &mut overrides,
            &format!("mcp_servers.{server}.tools.swarm_run.approval_mode"),
            "\"approve\"".to_owned(),
        );
        // Legacy notify inherits the app-server environment outside the tool
        // policy. A Task process must not run it with the Stop hook secret.
        push_task_override(&mut overrides, "notify", "[]".to_owned());
        // Hook processes inherit the app-server environment unfiltered, while
        // agent tools get the shell policy's environment. Setting this one
        // key masks the Stop hook secret from every agent tool and keeps the
        // user's own exclude, set and include_only entries. The MCP server's
        // env_vars allowlist above never names it.
        // [hook env](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/registry.rs#L84-L86),
        // [tool env](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/protocol/src/shell_environment.rs#L157-L162)
        push_task_override(
            &mut overrides,
            "shell_environment_policy.set.ELIOT_TASK_STOP_SECRET",
            "\"\"".to_owned(),
        );
        let app_server = args
            .iter()
            .position(|arg| arg == OsStr::new("app-server"))
            .ok_or_else(|| {
                local_start_plan_profile_error("Codex app-server route is unavailable")
            })?;
        args.splice(app_server..app_server, overrides);
        let hook_config = HookConfig::for_route(params.task_hook_surface, params.task_hook_config);
        // An unqualified or observation-only thread must not be able to use
        // a callback even if a resumed or user-supplied hook invokes it.
        let stop_secret = if hook_config.as_ref().is_some_and(HookConfig::can_block) {
            params.task_stop_secret.as_str()
        } else {
            ""
        };
        for (name, value) in [
            ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
            ("ELIOT_TASK_STOP_SECRET", stop_secret),
            ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
            ("ELIOT_HOME", params.task_data_root.as_str()),
        ] {
            target
                .variables
                .retain(|(key, _)| !key.to_string_lossy().eq_ignore_ascii_case(name));
            target
                .variables
                .push((OsString::from(name), OsString::from(value)));
        }
        let launch = NativeLaunch {
            program,
            args,
            cwd: workspace.clone(),
            environment: target.variables,
        };
        let launch = crate::discovery::pinned_launch_for_binding(&launch, &frozen_store)?;
        let mut native =
            NativeProcess::spawn(launch, SecretPolicy::new(secrets.iter().cloned())).await?;
        let frames = native.take_frames()?;
        let client = native.client();
        let (selected, native_scope, codex_home) = Self::initialize_native(
            &client,
            &workspace,
            requested_model.as_deref(),
            daemon_model.as_deref(),
            requested_effort.as_deref(),
            hook_config.is_some(),
            NativeStartContext {
                route: &route,
                store: &frozen_store,
                catalogue_digest: profile
                    .get("native_launch_metadata")
                    .and_then(|metadata| metadata.get("catalogue_digest"))
                    .and_then(Value::as_str),
                metadata_secrets: &metadata_secrets,
                resuming: params.native_session.is_some(),
                cyber_access_program,
            },
        )
        .await?;
        let principal = if let Some(previous) = previous {
            let principal =
                prove_replacement_principal(&mut native, &route, previous.principal.as_ref())
                    .await?;
            previous.require_deadline_turn_authority()?;
            let until = Instant::now() + RPC_TIMEOUT;
            previous.terminate_native(false, until).await?;
            let drained = timeout_at(until, wait_task_events(previous.event_actor.as_mut()))
                .await
                .map_err(|_| Error::new(ErrorCode::Unknown, "Task fact source did not drain"))?;
            previous.event_actor = None;
            drained?;
            Some(principal)
        } else {
            prove_current_principal(&client, &route)
                .await
                .ok()
                .flatten()
        };
        let developer_instructions = format!(
            "Use this Attempt's MCP server `{server}`. In Code Mode the tool is `mcp__{server}__swarm_run`.\n\n{TASK_REPORTING_INSTRUCTIONS}"
        );
        let thread_method;
        let mut thread_params = if let Some(session) = &params.native_session {
            session.validate()?;
            if session.native_scope != native_scope {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "TaskAttempt resume session is outside the authenticated Codex scope",
                ));
            }
            if let Some(turn) = retained_turn {
                verify_resume_preflight(&client, &session.native_ref, Some(turn), false).await?;
            } else {
                let thread = read_owned_thread(&client, &session.native_ref).await?;
                if !matches!(
                    thread.pointer("/status/type").and_then(Value::as_str),
                    Some("idle" | "notLoaded")
                ) {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Codex retained Task thread is active or has no resumable runtime status",
                    ));
                }
            }
            thread_method = "thread/resume";
            serde_json::to_value(NativeThreadResumeParams {
                thread_id: session.native_ref.clone(),
                exclude_turns: true,
                runtime_workspace_roots: None,
                model: Some(selected.id.clone()),
                model_provider: Some(route.provider().to_owned()),
                cwd: Some(workspace.to_string_lossy().into_owned()),
                sandbox: Some(sandbox_mode),
                approval_policy: Some(json!(approval_policy)),
                developer_instructions: Some(developer_instructions),
                config: NativeThreadConfigOverrides::from_profile(
                    selected.effort.clone(),
                    fields.native_subagents.as_deref(),
                    true,
                    &[],
                ),
            })
        } else {
            thread_method = "thread/start";
            serde_json::to_value(NativeThreadStartParams {
                cwd: Some(workspace.to_string_lossy().into_owned()),
                model: Some(selected.id.clone()),
                model_provider: Some(route.provider().to_owned()),
                sandbox: Some(sandbox_mode),
                approval_policy: Some(json!(approval_policy)),
                developer_instructions: Some(developer_instructions),
                config: NativeThreadConfigOverrides::from_profile(
                    selected.effort.clone(),
                    fields.native_subagents.as_deref(),
                    true,
                    &[],
                ),
                service_tier: None,
                ephemeral: None,
            })
        }
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex TaskAttempt thread params could not be encoded",
            )
        })?;
        if let Some(config) = &hook_config {
            config.configure(&mut thread_params);
        }
        let response = client
            .call(thread_method, thread_params, Instant::now() + RPC_TIMEOUT)
            .await?;
        if params.native_session.is_some()
            && response
                .get("thread")
                .is_none_or(|thread| thread_state(thread) != "idle")
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt resume did not prove the thread idle",
            ));
        }
        let readback: ThreadStartReadback = serde_json::from_value(response).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt thread response omitted its exact native session",
            )
        })?;
        if let Err(error) =
            verify_thread_settings(&readback, &selected, &route, &workspace, &approval_policy)
                .and_then(|()| {
                    verify_sandbox(&readback, fields.permissions.as_str(), &workspace, &[])
                })
        {
            if native
                .terminate(true, Instant::now() + RPC_TIMEOUT)
                .await
                .is_err()
            {
                return Err(unconfirmed_start_cleanup_error(
                    error,
                    "Task app-server cleanup is unconfirmed",
                ));
            }
            return Err(error);
        }
        let native_ref = readback.thread.id;
        if native_ref.trim().is_empty()
            || params
                .native_session
                .as_ref()
                .is_some_and(|expected| expected.native_ref != native_ref)
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt thread identity did not match its exact binding",
            ));
        }
        let hooks = if let Some(config) = &hook_config {
            let mut hooks = TaskHooks::read(&client, &native_ref, config).await;
            if params.task_hook_surface == Some(CodexAppServer0174)
                && let Some(expected) = params.task_hook_config
            {
                if config.can_block() && hooks.configuration_digest() != Some(expected) {
                    return Err(Error::new(
                        ErrorCode::ProfileError,
                        "Codex Task Stop hook did not match its qualified thread configuration",
                    ));
                }
                hooks.restrict_to_config(expected);
            }
            Some(hooks)
        } else {
            None
        };
        // The native shell sandbox can deny local IPC. Verify that the
        // separate managed reporting path is usable before sending Task input.
        // Concurrent launches can leave the stdio bridge starting for several
        // seconds. Use the shared inventory settle cap within the RPC budget.
        settle_readiness(Instant::now() + RPC_TIMEOUT, async |deadline| {
            // The final settle observation may land exactly at the cap. Keep
            // the pending evidence instead of dispatching an expired RPC.
            if Instant::now() >= deadline {
                return Readiness::Unavailable;
            }
            let status = Self::read_mcp_status(
                &client,
                &native_ref,
                (mcp_policy == McpPolicy::Minimal).then_some(mcp_allow.as_slice()),
                Some(&server),
                &["swarm_search", "swarm_run"],
                &metadata_secrets,
                Some(deadline),
            )
            .await;
            if status.as_ref().is_err_and(|error| error.code == ErrorCode::Busy) {
                Readiness::Pending(status)
            } else {
                Readiness::Settled(status)
            }
        })
        .await
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex omitted the managed reporting inventory"))?
        .map_err(|error| {
            let message = format!(
                "Codex Task reporting could not be qualified: {}. Check the managed Swarm MCP configuration for this route",
                error.message
            );
            error.with_message(message)
        })?;
        let (event_turn, turns) = watch::channel(TaskEventTurn::Idle);
        // A replacement starts idle but keeps the previous transport's
        // acknowledged terminal boundary, which was rechecked before resume.
        let (commit_boundary, completed_turn) = watch::channel(retained_turn.map(str::to_owned));
        let (close_deadline_dispatch, deadline_dispatch_closed) = watch::channel(false);
        let (revoked, network_permission_revoked) = watch::channel(false);
        let (retained, _available) = watch::channel(false);
        let fact_sink = std::sync::Arc::new(TaskFactSink {
            runtime: std::sync::Arc::new(TaskFactRuntime {
                scope: params.scope.clone(),
                limits: params.deadlines,
                daemon_peer: daemon_peer.cloned().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Internal,
                        "Task daemon connection monitor is missing",
                    )
                })?,
                journal: journal.clone(),
                secrets: SecretPolicy::new(secrets.iter()),
                codex_home,
                model_secrets: secrets.clone(),
                progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
                completed_turn: commit_boundary,
                deadline_dispatch_closed: close_deadline_dispatch,
                network_permission_revoked: revoked,
            }),
            sink: std::sync::Arc::new(eliot_plugin::CommitSink::new(
                peer.clone(),
                initialized.credential.clone(),
            )),
            credential: initialized.credential.clone(),
            retained,
        });
        let event_actor = tokio::spawn(serve_task_facts(
            frames,
            native.stream_state(),
            client.clone(),
            native_ref.clone(),
            turns,
            fact_sink.clone(),
            hooks,
        ));
        Ok(TaskSession {
            start_scope: params.scope.clone(),
            authorized_scope: params.scope.clone(),
            native_scope: native_scope.clone(),
            native_ref: native_ref.clone(),
            selected_model: selected.id,
            selected_effort: selected.effort,
            cyber_access_program,
            native,
            client,
            principal,
            network_permission_revoked,
            resumed: params.native_session.is_some(),
            last_turn: None,
            last_detector_steer: None,
            launch: params,
            event_turn,
            completed_turn,
            deadline_dispatch_closed,
            event_actor: Some(event_actor),
            fact_sink,
        })
    }

    /// Return the exact native session retained by the original start scope.
    /// A missing or mismatched binding is represented as null, never as proof
    /// that the native session is absent.
    pub(super) fn task_start_readback(&self, raw: &Value) -> Result<Value> {
        let scope: CommandScope = decode(raw, "Codex Task start-readback scope is invalid")?;
        scope.validate()?;
        let Some(session) = self.task_session.as_ref() else {
            return Ok(Value::Null);
        };
        if session.start_scope != scope {
            return Ok(Value::Null);
        }
        serde_json::to_value(TaskNativeSession {
            native_scope: session.native_scope.clone(),
            native_ref: session.native_ref.clone(),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task start readback could not be encoded",
            )
        })
    }

    async fn replace_task_session(
        &mut self,
        mut launch: TaskAttemptStartParams,
        peer: &PeerClient,
    ) -> Result<&mut TaskSession> {
        let (retained_turn, native_session, start_scope) = {
            let session = self.task_session.as_mut().ok_or_else(|| {
                Error::new(ErrorCode::BadState, "Codex Task has no retained Runtime")
            })?;
            session.require_deadline_turn_authority()?;
            let retained_turn = match &*session.event_turn.borrow() {
                TaskEventTurn::Idle => None,
                TaskEventTurn::Bound { turn_id, .. }
                    if session.completed_turn.borrow().as_ref() == Some(turn_id) =>
                {
                    Some(turn_id.clone())
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Codex Task replacement requires an acknowledged terminal turn",
                    ));
                }
            };
            (
                retained_turn,
                TaskNativeSession {
                    native_scope: session.native_scope.clone(),
                    native_ref: session.native_ref.clone(),
                },
                session.start_scope.clone(),
            )
        };
        launch.native_session = Some(native_session);
        launch.validate()?;
        // Own the previous slot so a failed replacement can release a retired
        // previous instead of wedging it.
        let mut previous = self
            .task_session
            .take()
            .expect("previous session was checked above");
        let mut replacement = match Self::open_task_session(
            self.initialized.as_ref(),
            self.daemon_peer.as_ref(),
            launch,
            &start_scope,
            retained_turn.as_deref(),
            Some(&mut previous),
            peer,
        )
        .await
        {
            Ok(replacement) => replacement,
            Err(error) => {
                // A replacement retires the previous native and drops its fact
                // actor midway (event_actor=None is only assigned there):
                // retaining that dead slot would wedge sends and replaces,
                // which require deadline turn authority, and would lie in
                // start readback. A previous the failure never reached is
                // restored with its live native.
                if previous.event_actor.is_some() {
                    self.task_session = Some(previous);
                }
                return Err(error);
            }
        };
        replacement.start_scope = start_scope;
        replacement.resumed = previous.resumed;
        replacement.last_turn = previous.last_turn.take();
        replacement.last_detector_steer = previous.last_detector_steer.take();
        self.task_session = Some(replacement);
        Ok(self
            .task_session
            .as_mut()
            .expect("replacement was just installed"))
    }

    pub(super) async fn restart_task_for_input(
        &mut self,
        peer: &PeerClient,
        deadline: Instant,
    ) -> Result<&mut TaskSession> {
        if Instant::now() >= deadline {
            return Err(restart_deadline_error());
        }
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Task has no retained Runtime",
            )
        })?;
        if session.principal.is_none() {
            return Err(account_unavailable_error());
        }
        let mut launch = session.launch.clone();
        launch.scope = session.authorized_scope.clone();
        let session = timeout_at(deadline, self.replace_task_session(launch, peer))
            .await
            .map_err(|_| restart_deadline_error())?
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        Ok(session)
    }
}

pub(super) fn validate_task_owner_scope(start: &CommandScope, scope: &CommandScope) -> Result<()> {
    if start.task != scope.task
        || start.r#gen != scope.r#gen
        || start.attempt_id != scope.attempt_id
    {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Codex Task revision scope does not match its immutable Attempt owner",
        ));
    }
    Ok(())
}

use super::*;

/// Checked startup inputs kept alongside the owned session during a native
/// archive refusal. The daemon can address that same start attempt again.
pub(super) struct PreparedThread {
    params: AgentStartParams,
    plan: ValidatedStartPlan,
    selected: SelectedModel,
}

impl PreparedThread {
    fn matches(&self, binding: &ArchivedResumeBinding) -> bool {
        self.params.agent_id == binding.agent_id
            && self.params.generation == binding.generation
            && self.params.command_id == binding.command_id
            && self
                .plan
                .resume_subject
                .as_ref()
                .is_some_and(|subject| subject.native_ref == binding.native_ref)
    }
}

impl CodexPlugin {
    pub(super) async fn start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Codex agent.start params are invalid")?;
        params.validate()?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        // The daemon sends agent.start exactly once per freshly spawned plugin
        // process: a bound or settled plugin never starts again.
        if self.session.is_some() || self.failed_start.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already received agent.start",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let plan = match validate_start_plan(&params, initialized) {
            Ok(plan) => plan,
            // Plan validation precedes native spawn. The host can settle the
            // refusal after proving this plugin exited.
            Err(error) if params.resume_from.is_some() => {
                return eliot_plugin::start_classification::start_failure(
                    &params,
                    "codex",
                    "resume_preflight",
                    eliot_plugin::start_classification::StartPoint::BeforeSpawn,
                    error,
                    None,
                    None,
                );
            }
            Err(error) => return Err(error),
        };
        if let Some((attachment, limits)) = self.attachment.as_ref().zip(params.deadlines) {
            attachment.deadlines.send_replace(limits);
        }
        let session = self.spawn_owned_session(&plan, &params, peer).await?;

        self.dispatch_thread_start(session, params, plan).await
    }

    fn pending_resume_binding(&self, raw: &Value) -> Result<ArchivedResumeBinding> {
        let binding: ArchivedResumeBinding =
            decode(raw, "Codex archived Resume binding is invalid")?;
        if self
            .pending_resume
            .as_ref()
            .is_none_or(|prepared| !prepared.matches(&binding))
            || self
                .session
                .as_ref()
                .is_none_or(|session| session.phase != SessionPhase::Unknown)
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex has no matching pending Resume",
            ));
        }
        Ok(binding)
    }

    pub(super) async fn native_unarchive(&self, raw: &Value) -> Result<Value> {
        let binding = self.pending_resume_binding(raw)?;
        let session = self
            .session
            .as_ref()
            .expect("validated pending Resume owns a session");
        let thread_id = &binding.native_ref;
        let params =
            serde_json::to_value(NativeThreadUnarchiveParams { thread_id }).map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Codex unarchive params could not be encoded",
                )
            })?;
        let reply = session
            .native_client
            .call("thread/unarchive", params, Instant::now() + RPC_TIMEOUT)
            .await
            .map_err(|error| {
                if error.failure_where.as_deref()
                    == Some("plugin.codex.native.response.method_not_found")
                    || native_no_write(error.code.as_str())
                {
                    error.with_code(ErrorCode::NativeNotDispatched)
                } else {
                    contextual_error(
                        error,
                        ErrorCode::Unknown,
                        "Codex thread/unarchive outcome is unproven",
                    )
                }
            })?;
        if reply.pointer("/thread/id").and_then(Value::as_str) != Some(thread_id) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex thread/unarchive did not acknowledge the exact thread",
            ));
        }
        Ok(json!(binding))
    }

    pub(super) async fn continue_start(&mut self, raw: &Value) -> Result<Value> {
        self.pending_resume_binding(raw)?;
        let prepared = *self
            .pending_resume
            .take()
            .expect("validated pending Resume");
        let session = self
            .session
            .take()
            .expect("validated pending Resume owns a session");
        self.open_prepared_thread(session, prepared).await
    }

    /// Spawn the owned Codex worker from the validated plan: enumerate the
    /// launch surface, spawn and register the native process. The returned session
    /// owns its child; a registration failure retains the settled outcome.
    async fn spawn_owned_session(
        &mut self,
        plan: &ValidatedStartPlan,
        params: &AgentStartParams,
        peer: &PeerClient,
    ) -> Result<AgentSession> {
        // Both policies enumerate the worker-visible native MCP surface,
        // then suppress with transport-carrying `enabled=false` overrides.
        // A bare `enabled=false` breaks the native bootstrap for
        // project/plugin names (verified on 0.167.1), so each disable
        // re-emits the enumerated `command`/`url`. Plugin-backed builtin
        // servers never appear in `mcp_servers`, so each suppressed plugin
        // takes its own `plugins.<id>.enabled=false` override, and the
        // ChatGPT-backed Apps runtime (likewise absent from `mcp_servers`)
        // takes a synthetic transport-carrying disable. Minimal fresh
        // launches reuse the surface frozen with store selection before
        // dispatch (allow-listed servers persist there by name only, and
        // an allow-listed owner-identity entry is rejected at freeze
        // time); minimal resumes enumerate afresh against the retained
        // store. Inherit enumerates afresh in both cases and keeps the
        // additive behavior except owner Swarm entries: every enumerated
        // entry that carries the owner Swarm identity by transport is
        // always suppressed, so a worker can never talk to the owner's
        // daemon with the owner's identity in either policy, whatever the
        // entry is named. An allow-listed name that matches the identity
        // is rejected at launch instead of re-admitted.
        let controller_executable = plan.swarm_executable.to_str();
        let (mcp_disables, plugin_disables) = if plan.mcp_policy == McpPolicy::Minimal {
            let surface = if plan.resume_subject.is_none() {
                crate::discovery::frozen_mcp_surface(&plan.profile, &params.command_id)?
            } else {
                let probe = NativeLaunch {
                    program: plan.program.clone(),
                    args: plan
                        .route
                        .args_with_native_subagents(plan.native_subagents.as_deref())?,
                    cwd: plan.workspace.clone(),
                    environment: plan.environment.clone(),
                };
                crate::discovery::read_effective_mcp_surface(
                    &probe,
                    &plan.frozen_store,
                    &plan.metadata_secrets,
                    &plan.secrets,
                )
                .await
                .map_err(|error| {
                    pre_dispatch_read_error(
                        error,
                        ErrorCode::ProfileError,
                        "Codex minimal MCP server enumeration failed before worker spawn",
                    )
                })?
            };
            let mut disables = compute_disables(
                &surface.servers,
                &plan.mcp_allow,
                &plan.mcp_server_name,
                &plan.metadata_secrets,
                controller_executable,
                plan.mcp_cloud_hostname.as_deref(),
            )?;
            if let Some(apps) = synthetic_apps_disable(&plan.mcp_allow) {
                disables.push(apps);
            }
            let plugins = compute_plugin_disables(&surface.plugins, &plan.mcp_allow)?;
            for stub in synthetic_swarm_owner_disables() {
                if !disables.iter().any(|kept| kept.name == stub.name) {
                    disables.push(stub);
                }
            }
            (disables, plugins)
        } else {
            let probe = NativeLaunch {
                program: plan.program.clone(),
                args: plan
                    .route
                    .args_with_native_subagents(plan.native_subagents.as_deref())?,
                cwd: plan.workspace.clone(),
                environment: plan.environment.clone(),
            };
            let surface = crate::discovery::read_effective_mcp_surface(
                &probe,
                &plan.frozen_store,
                &plan.metadata_secrets,
                &plan.secrets,
            )
            .await
            .map_err(|error| {
                pre_dispatch_read_error(
                    error,
                    ErrorCode::ProfileError,
                    "Codex MCP server enumeration failed before worker spawn",
                )
            })?;
            let mut disables = compute_owner_disables(
                &surface.servers,
                &plan.mcp_server_name,
                controller_executable,
                plan.mcp_cloud_hostname.as_deref(),
                &plan.metadata_secrets,
            )?;
            for stub in synthetic_swarm_owner_disables() {
                if !disables.iter().any(|kept| kept.name == stub.name) {
                    disables.push(stub);
                }
            }
            (disables, Vec::new())
        };
        let launch = NativeLaunch {
            program: plan.program.clone(),
            args: plan.route.args_with_agent_mcp(
                &plan.mcp_server_name,
                &plan.swarm_executable,
                &plan.data_dir,
                &plan.mcp_cwd,
                plan.agent_mcp_url.as_deref(),
                &params.agent_id,
                params.generation,
                &mcp_disables,
                &plugin_disables,
                plan.native_subagents.as_deref(),
                plan.provider_probe,
                crate::instructions::project_doc_override(&plan.profile),
            )?,
            cwd: plan.workspace.clone(),
            environment: plan.environment.clone(),
        };
        let launch = crate::discovery::pinned_launch_for_binding(&launch, &plan.frozen_store)?;
        // Both stdio and detached Agents have the host's start-bound journal.
        // Establish the source before spawning a process that can emit facts.
        let journal = self.open_agent_runtime_journal(params).await?;
        let attachment = self.attachment.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::TransportClosed,
                "Codex daemon connection monitor is missing",
            )
        })?;
        let mut native = NativeProcess::spawn_backpressured(
            launch.clone(),
            SecretPolicy::new(plan.secrets.iter().cloned()),
        )
        .await?;
        let frames = native.take_frames()?;
        let stream = native.stream_state();
        let native_client = native.client();
        let deadlines =
            self.start_agent_runtime_monitor(params, journal.clone(), attachment.clone());
        let events = events::spawn(
            frames,
            stream,
            native_client.clone(),
            peer.clone(),
            EventConfig {
                credential: plan.credential.clone(),
                agent_id: params.agent_id.clone(),
                generation: params.generation,
                secrets: plan.secrets.clone(),
                native_scope: String::new(),
                codex_home: None,
                publish_account_quota: matches!(&plan.route, CodexRoute::Direct),
                deadline_activity: deadlines.as_ref().map(|deadline| deadline.activity.clone()),
                runtime_source: (journal, attachment.peer),
            },
        );
        let mut session = AgentSession {
            agent_id: params.agent_id.clone(),
            generation: params.generation,
            start_command_id: params.command_id.clone(),
            phase: SessionPhase::Unknown,
            thread_id: None,
            native_scope: String::new(),
            selected_model: String::new(),
            cyber_access_program: plan.cyber_access_program,
            selected_effort: None,
            native_effort: None,
            collaboration_mode: plan.collaboration_mode,
            secrets: plan.secrets.clone(),
            native,
            native_client,
            launch,
            principal: None,
            restart: None,
            events,
            deadlines,
            current_turn: None,
            stop_command_id: None,
        };

        if let Err(error) = register_native_process(
            peer,
            &plan.credential,
            &session.agent_id,
            session.generation,
            session.native.pid(),
            "Codex",
            "app-server",
            "thread",
            RPC_TIMEOUT,
        )
        .await
        {
            session.events.close().await;
            if session
                .native
                .terminate(true, Instant::now() + RPC_TIMEOUT)
                .await
                .is_err()
            {
                self.session = Some(session);
                let message = format!(
                    "{}; owned app-server cleanup is unconfirmed; no thread or input was sent",
                    error.message
                );
                return Err(contextual_error(error, ErrorCode::Unknown, message));
            }
            let error = session.native_client.diagnostic_error(error);
            self.failed_start = Some(FailedStart);
            return Err(error);
        }
        Ok(session)
    }

    /// Dispatch thread start or resume on the spawned worker: native
    /// initialize, resume scope and preflight, thread dispatch and exact
    /// thread-identity readback. Uncertain native effects are kept
    /// unknown and never replayed.
    async fn dispatch_thread_start(
        &mut self,
        mut session: AgentSession,
        params: AgentStartParams,
        plan: ValidatedStartPlan,
    ) -> Result<Value> {
        let (selected, native_scope, codex_home) = match Self::initialize_native(
            &session.native_client,
            &plan.workspace,
            plan.requested_model.as_deref(),
            plan.daemon_model.as_deref(),
            plan.requested_effort.as_deref(),
            plan.collaboration_mode.is_some(),
            NativeStartContext {
                route: &plan.route,
                store: &plan.frozen_store,
                catalogue_digest: plan.catalogue_digest.as_deref(),
                metadata_secrets: &plan.metadata_secrets,
                resuming: plan.resume_subject.is_some(),
                cyber_access_program: plan.cyber_access_program,
            },
        )
        .await
        {
            Ok(selected) => selected,
            Err(error) => {
                let error = discard_failed_start(&mut session, error).await;
                return self.settle_pre_dispatch_outcome(
                    session,
                    &params,
                    error,
                    "owned app-server cleanup is unconfirmed; no thread or input was sent",
                );
            }
        };
        if let Err(error) = session.events.set_codex_home(codex_home).await {
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread or input was sent",
            );
        }
        session.selected_model = selected.id.clone();
        session.selected_effort = selected.effort.clone();
        session.native_scope = native_scope;
        session.principal = prove_current_principal(&session.native_client, &plan.route)
            .await
            .ok()
            .flatten();

        #[cfg(windows)]
        if plan.sandbox_mode == NativeSandboxMode::WorkspaceWrite
            && let Err(error) = verify_windows_sandbox_ready(&session.native_client).await
        {
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread or input was sent",
            );
        }

        if let Some(subject) = &plan.resume_subject {
            if subject.native_scope != session.native_scope {
                let error = discard_failed_start(
                    &mut session,
                    Error::new(
                        ErrorCode::ProfileError,
                        "Codex resume subject is outside the authenticated native scope",
                    ),
                )
                .await;
                return self.settle_pre_dispatch_outcome(
                    session,
                    &params,
                    error,
                    "owned app-server cleanup is unconfirmed; no thread/resume or input was sent",
                );
            }
            session.thread_id = Some(subject.native_ref.clone());
        }

        self.open_prepared_thread(
            session,
            PreparedThread {
                params,
                plan,
                selected,
            },
        )
        .await
    }

    async fn open_prepared_thread(
        &mut self,
        mut session: AgentSession,
        prepared: PreparedThread,
    ) -> Result<Value> {
        let PreparedThread {
            params,
            plan,
            selected,
        } = prepared;
        if let Some(subject) = &plan.resume_subject
            && let Err(error) = verify_resume_preflight(
                &session.native_client,
                &subject.native_ref,
                subject.retained_turn.as_deref(),
                subject.retained_turn_unknown,
            )
            .await
        {
            let message = format!(
                "Codex resume preflight failed before thread/resume dispatch: {}",
                error.message
            );
            // Only prerequisite reads ran; native thread effects were not dispatched.
            let error = pre_dispatch_read_error(error, ErrorCode::NativeReadback, &message);
            let error = discard_failed_start(&mut session, error).await;
            return self.settle_pre_dispatch_outcome(
                session,
                &params,
                error,
                "owned app-server cleanup is unconfirmed; no thread/resume or input was sent",
            );
        }
        // Deny via agents.enabled=false and multi_agent_v2=false: the deprecated
        // features.multi_agent key is ignored by the version override and only
        // logs a deprecation warning per session.
        // Apply the documented dotted config overrides to every start and resume,
        // including profiles that preserve the native reasoning-effort default.
        let thread_config = NativeThreadConfigOverrides::from_profile(
            selected.effort.clone(),
            plan.native_subagents.as_deref(),
            params.pass_agent_identity_to_shell.unwrap_or(true),
            &params.commit_roots,
        );
        let (thread_method, params_value) = if let Some(subject) = &plan.resume_subject {
            (
                "thread/resume",
                agent_resume_params(
                    &plan,
                    &params,
                    &selected.id,
                    &subject.native_ref,
                    thread_config,
                )?,
            )
        } else {
            let params = NativeThreadStartParams {
                cwd: Some(plan.workspace.to_string_lossy().into_owned()),
                model: Some(selected.id.clone()),
                model_provider: Some(plan.route.provider().to_owned()),
                sandbox: Some(plan.sandbox_mode),
                approval_policy: Some(json!(plan.approval_policy.clone())),
                developer_instructions: params.owner_rules.clone(),
                config: thread_config,
                service_tier: None,
                ephemeral: None,
            };
            (
                "thread/start",
                serde_json::to_value(params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex thread/start params could not be encoded",
                    )
                })?,
            )
        };
        let response_value = match session
            .native_client
            .call(thread_method, params_value, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Ok(value) => value,
            Err(error)
                if let Some(subject) = plan.resume_subject.as_ref()
                    && is_archive_refusal(&error, &subject.native_ref) =>
            {
                let binding = ArchivedResumeBinding {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                    command_id: params.command_id.clone(),
                    native_ref: subject.native_ref.clone(),
                };
                self.session = Some(session);
                self.pending_resume = Some(Box::new(PreparedThread {
                    params,
                    plan,
                    selected,
                }));
                return Ok(json!(AgentStartBlocker::NativeSessionArchived(binding)));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                let error = discard_failed_start(&mut session, error).await;
                self.failed_start = Some(FailedStart);
                return Err(error);
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                let message = format!("Codex {thread_method} was not dispatched");
                let code = error.code.clone();
                let error = contextual_error(error, code, message);
                let error = discard_failed_start(&mut session, error).await;
                self.failed_start = Some(FailedStart);
                return Err(error);
            }
            Err(error) => {
                self.session = Some(session);
                return Err(contextual_error(
                    error,
                    ErrorCode::Unknown,
                    format!(
                        "Codex {thread_method} may have changed native state; it will not be repeated"
                    ),
                ));
            }
        };
        let readback: ThreadStartReadback = match serde_json::from_value::<ThreadStartReadback>(
            response_value.clone(),
        ) {
            Ok(readback)
                if !readback.thread.id.trim().is_empty()
                    && plan
                        .resume_subject
                        .as_ref()
                        .is_none_or(|subject| subject.native_ref == readback.thread.id) =>
            {
                readback
            }
            _ => {
                if let Some(thread_id) = response_value
                    .get("thread")
                    .and_then(|thread| thread.get("id"))
                    .and_then(Value::as_str)
                {
                    session.thread_id = Some(thread_id.to_owned());
                }
                self.session = Some(session);
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "Codex {thread_method} returned without the exact expected thread identity"
                    ),
                ));
            }
        };
        session.thread_id = Some(readback.thread.id.clone());
        // Remember the actual native selection for collaboration settings
        // replacement (see send_command); effective reporting uses this
        // same readback value, never a fabricated effort.
        session.native_effort = readback.reasoning_effort.clone();
        if plan.resume_subject.is_some()
            && response_value
                .get("thread")
                .is_none_or(|thread| thread_state(thread) != "idle")
        {
            self.session = Some(session);
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex thread/resume did not prove the resumed thread idle; no input was sent",
            ));
        }
        self.settle_start_readiness(session, params, plan, readback, selected)
            .await
    }

    /// Settle start readiness for the dispatched thread: deliver the
    /// coordination skill, read back the MCP inventory, verify the
    /// effective profile against the frozen plan, commit ready and report.
    async fn settle_start_readiness(
        &mut self,
        mut session: AgentSession,
        params: AgentStartParams,
        plan: ValidatedStartPlan,
        readback: ThreadStartReadback,
        selected: SelectedModel,
    ) -> Result<Value> {
        if let Err(error) = verify_sandbox(
            &readback,
            &plan.permissions,
            &plan.workspace,
            &params.commit_roots,
        )
        .and_then(|()| {
            verify_thread_settings(
                &readback,
                &selected,
                &plan.route,
                &plan.workspace,
                &plan.approval_policy,
            )
        }) {
            let error = discard_failed_start(&mut session, error).await;
            if session.phase == SessionPhase::Unknown {
                self.session = Some(session);
                return Err(unconfirmed_start_cleanup_error(
                    error,
                    "owned app-server cleanup is unconfirmed; no input was sent",
                ));
            }
            let mut failure = eliot_plugin::session::failed_start_value(&params, error);
            failure["native_scope"] = json!(session.native_scope);
            failure["native_ref"] = json!(readback.thread.id);
            self.failed_start = Some(FailedStart);
            return Ok(failure);
        }
        let SelectedModel {
            id: selected_model,
            effort: selected_effort,
            catalogue_omits_model,
        } = selected;
        // Expose the daemon-materialized coordination skill before any
        // input is sent: without it the Agent would start believing it has
        // no skill. The roots replace nothing on disk; a failed delivery
        // fails the start like any rejected dispatch.
        if !plan.provider_probe
            && let Err(error) = deliver_swarm_skill(&session.native_client, &plan.data_dir).await
        {
            let error = discard_failed_start(&mut session, error).await;
            self.failed_start = Some(FailedStart);
            return Err(error);
        }
        // Requested vs observed MCP surface: read the thread-scoped
        // `mcpServerStatus/list` inventory now that the owned thread is
        // loaded (pre-thread runtimes are unavailable per the installed
        // schema, so this read cannot move earlier). Minimal fails closed
        // here when the surface is unverifiable, shows an enabled
        // non-allowed server, or omits the Agent-scoped server; inherit
        // performs no inventory readback and reports the set as unknown
        // instead of echoing the requested set. No input has been sent: the
        // thread is empty, and a failed start settles deterministically
        // like any rejected dispatch.
        let mcp_readback = if plan.mcp_policy == McpPolicy::Minimal {
            match Self::read_mcp_status(
                &session.native_client,
                &readback.thread.id,
                Some(&plan.mcp_allow),
                (!plan.provider_probe).then_some(plan.mcp_server_name.as_str()),
                &[],
                &plan.metadata_secrets,
                None,
            )
            .await
            {
                Ok(inventory) => inventory,
                Err(error) => {
                    let error = discard_failed_start(&mut session, error).await;
                    self.failed_start = Some(FailedStart);
                    return Err(error);
                }
            }
        } else {
            // Inherit keeps the exact previous startup path: no inventory
            // RPCs. Each inventory RPC owns up to the whole outer
            // `agent.start` budget, so even an optional read regresses
            // default startup; the set stays unknown instead.
            McpReadback::unverified()
        };
        // The thread echoed every explicit effort. A Responses route's echo
        // alone does not prove provider support for the requested tier.
        let effort_verified = plan.route.requires_chatgpt() && selected_effort.is_some();
        // The thread request always names the selected model (the requested
        // one, or the catalogue default), so its echo proves the native
        // admission of that model.
        let model_verified = readback.model == selected_model;
        // Names only from the native inventory; `None` stays null so an
        // unobserved surface is never reported as an observed one.
        let mcp_servers = mcp_readback
            .servers
            .map(|servers| Value::Array(servers.into_iter().map(Value::String).collect()))
            .unwrap_or(Value::Null);
        let effective = json!({
            "model": readback.model.clone(),
            "model_provider": readback.model_provider.clone(),
            "cwd": readback.cwd.clone(),
            "permissions": readback.sandbox.clone(),
            "approval_policy": readback.approval_policy.clone(),
            "effort": readback.reasoning_effort.clone(),
            "model_verified": model_verified,
            "effort_verified": effort_verified,
            "mcp_policy": plan.mcp_policy.as_str(),
            "mcp_servers": mcp_servers,
            "mcp_servers_verified": mcp_readback.verified,
        });
        let effective = with_model_catalogue_diagnostic(effective, catalogue_omits_model);
        let effective = with_context_points(
            effective,
            &[InjectPoint::NextInput, InjectPoint::ActiveTurn],
        );
        if let Err(error) = session
            .events
            .ready(
                session.native_scope.clone(),
                readback.thread.id.clone(),
                effective.clone(),
            )
            .await
        {
            session.phase = SessionPhase::Unknown;
            self.session = Some(session);
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "Codex thread is known but session.ready was not acknowledged: {}",
                    error.message
                ),
            ));
        }
        session.phase = SessionPhase::Ready;
        let mut result = json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": "ready",
            "native_scope": session.native_scope.clone(),
            "native_ref": readback.thread.id,
            "requested": {
                "model": plan.requested_model.clone(),
                "effort": selected_effort,
                "cwd": plan.workspace.to_string_lossy(),
                "permissions": plan.permissions.clone(),
                "approval_policy": plan.approval_policy.clone(),
                "mcp_policy": plan.mcp_policy.as_str(),
                "mcp_allow": plan.mcp_allow.clone(),
            },
            "effective": effective,
        });
        if let Some(mode) = session.collaboration_mode {
            result["requested"]["collaboration_mode"] = json!(mode);
        }
        session.restart = Some(Box::new(AgentRestart { params, plan }));
        self.session = Some(session);
        Ok(result)
    }

    /// Settle a pre-effect start failure after `discard_failed_start`.
    /// `session` is the owned post-discard session (phase Stopped or Unknown).
    /// Unconfirmed cleanup retains the controller with unknown; confirmed
    /// cleanup returns the authoritative failed-start value for exact replay
    /// (a residual unclassified pre-dispatch read failure becomes
    /// native_readback: no thread/resume/input was dispatched, but it is not a
    /// model refusal).
    fn settle_pre_dispatch_outcome(
        &mut self,
        session: AgentSession,
        params: &AgentStartParams,
        error: Error,
        unconfirmed_context: &str,
    ) -> Result<Value> {
        if session.phase == SessionPhase::Unknown {
            let error = unconfirmed_start_cleanup_error(error, unconfirmed_context);
            self.session = Some(session);
            return Err(error);
        }
        let error = if error.code == ErrorCode::Unknown {
            let message = format!(
                "Codex pre-dispatch metadata read failed before thread dispatch: {}",
                error.message
            );
            pre_dispatch_read_error(error, ErrorCode::NativeReadback, &message)
        } else {
            error
        };
        let error = eliot_plugin::session::classify_start_failure(error, "codex", "prepare");
        let value = eliot_plugin::session::failed_start_value(params, error);
        self.failed_start = Some(FailedStart);
        Ok(value)
    }
}

/// Expose the daemon-materialized `eliot-swarm` skill to the owned
/// app-server process. `skills/extraRoots/set` replaces the process-level
/// extra roots used to discover standalone skills without persisting them
/// (installed 0.167.1 app-server schema; connection-wide, after
/// initialize). The plugin owns one app-server per Agent generation, so
/// the roots are effectively per-session; the checkout and the global
/// skill locations stay untouched.
pub(super) async fn deliver_swarm_skill(
    native_client: &NativeClient,
    data_dir: &Path,
) -> Result<()> {
    let roots = skill::skill_root(data_dir).join("skills");
    let roots = roots
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex skill roots path is not UTF-8"))?;
    native_client
        .call(
            "skills/extraRoots/set",
            json!({ "extraRoots": [roots] }),
            Instant::now() + RPC_TIMEOUT,
        )
        .await
        .map_err(|error| {
            Error::new(
                ErrorCode::SkillUnavailable,
                format!("Codex skill roots were not delivered: {}", error.message),
            )
        })?;
    Ok(())
}

fn is_archive_refusal(error: &Error, thread_id: &str) -> bool {
    error.code == ErrorCode::NativeRejected
        && error.failure_where.as_deref() == Some("plugin.codex.native.response")
        && error.message.as_str()
            == format!(
                "session {thread_id} is archived. Run `codex unarchive {thread_id}` to unarchive it first."
            )
}

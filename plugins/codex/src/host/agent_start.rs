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
        eliot_plugin::session::validate_start_identity(&params, "Codex")?;
        ensure_fresh_start(
            self.session.is_some() || self.task_session.is_some(),
            "Codex",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let plan = validate_start_plan(&params, initialized)?;
        if let Some(limits) = params.deadlines {
            self.attachment.deadlines.send_replace(limits);
        }
        let mut session = self.spawn_owned_session(&plan, &params, peer).await?;
        let selected = match plan.worker.initialize(&session.native_client).await {
            Ok(selected) => selected,
            Err(error) => return self.start_error(session, &params, error).await,
        };
        session.native_scope = plan.worker.store.native_scope.clone();
        session.selected_model = selected.id.clone();
        session.selected_effort = selected.effort.clone();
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

    async fn start_error(
        &mut self,
        mut session: AgentSession,
        params: &AgentStartParams,
        error: Error,
    ) -> Result<Value> {
        let error = discard_failed_start(&mut session, error).await;
        if session.phase == SessionPhase::Unknown {
            self.session = Some(session);
            return Err(error.with_code(ErrorCode::Unknown));
        }
        let error = eliot_plugin::session::classify_start_failure(error, "codex", "prepare");
        let mut failure = eliot_plugin::session::failed_start_value(params, error);
        if let Some(thread) = session.thread_id {
            failure["native_scope"] = json!(session.native_scope);
            failure["native_ref"] = json!(thread);
        }
        Ok(failure)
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
        session
            .native_client
            .call(
                &crate::settings::load_or_defaults()
                    .protocol
                    .thread_unarchive_method,
                json!({"threadId":binding.native_ref}),
                Instant::now() + rpc_timeout(),
            )
            .await?;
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
    async fn spawn_owned_session(
        &mut self,
        plan: &ValidatedStartPlan,
        params: &AgentStartParams,
        peer: &PeerClient,
    ) -> Result<AgentSession> {
        let mut launch = plan.worker.launch(&plan.mcp_server_name).await?;
        if let Some((secret, _)) = &plan.task_stop {
            launch
                .environment
                .push(("ELIOT_TASK_STOP_SECRET".into(), secret.clone()));
            let mut args = Vec::new();
            crate::route::push_override(&mut args, "notify", "[]".into());
            crate::route::push_override(
                &mut args,
                "shell_environment_policy.set.ELIOT_TASK_STOP_SECRET",
                r#""""#.into(),
            );
            launch.args.splice(..0, args);
        }
        let credential = &self.initialized.as_ref().expect("initialized").credential;
        launch.args.splice(
            ..0,
            crate::route::agent_mcp(
                &plan.mcp_server_name,
                &plan.worker.executable,
                &plan.data_dir,
                &plan.worker.workspace,
                plan.agent_mcp_url.as_deref(),
                params,
            )?,
        );
        // Both stdio and detached Agents have the host's start-bound journal.
        // Establish the source before spawning a process that can emit facts.
        let journal = self.open_journal(Binding::from(params)).await?;
        let attachment = self.attachment.clone();
        let mut native = NativeProcess::spawn_backpressured(
            launch,
            SecretPolicy::new(plan.worker.target.secrets.iter().cloned()),
        )
        .await?;
        let frames = native.take_frames()?;
        let stream = native.stream_state();
        let native_client = native.client();
        let events = events::spawn(
            frames,
            stream,
            native_client.clone(),
            peer.clone(),
            EventConfig {
                task_attempt: params.task_attempt,
                read_hook: plan.task_stop.is_some(),
                credential: credential.clone(),
                agent_id: params.agent_id.clone(),
                generation: params.generation,
                secrets: plan.worker.target.secrets.clone(),
                native_scope: String::new(),
                publish_account_quota: matches!(&plan.worker.route, CodexRoute::Direct),
                attachment: attachment.clone(),
                start_id: params.command_id.clone(),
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
            cyber_access_program: plan.worker.cyber_access_program,
            selected_effort: None,
            native_effort: None,
            collaboration_mode: plan.worker.fields.collaboration_mode,
            secrets: plan.worker.target.secrets.clone(),
            native,
            native_client,
            events,
            stop_command_id: None,
        };

        if let Err(error) = register_native_process(
            peer,
            credential,
            &session.agent_id,
            session.generation,
            session.native.pid(),
            "Codex",
            "app-server",
            "thread",
            rpc_timeout(),
        )
        .await
        {
            return Err(discard_failed_start(&mut session, error).await);
        }
        Ok(session)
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

        let thread = plan.resume_subject.as_ref().map(|s| s.native_ref.as_str());
        let settings = crate::settings::load_or_defaults();
        let (method, mut request) = plan.worker.fields.thread_params(
            &settings,
            &plan.worker.route,
            &plan.worker.workspace,
            &selected,
            params.owner_rules.as_deref(),
            thread,
        );
        if !params.commit_roots.is_empty() {
            request["config"]["sandbox_workspace_write.writable_roots"] =
                json!(params.commit_roots);
            if thread.is_some() {
                let mut roots = vec![plan.worker.workspace.to_string_lossy().into_owned()];
                roots.extend(params.commit_roots.iter().cloned());
                request["runtimeWorkspaceRoots"] = json!(roots);
            }
        }
        if params.pass_agent_identity_to_shell == Some(false) {
            request["config"]["shell_environment_policy"] = json!({"filters":{
                "ELIOT_HOME":"exclude","ELIOT_AGENT_DATA_DIR":"exclude","ELIOT_AGENT_DATA_SCOPE":"exclude",
                "ELIOT_AGENT_ID":"exclude","ELIOT_AGENT_GENERATION":"exclude","ELIOT_AGENT_TOKEN":"exclude"
            }});
        }
        if let Some((_, hooks)) = &plan.task_stop {
            request["config"]["hooks"] = hooks.clone();
            if params.pass_agent_identity_to_shell == Some(false) {
                request["config"]["shell_environment_policy"]["set"]["ELIOT_TASK_STOP_SECRET"] =
                    json!("");
            }
        }
        // thread/resume can emit usage for the retained thread before its reply.
        // Bind the thread before the event reader consumes those notifications.
        let state = session.events.state.clone();
        let mut events = state.lock().await;
        let response = match session
            .native_client
            .call(method, request, Instant::now() + rpc_timeout())
            .await
        {
            Ok(value) => value,
            Err(error)
                if let Some(id) = thread
                    && is_archive_refusal(&error, id) =>
            {
                let binding = ArchivedResumeBinding {
                    agent_id: params.agent_id.clone(),
                    generation: params.generation,
                    command_id: params.command_id.clone(),
                    native_ref: id.to_owned(),
                };
                self.session = Some(session);
                self.pending_resume = Some(Box::new(PreparedThread {
                    params,
                    plan,
                    selected,
                }));
                return Ok(json!(AgentStartBlocker::NativeSessionArchived(binding)));
            }
            Err(error)
                if error.code == ErrorCode::NativeRejected
                    || native_no_write(error.code.as_str()) =>
            {
                return self.start_error(session, &params, error).await;
            }
            Err(error) => {
                self.session = Some(session);
                return Err(error.with_code(ErrorCode::Unknown));
            }
        };
        let ready = async {
            let readback = plan.worker.fields.check_thread(
                &settings.dictionaries,
                &response,
                &selected,
                &plan.worker.route,
                &plan.worker.workspace,
                thread,
            )?;
            session.thread_id = Some(readback.thread.id.clone());
            session.native_effort = readback.reasoning_effort.clone();
            session
                .native_client
                .call(
                    &settings.protocol.skills_extra_roots_method,
                    json!({"extraRoots":[skill::skill_root(&plan.data_dir).join("skills")]}),
                    Instant::now() + rpc_timeout(),
                )
                .await
                .map_err(|e| e.with_code(ErrorCode::SkillUnavailable))?;
            let mcp = if plan.worker.mcp_policy == McpPolicy::Minimal {
                Some(
                    Self::read_mcp_status(
                        &session.native_client,
                        &readback.thread.id,
                        Some(&plan.worker.mcp_allow),
                        Some(&plan.mcp_server_name),
                        &[],
                        &plan.worker.target.metadata_secrets,
                        None,
                    )
                    .await?,
                )
            } else {
                None
            };
            let effective = start_effective_readback(StartEffectiveReadback {
                model: Some(readback.model),
                model_verified: Some(true),
                effort: readback.reasoning_effort,
                effort_verified: plan.worker.route.requires_chatgpt() && selected.effort.is_some(),
                cwd: Some(Some(readback.cwd)),
                mcp_servers: Some((json!(mcp), mcp.is_some())),
                mcp_policy: Some(plan.worker.mcp_policy.as_str().to_owned()),
                permissions: Some(readback.sandbox),
                catalogue_omits_model: selected.catalogue_omits_model,
                context_points: vec![InjectPoint::NextInput, InjectPoint::ActiveTurn],
                extra: vec![
                    ("model_provider".into(), json!(readback.model_provider)),
                    ("approval_policy".into(), readback.approval_policy),
                ],
                ..Default::default()
            });
            events
                .ready(
                    session.native_scope.clone(),
                    readback.thread.id.clone(),
                    effective.clone(),
                )
                .await?;
            let requested = start_requested_plan(StartRequestedPlan {
                model: plan.worker.fields.model,
                effort: selected.effort,
                cwd: plan.worker.workspace.to_string_lossy().into_owned(),
                permissions: Some(plan.worker.fields.permissions.as_str().to_owned()),
                approval_policy: Some(plan.worker.fields.approval_policy.as_str().to_owned()),
                mcp_policy: Some(plan.worker.mcp_policy.as_str().to_owned()),
                mcp_allow: Some(plan.worker.mcp_allow),
                extra: session
                    .collaboration_mode
                    .map(|mode| ("collaboration_mode".to_owned(), json!(mode)))
                    .into_iter()
                    .collect(),
                ..Default::default()
            });
            Ok(start_ready_result(
                &params,
                &session.native_scope,
                &readback.thread.id,
                requested,
                effective,
            ))
        }
        .await;
        match ready {
            Ok(value) => {
                session.phase = SessionPhase::Ready;
                self.session = Some(session);
                Ok(value)
            }
            Err(error) => self.start_error(session, &params, error).await,
        }
    }
}
fn is_archive_refusal(error: &Error, thread_id: &str) -> bool {
    let template = crate::settings::load_or_defaults()
        .errors
        .archive_refusal_message;
    let message = template.replace("{thread_id}", thread_id);
    error.code == ErrorCode::NativeRejected
        && error.failure_where.as_deref() == Some("plugin.codex.native.response")
        && error.message.as_str() == message
}

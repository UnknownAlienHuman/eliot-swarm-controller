use super::*;

// Leave time for turn dispatch and a reply inside the daemon's call budgets.
const AGENT_RESTART_BUDGET: Duration = Duration::from_secs(20);
const AGENT_RESTART_SEND_BUDGET: Duration = Duration::from_secs(25);

fn unknown_send_result(
    session: &mut AgentSession,
    request_started_at: Instant,
    reason: &str,
) -> Result<Value> {
    session.phase = SessionPhase::Unknown;
    if session
        .events
        .status()
        .session_history_failure_at
        .is_some_and(|failure| failure > request_started_at)
    {
        return Ok(json!({
            "state": "unknown",
            "reason": reason,
            "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
        }));
    }
    Err(Error::new(ErrorCode::Unknown, reason))
}

impl CodexPlugin {
    pub(super) async fn command(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: AgentCommandParams = decode(raw, "Codex agent.command params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        if !matches!(params.verb, AgentCommandVerb::Interrupt)
            && let Some(session) = &self.session
            && let Some(deadlines) = &session.deadlines
            && *deadlines.dispatch_closed.borrow()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent Runtime deadline closed dispatch",
            ));
        }
        match &params.verb {
            AgentCommandVerb::Send => self.send_command(params, peer).await,
            AgentCommandVerb::Compact => self.compact_command(params).await,
            AgentCommandVerb::Steer => self.steer(params).await,
            AgentCommandVerb::Inject => self.inject_active_turn(params).await,
            AgentCommandVerb::Interrupt => self.interrupt(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_request(params).await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Codex plugin command verb is not implemented",
            )),
        }
    }

    async fn compact_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let Some(session) = self.session.as_mut() else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex Agent session has not started",
            ));
        };
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.turn_id.is_some() || params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "compact requires an idle generation and takes no turn or request binding",
            ));
        }
        let command_id = params.command_id.clone();
        let event_status = session.events.status();
        // current_turn retains the last accepted input for teardown. The
        // committed event state and native thread readback prove quiescence.
        if session.phase != SessionPhase::Ready
            || !event_status.ready
            || event_status.active_turn_id.is_some()
            || event_status.source_unknown
            || event_status.batch_unknown
        {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex compact requires a ready idle session",
            }));
        }
        let Some(thread_id) = session
            .thread_id
            .as_deref()
            .filter(|thread_id| event_status.thread_id.as_deref() == Some(*thread_id))
            .map(str::to_owned)
        else {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex compact has no exact owned thread",
            }));
        };
        let thread = match read_owned_thread(&session.native_client, &thread_id).await {
            Ok(thread) => thread,
            Err(_) => {
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex thread/read did not prove an idle owned thread",
                }));
            }
        };
        if thread_state(&thread) != "idle" {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex native thread is not idle",
            }));
        }
        let previous_turn =
            match read_latest_native_turn_status(&session.native_client, &thread_id).await {
                Ok(turn) => turn,
                Err(_) => {
                    return Ok(json!({
                        "state": "rejected",
                        "command_id": command_id,
                        "reason": "Codex newest native turn readback is unavailable",
                    }));
                }
            };
        if previous_turn.as_ref().is_some_and(|(_, status)| {
            !matches!(status.as_str(), "completed" | "failed" | "interrupted")
        }) {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": "Codex newest native turn is not terminal",
            }));
        }
        if let Err(error) = session
            .events
            .begin_compaction(command_id.clone(), previous_turn.map(|(turn, _)| turn))
            .await
        {
            return Ok(json!({
                "state": "rejected",
                "command_id": command_id,
                "reason": error.code,
            }));
        }
        let compact_params = NativeThreadCompactStartParams {
            thread_id: thread_id.clone(),
        };
        use CompactionFailureStage::{Lifecycle, NativeEvent, NativeReply, Readback};
        let secrets = SecretPolicy::new(session.secrets.iter().cloned());
        let incomplete = |state, receipt_id, stage, message: &str| {
            let message = secrets
                .redact_text(message)
                .trim()
                .chars()
                .take(768)
                .collect();
            let mut value = json!({
                "state": state,
                "command_id": command_id,
                "compaction": {"completed": false},
                "compaction_failure": CompactionFailure { stage, message },
            });
            if let Some(receipt_id) = receipt_id {
                value["compaction"]["receipt_id"] = json!(receipt_id);
            }
            value
        };
        let response = match session
            .native_client
            .call(
                "thread/compact/start",
                serde_json::to_value(compact_params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Codex compact params could not be encoded",
                    )
                })?,
                Instant::now() + RPC_TIMEOUT,
            )
            .await
        {
            Ok(response) => response,
            Err(error)
                if error.code == ErrorCode::NativeRejected
                    && crate::native::types::history_missing_tool_output(&error.message) =>
            {
                session.phase = SessionPhase::Unknown;
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex rejected compaction because its native tool history is incomplete",
                    "compaction": {"completed": false},
                    "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
                }));
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                if session
                    .events
                    .clear_compaction(command_id.clone())
                    .await
                    .is_err()
                {
                    session.phase = SessionPhase::Unknown;
                    let stage = if error.code == ErrorCode::NativeRejected {
                        NativeReply
                    } else {
                        Lifecycle
                    };
                    return Ok(incomplete("unknown", None, stage, &error.message));
                }
                return Ok(json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "reason": "Codex rejected native compaction before acceptance",
                }));
            }
            Err(error) => {
                session.phase = SessionPhase::Unknown;
                return Ok(incomplete("unknown", None, Lifecycle, &error.message));
            }
        };
        if serde_json::from_value::<NativeThreadCompactStartResponse>(response).is_err() {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete(
                "unknown",
                None,
                Lifecycle,
                "Codex compact/start reply did not match its native schema",
            ));
        }
        if let Err(error) = session.events.accept_compaction(command_id.clone()).await {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete("unknown", None, Lifecycle, &error.message));
        }
        let progress = match session.events.wait_compaction(&command_id).await {
            Ok(progress) => progress,
            Err(error) => {
                session.phase = SessionPhase::Unknown;
                let status = session.events.status();
                let progress = status
                    .compaction
                    .as_ref()
                    .filter(|progress| progress.command_id == command_id);
                let (stage, message) = progress
                    .and_then(|progress| progress.native_error_for(&command_id))
                    .map_or((Lifecycle, error.message.as_str()), |error| {
                        (NativeEvent, error)
                    });
                let mut outcome = incomplete("unknown", None, stage, message);
                if progress.is_some_and(|progress| progress.history_missing_tool_output) {
                    outcome["native_session_failure"] =
                        json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
                }
                return Ok(outcome);
            }
        };
        if progress.history_missing_tool_output
            && progress.terminal_status.as_deref() != Some("completed")
        {
            session.phase = SessionPhase::Unknown;
            let state = if progress.terminal_status.as_deref() == Some("failed") {
                "failed"
            } else {
                "unknown"
            };
            let reason = "Codex reported incomplete native tool history during compaction";
            let mut outcome = incomplete(
                state,
                progress.turn_id.as_deref(),
                NativeEvent,
                progress.native_error_for(&command_id).unwrap_or(reason),
            );
            outcome["reason"] = json!(reason);
            outcome["native_session_failure"] =
                json!(eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT);
            return Ok(outcome);
        }
        let Some(turn_id) = progress.turn_id.as_deref() else {
            session.phase = SessionPhase::Unknown;
            return Ok(incomplete(
                "unknown",
                None,
                Lifecycle,
                "Codex compaction did not report a native turn ID",
            ));
        };
        let incomplete_turn = |state, message: &str| {
            let (stage, message) = progress
                .native_error_for(&command_id)
                .map_or((Lifecycle, message), |error| (NativeEvent, error));
            incomplete(state, Some(turn_id), stage, message)
        };
        match progress.terminal_status.as_deref() {
            Some(status @ ("failed" | "interrupted")) => Ok(incomplete_turn(
                "failed",
                &format!("Codex reported native compaction {status}"),
            )),
            Some("completed")
                if progress.item_started
                    && progress.item_completed
                    && progress
                        .item_id
                        .as_deref()
                        .is_some_and(|id| !id.trim().is_empty()) =>
            {
                let thread = match read_owned_thread(&session.native_client, &thread_id).await {
                    Ok(thread) => thread,
                    Err(error) => {
                        session.phase = SessionPhase::Unknown;
                        return Ok(incomplete(
                            "unknown",
                            Some(turn_id),
                            Readback,
                            &error.message,
                        ));
                    }
                };
                let latest = match read_latest_native_turn_status(
                    &session.native_client,
                    &thread_id,
                )
                .await
                {
                    Ok(latest) => latest,
                    Err(error) => {
                        session.phase = SessionPhase::Unknown;
                        return Ok(incomplete(
                            "unknown",
                            Some(turn_id),
                            Readback,
                            &error.message,
                        ));
                    }
                };
                if thread_state(&thread) == "idle"
                    && latest.as_ref().is_some_and(|(latest_id, status)| {
                        latest_id == turn_id && status == "completed"
                    })
                {
                    Ok(json!({
                        "state": "applied",
                        "command_id": command_id,
                        "compaction": {"completed": true, "receipt_id": turn_id},
                    }))
                } else {
                    session.phase = SessionPhase::Unknown;
                    Ok(incomplete(
                        "unknown",
                        Some(turn_id),
                        Readback,
                        "Codex readback did not confirm a completed compaction on the owned idle thread",
                    ))
                }
            }
            _ => {
                session.phase = SessionPhase::Unknown;
                Ok(incomplete_turn(
                    "unknown",
                    "Codex did not report a complete native compaction lifecycle",
                ))
            }
        }
    }
    /// Build one native `turn/start` request from the effective model and
    /// effort. Omitted effort omits the wire field (schema: effort
    /// optional, anyOf ReasoningEffort|null), preserving the native
    /// default. Native replaces the full collaboration settings when the
    /// mode is present, so a null effort there would clear the
    /// native-configured selection: carry the actual native readback
    /// instead; no arbitrary reasoning is forced, the requested effort
    /// stays absent and the normal turn `effort` field above stays omitted.
    fn turn_start_params(
        thread_id: String,
        input: Vec<NativeUserInput>,
        model: String,
        effort: Option<String>,
        collaboration_mode: Option<NativeCollaborationModeKind>,
        native_effort: Option<String>,
        cyber_access_program: Option<CyberAccessProgram>,
    ) -> NativeTurnStartParams {
        NativeTurnStartParams {
            thread_id,
            input,
            cwd: None,
            model: Some(model.clone()),
            effort: effort.clone(),
            collaboration_mode: collaboration_mode.map(|mode| NativeCollaborationMode {
                mode,
                settings: NativeCollaborationSettings {
                    model,
                    reasoning_effort: effort.or(native_effort),
                    developer_instructions: None,
                },
            }),
            sandbox_policy: None,
            client_user_message_id: None,
            cyber_access_program,
        }
    }

    async fn send_event_status(session: &AgentSession) -> Result<events::EventStatus> {
        let published = session.events.status();
        if published.failure.is_some() || published.active_turn_id.is_none() {
            return Ok(published);
        }
        let until = Instant::now() + Duration::from_secs(5);
        // Store can release a send as soon as it commits the terminal event.
        // Ask the event actor after that commit, before trusting its snapshot.
        let status = session.events.current_status(until).await?;
        let Some((thread_id, turn_id)) = session
            .thread_id
            .as_deref()
            .zip(status.active_turn_id.as_deref())
            .filter(|_| status.failure.is_none())
        else {
            return Ok(status);
        };
        if !session
            .current_turn
            .as_ref()
            .is_some_and(|(command, turn)| {
                turn == turn_id && status.active_command_id.as_deref() == Some(command.as_str())
            })
        {
            return Ok(status);
        }
        let Some(turn) = find_owned_turn(&session.native_client, thread_id, turn_id, until).await?
        else {
            return Ok(status);
        };
        if !matches!(
            turn["status"].as_str(),
            Some("completed" | "interrupted" | "failed")
        ) {
            return Ok(status);
        }
        let final_text = timeout_at(
            until,
            read_final_text(&session.native_client, thread_id, turn_id, &session.secrets),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex terminal readback timed out",
            )
        })??;
        session
            .events
            .settle_readback(thread_id.to_owned(), turn, final_text, until)
            .await?;
        session.events.current_status(until).await
    }

    async fn restart_agent(session: &mut AgentSession, peer: &PeerClient) -> Result<()> {
        if session.principal.is_none() {
            return Err(account_unavailable_error());
        }
        let restart = session.restart.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex Agent has no retained launch plan",
            )
        })?;
        let plan = &restart.plan;
        let params = &restart.params;
        let thread_id = session.thread_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex Agent has no exact thread to resume",
            )
        })?;
        let client = &session.native_client;
        let latest = read_latest_native_turn_status(client, thread_id).await?;
        let retained_turn = latest.as_ref().map(|(id, _)| id.as_str());
        verify_resume_preflight(client, thread_id, retained_turn, false).await?;
        let mut replacement = NativeProcess::spawn_backpressured(
            session.launch.clone(),
            SecretPolicy::new(session.secrets.iter().cloned()),
        )
        .await?;
        let client = replacement.client();
        let (selected, scope, _) = Self::initialize_native(
            &client,
            &plan.workspace,
            Some(&session.selected_model),
            plan.daemon_model.as_deref(),
            session.selected_effort.as_deref(),
            plan.collaboration_mode.is_some(),
            NativeStartContext {
                route: &plan.route,
                store: &plan.frozen_store,
                catalogue_digest: plan.catalogue_digest.as_deref(),
                metadata_secrets: &plan.metadata_secrets,
                resuming: true,
                cyber_access_program: plan.cyber_access_program,
            },
        )
        .await?;
        prove_replacement_principal(&mut replacement, &plan.route, session.principal.as_ref())
            .await?;
        if scope != session.native_scope {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex replacement is outside the retained native scope",
            ));
        }
        let retire = session.events.begin_restart(client.clone()).await?;
        session.phase = SessionPhase::ReplacingTransport;
        retire.send_replace(true);
        let until = Instant::now() + RPC_TIMEOUT;
        session
            .native
            .transport
            .close_gracefully(until, true)
            .await?;
        session.native.await_output_drained(until).await?;
        session.events.drain_native().await?;

        session.native = replacement;
        session
            .events
            .replace_transport(
                client.clone(),
                session.native.take_frames()?,
                session.native.stream_state(),
            )
            .await?;
        register_native_process(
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
        .await?;
        #[cfg(windows)]
        if plan.sandbox_mode == NativeSandboxMode::WorkspaceWrite {
            verify_windows_sandbox_ready(&client).await?;
        }
        verify_resume_preflight(&client, thread_id, retained_turn, false).await?;
        let config = NativeThreadConfigOverrides::from_profile(
            selected.effort.clone(),
            plan.native_subagents.as_deref(),
            params.pass_agent_identity_to_shell.unwrap_or(true),
            &params.commit_roots,
        );
        let response = client
            .call(
                "thread/resume",
                agent_resume_params(plan, params, &selected.id, thread_id, config)?,
                Instant::now() + RPC_TIMEOUT,
            )
            .await?;
        let idle = response
            .get("thread")
            .is_some_and(|thread| thread_state(thread) == "idle");
        let readback: ThreadStartReadback =
            decode(&response, "Codex replacement omitted thread readback")?;
        if !idle
            || readback.thread.id != thread_id
            || verify_thread_settings(
                &readback,
                &selected,
                &plan.route,
                &plan.workspace,
                &plan.approval_policy,
            )
            .is_err()
            || !sandbox_matches(
                &readback.sandbox,
                &plan.permissions,
                &plan.workspace,
                &params.commit_roots,
            )
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex replacement did not prove the exact idle thread and retained settings",
            ));
        }
        if !plan.provider_probe {
            deliver_swarm_skill(&client, &plan.data_dir).await?;
        }
        if plan.mcp_policy == McpPolicy::Minimal {
            Self::read_mcp_status(
                &client,
                thread_id,
                Some(&plan.mcp_allow),
                (!plan.provider_probe).then_some(plan.mcp_server_name.as_str()),
                &[],
                &plan.metadata_secrets,
                None,
            )
            .await?;
        }
        session.native_client = client;
        session.native_effort = readback.reasoning_effort;
        session.phase = SessionPhase::Ready;
        Ok(())
    }

    async fn send_command(
        &mut self,
        params: AgentCommandParams,
        peer: &PeerClient,
    ) -> Result<Value> {
        let request_received = Instant::now();
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if session.phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex session or event source outcome is unresolved",
            ));
        }
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex send requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Codex input exceeds 512 KiB",
            ));
        }
        let event_status = Self::send_event_status(session).await.map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeNotDispatched,
                format!(
                    "Codex could not reconcile the previous turn. Run swarm interrupt {} before sending again.",
                    session.agent_id
                ),
            )
            .with_where("plugin.codex.command.send")
        })?;
        if let Some(reason) = event_status.failure {
            return Err(Error::new(ErrorCode::NativeNotDispatched, reason)
                .with_where(crate::capabilities::SEND_SOURCE_GATE_LOCATION)
                .with_origin(
                    eliot_core::FailureOrigin::Swarm,
                    crate::capabilities::SEND_SOURCE_GATE_EVIDENCE,
                ));
        }
        if event_status.pending_late_item_readbacks != 0 {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex is verifying the turn binding of a late item",
            )
            .with_where("plugin.codex.command.send")
            .with_origin(
                eliot_core::FailureOrigin::Swarm,
                "send gate refused: late-item turn binding is pending",
            ));
        }
        if event_status.active_turn_id.is_some() {
            return Err(
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "Codex still has an unresolved active turn. Run swarm interrupt {} before sending again.",
                        session.agent_id
                    ),
                )
                    .with_where("plugin.codex.command.send")
                    .with_origin(
                        eliot_core::FailureOrigin::Swarm,
                        "send gate refused: native turn already active",
                    ),
            );
        }
        let combined = with_claimed_context(text, &params.context, "Codex")?;
        let restarted = event_status.network_permission_revoked;
        if restarted {
            let restart_by = request_received + AGENT_RESTART_BUDGET;
            match timeout_at(restart_by, Self::restart_agent(session, peer)).await {
                Ok(result) => {
                    result.map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?
                }
                Err(_) => {
                    // Once retirement starts, SEND stays blocked until the
                    // replacement is proved. A preparation timeout leaves
                    // the original transport available for another SEND.
                    return Err(restart_deadline_error());
                }
            }
        }
        let command_id = params.command_id.clone();
        // A retained `configure` overlay rides the per-turn fields the
        // installed schema accepts; without one the frozen session values
        // apply unchanged.
        let model = params
            .model_override
            .clone()
            .unwrap_or_else(|| session.selected_model.clone());
        if let Some(program) = session.cyber_access_program
            && model != session.selected_model
        {
            let entries = discover_models(&session.native_client)
                .await
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
            require_cyber_access_program(&entries, Some(&model), program)
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        }
        let effort = params
            .effort_override
            .clone()
            .or_else(|| session.selected_effort.clone());
        // What the native turn request actually carries: the requested
        // override, or the native readback when the profile (and the
        // overlay) left effort absent. Reported through the turn association
        // only under a `configure` overlay; plain sends keep their exact
        // event shape.
        let sent_model = params.config_revision.is_some().then(|| model.clone());
        let sent_effort = params
            .config_revision
            .is_some()
            .then(|| effort.clone().or_else(|| session.native_effort.clone()))
            .flatten();
        let thread_id = session
            .thread_id
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "Codex thread identity is unresolved"))?;
        let turn_params = Self::turn_start_params(
            thread_id.clone(),
            vec![NativeUserInput::Text(NativeTextUserInput::text(combined))],
            model.clone(),
            effort.clone(),
            session.collaboration_mode,
            session.native_effort.clone(),
            session.cyber_access_program,
        );
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/start params could not be encoded",
            )
        })?;
        let request_started_at = Instant::now();
        let deadline = if restarted {
            request_received + AGENT_RESTART_SEND_BUDGET
        } else {
            request_started_at + RPC_TIMEOUT
        };
        if request_started_at >= deadline {
            return Err(restart_deadline_error());
        }
        if let Some(deadlines) = &session.deadlines {
            deadlines.begin_turn(&command_id)?;
        }
        let response = session
            .native_client
            .call("turn/start", encoded, deadline)
            .await;
        if let Err(error) = &response
            && (native_no_write(error.code.as_str())
                || matches!(
                    error.code,
                    ErrorCode::NativeRejected | ErrorCode::FrameTooLarge
                ))
            && let Some(deadlines) = &session.deadlines
        {
            deadlines.refuse_turn(&command_id);
        }
        let response = match response {
            Ok(value) => value,
            Err(error) if native_no_write(error.code.as_str()) => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Codex turn/start was not dispatched",
                }));
            }
            Err(error) if error.code == ErrorCode::NativeRejected => {
                if crate::native::types::history_missing_tool_output(&error.message) {
                    session.phase = SessionPhase::Unknown;
                    return Ok(json!({
                        "state": "rejected",
                        "reason": "Codex rejected turn/start because its native tool history is incomplete",
                        "native_session_failure": eliot_core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT,
                    }));
                }
                return Ok(json!({"state": "rejected", "reason": "Codex rejected turn/start"}));
            }
            Err(error) if error.code == ErrorCode::FrameTooLarge => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": "Codex turn/start frame exceeded the native transport bound before dispatch",
                }));
            }
            Err(_) => {
                return unknown_send_result(
                    session,
                    request_started_at,
                    "Codex turn/start may have applied; the input will not be repeated",
                );
            }
        };
        let started: NativeTurnStartResponse =
            match serde_json::from_value::<NativeTurnStartResponse>(response) {
                Ok(started) if !started.turn.id.trim().is_empty() => started,
                _ => {
                    return unknown_send_result(
                        session,
                        request_started_at,
                        "Codex turn/start returned no exact turn identity",
                    );
                }
            };
        let turn_id = started.turn.id;
        if let Some(deadlines) = &session.deadlines {
            deadlines.bind_turn(&command_id, &turn_id);
        }
        session.current_turn = Some((command_id.clone(), turn_id.clone()));
        if session
            .events
            .associate_turn(
                command_id.clone(),
                turn_id.clone(),
                params.context.clone(),
                sent_model.clone(),
                sent_effort.clone(),
            )
            .await
            .is_err()
        {
            session.phase = SessionPhase::Unknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex turn was accepted but turn.started was not acknowledged",
            ));
        }
        // Echo what the native request carried when a `configure` overlay
        // applied, so the settled outcome reads back the effective values
        // alongside the native turn association. Unchanged without one.
        let mut result = json!({"state": "applied", "turn_id": turn_id});
        if let Some(revision) = params.config_revision {
            result["config_revision"] = json!(revision);
            result["model"] = json!(model);
            result["effort"] = json!(sent_effort);
        }
        Ok(result)
    }

    async fn steer(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/steer does not accept request_id",
            ));
        }
        let turn_id = params
            .turn_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleTurn,
                    "turn/steer requires a captured turn id",
                )
            })?;
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Codex steer requires args.text"))?;
        if params.verb != AgentCommandVerb::Inject && text.len() > MAX_TEXT_BYTES {
            return Ok(rejected_control("Codex steer input exceeds 512 KiB"));
        }
        if session.secrets.iter().any(|secret| text.contains(secret)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Codex steer contains a known credential",
            ));
        }
        if session.phase != SessionPhase::Ready
            || session.events.status().active_turn_id.as_deref() != Some(turn_id)
        {
            let result = rejected_control("Codex steer does not match a healthy active turn");
            return Ok(result);
        }
        let Some(thread_id) = session.thread_id.clone() else {
            let result = unknown_control("Codex thread identity is unresolved");
            return Ok(result);
        };
        let turn_params = NativeTurnSteerParams {
            expected_turn_id: turn_id.to_owned(),
            input: vec![NativeUserInput::Text(NativeTextUserInput::text(
                text.to_owned(),
            ))],
            thread_id,
        };
        let encoded = serde_json::to_value(turn_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/steer params could not be encoded",
            )
        })?;
        match session
            .native_client
            .call("turn/steer", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                let result = rejected_control("Codex turn/steer was not applied");
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Codex turn/steer outcome is unknown");
                Ok(result)
            }
            Ok(response) => {
                let steer: NativeTurnSteerResponse =
                    match serde_json::from_value::<NativeTurnSteerResponse>(response) {
                        Ok(steer) if steer.turn_id == turn_id => steer,
                        _ => {
                            let result = unknown_control(
                                "Codex turn/steer did not confirm the captured turn id",
                            );
                            return Ok(result);
                        }
                    };
                let result = json!({
                    "state": "applied",
                    "command_id": params.command_id,
                    "turn_id": steer.turn_id,
                });
                Ok(result)
            }
        }
    }

    /// Direct `active_turn` inject: one command is one native turn/steer
    /// effect on the captured exact turn. The applied ack carries the typed
    /// context outcome; rejected/unknown results settle unchanged.
    async fn inject_active_turn(&mut self, params: AgentCommandParams) -> Result<Value> {
        let args: InjectArgs = serde_json::from_value(params.args.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "inject args are malformed"))?;
        if args.point != InjectPoint::ActiveTurn {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Codex inject point is not available on the active turn",
            ));
        }
        let consumer_id = params.command_id.clone();
        let mut result = self.steer(params).await?;
        if result.get("state").and_then(Value::as_str) == Some("applied") {
            result["context_outcome"] = serde_json::to_value(ContextOutcome {
                mechanism: "codex.turn/steer".to_owned(),
                application_point: InjectPoint::ActiveTurn,
                consumer_id,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "context outcome could not be encoded"))?;
        }
        Ok(result)
    }

    async fn interrupt(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if params.request_id.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "turn/interrupt does not accept request_id",
            ));
        }
        let event_status = session.events.status();
        let bound_turn = params.turn_id.as_deref().filter(|id| !id.is_empty());
        if session.phase == SessionPhase::Stopped
            || (!params.owner_control
                && (bound_turn.is_none() || event_status.active_turn_id.as_deref() != bound_turn))
        {
            return Ok(rejected_control(
                "turn/interrupt does not match the exact active native turn",
            ));
        }
        let Some(thread_id) = session.thread_id.clone() else {
            let result = unknown_control("Codex thread identity is unresolved");
            return Ok(result);
        };
        let Some(turn_id) = bound_turn else {
            return Self::interrupt_owned_native_turn(session, &thread_id, &params.command_id)
                .await;
        };
        let interrupt_params = NativeTurnInterruptParams {
            thread_id,
            turn_id: turn_id.to_owned(),
        };
        let encoded = serde_json::to_value(interrupt_params).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex turn/interrupt params could not be encoded",
            )
        })?;
        match session
            .native_client
            .call("turn/interrupt", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "native_not_dispatched" | "native_rejected" | "frame_too_large" | "busy"
                ) =>
            {
                let result = rejected_control(&format!(
                    "Codex turn/interrupt was not applied: {}",
                    error.message
                ));
                Ok(result)
            }
            Err(_) => {
                let result = unknown_control("Codex turn/interrupt outcome is unknown");
                Ok(result)
            }
            // The daemon owns settlement on the committed turn terminal.
            Ok(_) => Ok(json!({
                "state": "acknowledged",
                "command_id": params.command_id,
                "turn_id": params.turn_id,
            })),
        }
    }

    async fn interrupt_owned_native_turn(
        session: &AgentSession,
        thread_id: &str,
        command_id: &str,
    ) -> Result<Value> {
        // Leave time within the daemon's ten-second Owner interrupt budget
        // to deliver the reply. A timeout after the native call stays unknown.
        let until = Instant::now() + Duration::from_secs(8);
        let (thread, latest) = timeout_at(until, async {
            let thread = read_owned_thread(&session.native_client, thread_id).await?;
            let latest = if matches!(thread_state(&thread), "busy" | "waiting") {
                read_latest_native_turn_status(&session.native_client, thread_id).await?
            } else {
                None
            };
            Ok::<_, Error>((thread, latest))
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex active turn readback timed out",
            )
        })?
        .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        if thread_state(&thread) == "idle" {
            return eliot_plugin::session::idle_interrupt_result(command_id, true);
        }
        let Some((turn_id, _)) = latest.filter(|(_, status)| status == "inProgress") else {
            return Ok(rejected_control(
                "Codex could not verify an exact active turn. Use swarm stop to end the session.",
            ));
        };
        let params = serde_json::to_value(NativeTurnInterruptParams {
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.clone(),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex interrupt params could not be encoded",
            )
        })?;
        let result = session
            .native_client
            .call("turn/interrupt", params, until)
            .await;
        let terminal = find_owned_turn(&session.native_client, thread_id, &turn_id, until)
            .await
            .ok()
            .flatten()
            .is_some_and(|turn| {
                matches!(
                    turn["status"].as_str(),
                    Some("completed" | "interrupted" | "failed")
                )
            });
        if terminal {
            return Ok(json!({
                "state": "applied",
                "command_id": command_id,
                "turn_id": null,
                "native_turn_id": turn_id,
                "interrupt_confirmed": true,
            }));
        }
        if let Err(error) = result
            && native_no_write(error.code.as_str())
        {
            return Ok(rejected_control(
                "Codex refused the verified native interrupt",
            ));
        }
        Ok(unknown_control(
            "Codex could not confirm that the interrupted turn ended. Use swarm stop if it remains active.",
        ))
    }

    async fn reply_request(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::BadState, "Codex Agent session has not started")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        let (turn_id, request_id) = request_reply_ids(&params, "Codex")?;
        match session
            .events
            .reply_request(
                params.command_id.clone(),
                request_id.to_owned(),
                turn_id.to_owned(),
                params.verb.as_str().to_owned(),
                params.args.clone(),
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) if native_no_write(error.code.as_str()) => {
                let result = rejected_control("Codex request reply was not dispatched");
                Ok(result)
            }
            Err(error) if error.code == ErrorCode::Unknown => {
                Ok(unknown_control("Codex request reply outcome is unknown"))
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "invalid" | "unsupported" | "secret_in_payload" | "stale_turn" | "not_found"
                ) =>
            {
                let result = rejected_control(&error.message);
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }
}

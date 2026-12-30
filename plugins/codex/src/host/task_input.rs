use super::*;

impl CodexPlugin {
    pub(super) fn ready_task_session(&self) -> Result<&TaskSession> {
        self.task_session
            .as_ref()
            .filter(|s| s.event_actor.is_some())
            .ok_or_else(|| Error::new(ErrorCode::NativeNotDispatched, "No ready Codex Task"))
    }

    pub(super) async fn task_detector_readback(&self, raw: &Value) -> Result<Value> {
        let session = self.ready_task_session()?;
        let scope: CommandScope = decode(&raw["scope"], "Invalid Task detector scope")?;
        validate_task_owner_scope(&session.start_scope, &scope)?;
        let op: String = decode(&raw["op_id"], "Missing detector operation")?;
        let previous: String = decode(&raw["previous_turn_id"], "Missing previous turn")?;
        Ok(
            find_task_detector_turn(&session.client, &session.native_ref, &op, &previous)
                .await?
                .map_or(Value::Null, |id| json!({"turn_id":id})),
        )
    }

    pub(super) async fn task_turn_control(&self, raw: &Value) -> Result<Value> {
        use TaskTurnControlState::*;
        let command: TaskTurnCommand = decode(raw, "Invalid Task turn control")?;
        command.validate()?;
        let session = self.ready_task_session()?;
        validate_task_owner_scope(&session.start_scope, &command.scope)?;
        if command.runtime_id != session.start_scope.op_id
            || session.authorized_scope.rev != command.scope.rev
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task control targets another Codex turn",
            ));
        }
        let active = matches!(&*session.event_turn.borrow(),TaskEventTurn::Bound{turn_id,..} if *turn_id==command.turn_id)
            && session.completed_turn.borrow().as_ref() != Some(&command.turn_id);
        let state = if !active && matches!(command.action, TaskTurnAction::Steer { .. }) {
            Unsupported
        } else if !active || session.require_deadline_turn_authority().is_err() {
            Refused
        } else {
            let reply = match &command.action {
                TaskTurnAction::Steer { text } => {
                    if session.fact_sink.secrets.contains_native_secret(text) {
                        return Err(Error::new(
                            ErrorCode::SecretInPayload,
                            "Secret in Task steer",
                        ));
                    }
                    session
                        .client
                        .call(
                            &crate::settings::load_or_defaults()
                                .protocol
                                .turn_steer_method,
                            json!({"threadId":session.native_ref,"expectedTurnId":command.turn_id,
                    "input":super::agent_commands::input(text)}),
                            Instant::now() + rpc_timeout(),
                        )
                        .await
                }
                TaskTurnAction::Interrupt => {
                    let params = json!({"threadId":session.native_ref,"turnId":command.turn_id});
                    if session
                        .fact_sink
                        .begin_interrupt(&command.scope.op_id, command.scope.rev, &params)
                        .await?
                    {
                        session
                            .client
                            .call(
                                &crate::settings::load_or_defaults()
                                    .protocol
                                    .turn_interrupt_method,
                                params,
                                Instant::now() + rpc_timeout(),
                            )
                            .await
                    } else {
                        Err(Error::new(ErrorCode::Unknown, "Interrupt already sent"))
                    }
                }
            };
            match reply {
                Ok(_) => Applied,
                Err(e) if e.code == ErrorCode::Unsupported => Unsupported,
                Err(e)
                    if native_no_write(e.code.as_str()) || e.code == ErrorCode::NativeRejected =>
                {
                    Refused
                }
                Err(_) => Interrupted,
            }
        };
        eliot_plugin::peer::task_source::control_receipt(command, state, async |event| {
            session
                .fact_sink
                .retain(&session.authorized_scope, event)
                .await
        })
        .await
    }
    pub(super) async fn task_check_effort(&self, raw: &Value) -> Result<Value> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Check {
            scope: CommandScope,
            effort: String,
        }
        let request: Check = decode(raw, "Codex Task effort check binding is invalid")?;
        let session = self.ready_task_session()?;
        validate_task_owner_scope(&session.start_scope, &request.scope)?;
        if session.authorized_scope.rev != request.scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task revision has not reached its safe boundary",
            ));
        }
        let catalogue = discover_models(&session.client).await?;
        verify_catalogue_effort(
            catalogue
                .iter()
                .find(|entry| entry.id == session.selected_model),
            &request.effort,
        )?;
        Ok(json!({"scope": request.scope, "effort": request.effort}))
    }

    pub(super) async fn task_initial_send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams = decode(raw, "Invalid Codex Task input")?;
        params.validate()?;
        let session = self
            .task_session
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Codex Task not started"))?;
        session.require_deadline_turn_authority()?;
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        let detector = params.next_turn_op_id.is_some();
        let correction =
            params.scope.rev > session.authorized_scope.rev && params.corrections.is_some();
        if session.authorized_scope != params.scope && (!correction || detector) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task input targets another revision",
            ));
        }
        match &*session.event_turn.borrow() {
            TaskEventTurn::Idle => {}
            TaskEventTurn::Bound { turn_id, .. }
                if (detector || correction)
                    && params.previous_turn_id.as_ref() == Some(turn_id)
                    && session.completed_turn.borrow().as_ref() == Some(turn_id) => {}
            _ => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task input requires an idle turn boundary",
                ));
            }
        }
        let input = std::iter::once(params.text)
            .chain(params.correction_texts)
            .flat_map(|text| super::agent_commands::input(&text))
            .collect();
        let request = NativeTurnStartParams {
            thread_id: session.native_ref.clone(),
            input,
            model: Some(session.selected_model.clone()),
            cyber_access_program: session.cyber_access_program,
            effort: params
                .config
                .effort_override
                .or_else(|| session.selected_effort.clone()),
            collaboration_mode: None,
            client_user_message_id: params
                .next_turn_op_id
                .or_else(|| params.corrections.as_ref().map(|c| c.operation_id.clone())),
        };
        let started_at = events::task_clock_now()?;
        let previous = session.event_turn.send_replace(TaskEventTurn::Pending);
        let reply = match session
            .client
            .call(
                &crate::settings::load_or_defaults()
                    .protocol
                    .turn_start_method,
                json!(request),
                Instant::now() + rpc_timeout(),
            )
            .await
        {
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected =>
            {
                session.event_turn.send_replace(previous);
                return Err(error);
            }
            result => result?,
        };
        let turn_id: String = decode(&reply["turn"]["id"], "Codex did not return a turn ID")?;
        session.authorized_scope = params.scope.clone();
        session
            .event_turn
            .send(TaskEventTurn::Bound {
                scope: params.scope.clone(),
                turn_id: turn_id.clone(),
                started_at,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task event stream closed during turn/start",
                )
            })?;
        session
            .fact_sink
            .retain_correction_receipt(&params.scope, params.corrections.as_ref(), &turn_id)
            .await?;
        Ok(json!({"turn_id":turn_id}))
    }
}

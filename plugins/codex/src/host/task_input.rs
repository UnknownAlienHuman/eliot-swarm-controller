use super::*;

pub(super) struct TaskInitialTurn {
    scope: CommandScope,
    input_digest: String,
    /// None means the native effect was dispatched or is otherwise
    /// unresolved. It must never be sent again for this scope.
    turn_id: Option<String>,
}

fn task_native_input(text: String, corrections: Vec<String>) -> Vec<NativeUserInput> {
    std::iter::once(text)
        .chain(corrections)
        .map(|text| NativeUserInput::Text(NativeTextUserInput::text(text)))
        .collect()
}

pub(super) struct TaskDetectorSteer {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
    input_digest: String,
    corrections: Option<eliot_core::TaskInputCorrections>,
    started_at: events::TaskClock,
    turn_id: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskDetectorReadbackParams {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
}

impl CodexPlugin {
    async fn task_correction_boundary(
        session: &TaskSession,
        previous: Option<&str>,
    ) -> Result<bool> {
        let current = session.event_turn.borrow().clone();
        if matches!(current, TaskEventTurn::Pending) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex Task turn outcome is unresolved",
            ));
        }
        let status = if let TaskEventTurn::Bound { turn_id, .. } = &current {
            if previous != Some(turn_id) {
                return Ok(false);
            }
            let thread_id = session.native_ref.clone();
            let Some(turn) = find_owned_turn(
                &session.client,
                &thread_id,
                turn_id,
                Instant::now() + RPC_TIMEOUT,
            )
            .await?
            else {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex Task prior turn was not found in native readback",
                ));
            };
            turn.get("status")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex Task prior turn omitted native status",
                    )
                })?
                .to_owned()
        } else if session.resumed {
            let Some((turn_id, status)) =
                read_latest_turn_status(&session.client, &session.native_ref, previous, true)
                    .await?
            else {
                return Ok(previous.is_none());
            };
            if previous.is_some_and(|id| id != turn_id) {
                return Ok(false);
            }
            status
        } else {
            return Ok(previous.is_none());
        };
        match status.as_str() {
            "completed" | "interrupted" | "failed" => Ok(match current {
                TaskEventTurn::Bound { turn_id, .. } => {
                    session.completed_turn.borrow().as_ref() == Some(&turn_id)
                }
                _ => true,
            }),
            "inProgress" => Ok(false),
            _ => Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex Task prior turn has an unrecognized native status",
            )),
        }
    }

    pub(super) async fn task_detector_readback(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskDetectorReadbackParams =
            decode(raw, "Codex Task detector readback params are invalid")?;
        params.scope.validate()?;
        if params.op_id.trim().is_empty() || params.previous_turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task detector readback key is invalid",
            ));
        };
        let Some(session) = self.task_session.as_mut() else {
            return Ok(Value::Null);
        };
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        let Some(receipt) = session.last_detector_steer.as_mut() else {
            return Ok(Value::Null);
        };
        if receipt.scope != params.scope
            || receipt.op_id != params.op_id
            || receipt.previous_turn_id != params.previous_turn_id
        {
            return Ok(Value::Null);
        }
        if let Some(turn_id) = &receipt.turn_id {
            return Ok(json!({"turn_id": turn_id}));
        }
        let unknown = || {
            Error::new(
                ErrorCode::Unknown,
                "Task detector steer was dispatched without a native turn receipt",
            )
        };
        let turn_id = find_task_detector_turn(
            &session.client,
            &session.native_ref,
            &receipt.op_id,
            &receipt.previous_turn_id,
        )
        .await?
        .ok_or_else(unknown)?;
        if session.authorized_scope == receipt.scope
            && matches!(&*session.event_turn.borrow(), TaskEventTurn::Pending)
        {
            session
                .event_turn
                .send(TaskEventTurn::Bound {
                    scope: receipt.scope.clone(),
                    turn_id: turn_id.clone(),
                    started_at: receipt.started_at,
                })
                .map_err(|_| unknown())?;
        }
        session
            .fact_sink
            .retain_correction_receipt(&receipt.scope, receipt.corrections.as_ref(), &turn_id)
            .await?;
        receipt.turn_id = Some(turn_id.clone());
        Ok(json!({"turn_id": turn_id}))
    }

    pub(super) fn ready_task_session(&self) -> Result<&TaskSession> {
        let session = self.task_session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        if session.event_actor.is_none() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Task session is retained for readback and shutdown only",
            ));
        }
        Ok(session)
    }

    pub(super) async fn task_turn_control(&self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = decode(raw, "Codex Task turn control params are invalid")?;
        command.validate()?;
        let session = self.ready_task_session()?;
        validate_task_owner_scope(&session.start_scope, &command.scope)?;
        if command.runtime_id != session.start_scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Codex Task turn control names a different Runtime",
            ));
        }
        if session.authorized_scope.rev != command.scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Codex Task turn control scope is not the authorized revision",
            ));
        }

        let active = matches!(
            &*session.event_turn.borrow(),
            TaskEventTurn::Bound { scope, turn_id, .. }
                if scope.rev == command.scope.rev && turn_id == &command.turn_id
        ) && session.completed_turn.borrow().as_ref() != Some(&command.turn_id);
        let contains_secret = matches!(&command.action, TaskTurnAction::Steer { text }
            if session.fact_sink.runtime.secrets.contains_native_secret(text));
        let can_send = !contains_secret && session.require_deadline_turn_authority().is_ok();
        let state = if active && can_send {
            let (method, params) = match &command.action {
                TaskTurnAction::Steer { text } => (
                    "turn/steer",
                    serde_json::to_value(NativeTurnSteerParams {
                        expected_turn_id: command.turn_id.clone(),
                        input: vec![NativeUserInput::Text(NativeTextUserInput::text(
                            text.clone(),
                        ))],
                        thread_id: session.native_ref.clone(),
                    })
                    .map_err(|_| {
                        Error::new(ErrorCode::Internal, "Codex Task steer could not be encoded")
                    })?,
                ),
                TaskTurnAction::Interrupt => (
                    "turn/interrupt",
                    task_interrupt_params(&session.native_ref, &command.turn_id)?,
                ),
            };
            let reply = if command.action == TaskTurnAction::Interrupt
                && !session
                    .fact_sink
                    .begin_interrupt(&command.scope.op_id, command.scope.rev, &params)
                    .await?
            {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Task turn already has a journaled interrupt",
                ))
            } else {
                session
                    .client
                    .call(method, params, Instant::now() + RPC_TIMEOUT)
                    .await
            };
            match reply {
                Ok(value) => {
                    let confirmed = match command.action {
                        TaskTurnAction::Steer { .. } => {
                            serde_json::from_value::<NativeTurnSteerResponse>(value)
                                .is_ok_and(|reply| reply.turn_id == command.turn_id)
                        }
                        TaskTurnAction::Interrupt => value == json!({}),
                    };
                    if confirmed {
                        TaskTurnControlState::Applied
                    } else {
                        TaskTurnControlState::Unknown
                    }
                }
                Err(error)
                    if error.code == ErrorCode::Unsupported
                        || (error.code == ErrorCode::NativeNotDispatched
                            && matches!(command.action, TaskTurnAction::Steer { .. }))
                        || error.failure_where.as_deref()
                            == Some("plugin.codex.native.response.method_not_found") =>
                {
                    TaskTurnControlState::Unsupported
                }
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::NativeNotDispatched
                            | ErrorCode::NativeRejected
                            | ErrorCode::FrameTooLarge
                            | ErrorCode::Busy
                    ) =>
                {
                    TaskTurnControlState::Refused
                }
                Err(_) => TaskTurnControlState::Unknown,
            }
        } else if !active && can_send && matches!(command.action, TaskTurnAction::Steer { .. }) {
            TaskTurnControlState::Unsupported
        } else {
            TaskTurnControlState::Refused
        };
        let receipt = TaskTurnControlReceipt {
            scope: command.scope,
            turn_id: command.turn_id,
            state,
            terminal_outcome: None,
        };
        if state != TaskTurnControlState::Unknown {
            session
                .fact_sink
                .retain(
                    &session.authorized_scope,
                    eliot_core::NativeEvent {
                        kind: "turn.notice".to_owned(),
                        native_id: receipt.native_id(),
                        data: receipt.source_data()?,
                        ts: None,
                    },
                )
                .await?;
        }
        serde_json::to_value(receipt).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex Task turn receipt could not be encoded",
            )
        })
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
            false,
        )?;
        Ok(json!({"scope": request.scope, "effort": request.effort}))
    }

    pub(super) async fn task_initial_send(
        &mut self,
        raw: &Value,
        peer: &PeerClient,
    ) -> Result<Value> {
        let restart_by = Instant::now() + TASK_RESTART_BUDGET;
        let params: TaskAttemptInitialSendParams =
            decode(raw, "Codex TaskAttempt initial-send params are invalid")?;
        params.validate()?;
        let session = self.ready_task_session()?;
        if params.next_turn_op_id.is_some() {
            return self.task_detector_steer(params, peer, restart_by).await;
        }
        let input_digest = eliot_core::api::inference::sha256_hex(
            json!([
                params.text,
                params.config,
                params.previous_turn_id,
                params.corrections,
                params.correction_texts
            ])
            .to_string()
            .as_bytes(),
        );
        if let Some(existing) = session
            .last_turn
            .as_ref()
            .filter(|receipt| receipt.scope == params.scope)
        {
            if existing.input_digest != input_digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Codex TaskAttempt initial turn replay has different input",
                ));
            }
            if let Some(turn_id) = &existing.turn_id {
                // A prior attempt may have dispatched the native turn before
                // its correction receipt was retained: re-retain before
                // reporting success so a transient journal failure cannot
                // silently drop the correction handshake. Store double-settle
                // of the same receipt is idempotent.
                session
                    .fact_sink
                    .retain_correction_receipt(&params.scope, params.corrections.as_ref(), turn_id)
                    .await?;
                return Ok(json!({"turn_id": turn_id}));
            }
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex TaskAttempt initial turn was already dispatched or is unresolved",
            ));
        }
        if session.authorized_scope != params.scope {
            validate_task_owner_scope(&session.start_scope, &params.scope)?;
            if params.scope.rev <= session.authorized_scope.rev || params.corrections.is_none() {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Codex Task input does not name the authorized scope or a newer correction",
                ));
            }
            if !matches!(
                Self::task_correction_boundary(session, params.previous_turn_id.as_deref()).await,
                Ok(true)
            ) {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Codex Task correction is waiting for the prior native turn to settle",
                ));
            }
        }
        session.require_deadline_turn_authority()?;
        let session = if session.restart_required() {
            self.restart_task_for_input(peer, restart_by).await?
        } else {
            self.task_session
                .as_mut()
                .expect("Task session was checked")
        };
        let encoded = serde_json::to_value(NativeTurnStartParams {
            thread_id: session.native_ref.clone(),
            input: task_native_input(params.text, params.correction_texts),
            cwd: None,
            model: Some(session.selected_model.clone()),
            cyber_access_program: session.cyber_access_program,
            effort: params
                .config
                .effort_override
                .or_else(|| session.selected_effort.clone()),
            collaboration_mode: None,
            sandbox_policy: None,
            client_user_message_id: params
                .corrections
                .as_ref()
                .map(|input| input.operation_id.clone()),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Codex TaskAttempt initial-turn params could not be encoded",
            )
        })?;
        let started_at = events::task_clock_now()?;
        let previous_turn = session.event_turn.borrow().clone();
        session
            .event_turn
            .send(TaskEventTurn::Pending)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task fact source closed before the turn clock was bound",
                )
            })?;
        let previous_receipt = session.last_turn.replace(TaskInitialTurn {
            scope: params.scope.clone(),
            input_digest,
            turn_id: None,
        });
        let turn = match session
            .client
            .call("turn/start", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                // Nothing reached Codex: a retry or the next revision starts clean.
                session.last_turn = previous_receipt;
                session.event_turn.send_replace(previous_turn);
                return Err(error);
            }
            result => result?,
        };
        let turn: NativeTurnStartResponse = serde_json::from_value(turn).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt initial turn omitted its exact turn identity",
            )
        })?;
        if turn.turn.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex TaskAttempt initial turn returned an empty identity",
            ));
        }
        let turn_id = turn.turn.id;
        session.authorized_scope = params.scope.clone();
        session
            .last_turn
            .as_mut()
            .expect("initial receipt inserted above")
            .turn_id = Some(turn_id.clone());
        let bound = session
            .event_turn
            .send(TaskEventTurn::Bound {
                scope: params.scope.clone(),
                turn_id: turn_id.clone(),
                started_at,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task fact source closed after turn dispatch",
                )
            });
        session
            .fact_sink
            .retain_correction_receipt(&params.scope, params.corrections.as_ref(), &turn_id)
            .await?;
        bound?;
        Ok(json!({"turn_id": turn_id}))
    }

    async fn task_detector_steer(
        &mut self,
        params: TaskAttemptInitialSendParams,
        peer: &PeerClient,
        restart_by: Instant,
    ) -> Result<Value> {
        let session = self.task_session.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex TaskAttempt session has not started",
            )
        })?;
        let op_id = params.next_turn_op_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Task detector steer omitted operation ID",
            )
        })?;
        let previous_turn_id = params.previous_turn_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Task detector steer omitted prior turn ID",
            )
        })?;
        validate_task_owner_scope(&session.start_scope, &params.scope)?;
        if session.authorized_scope != params.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task detector steer scope does not match its authorized revision",
            ));
        }
        let input_digest = eliot_core::api::inference::sha256_hex(
            json!([
                params.text,
                params.config,
                params.corrections,
                params.correction_texts
            ])
            .to_string()
            .as_bytes(),
        );
        if let Some(existing) = session
            .last_detector_steer
            .as_ref()
            .filter(|receipt| receipt.op_id == op_id)
        {
            if existing.scope != params.scope
                || existing.op_id != op_id
                || existing.previous_turn_id != previous_turn_id
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "another Task detector steer already owns the native receipt",
                ));
            }
            if existing.input_digest != input_digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task detector steer replay has different input",
                ));
            }
            return existing
                .turn_id
                .as_ref()
                .map(|turn_id| json!({"turn_id": turn_id}))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Task detector steer was already dispatched or is unresolved",
                    )
                });
        }
        let prior = find_owned_turn(
            &session.client,
            &session.native_ref,
            &previous_turn_id,
            Instant::now() + RPC_TIMEOUT,
        )
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector prior turn was not found in native readback",
            )
        })?;
        let status = prior.get("status").and_then(Value::as_str).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector prior turn omitted native status",
            )
        })?;
        if !matches!(status, "completed" | "interrupted" | "failed") {
            return Err(Error::new(
                ErrorCode::BadState,
                "Task detector prior turn is not terminal",
            ));
        }
        let prior_is_current = match &*session.event_turn.borrow() {
            TaskEventTurn::Bound { turn_id, .. } => turn_id == &previous_turn_id,
            TaskEventTurn::Idle => {
                session.completed_turn.borrow().as_ref() == Some(&previous_turn_id)
            }
            TaskEventTurn::Pending => false,
        };
        if !prior_is_current {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task detector steer no longer names the current turn",
            ));
        }
        tokio::time::timeout_at(
            Instant::now() + RPC_TIMEOUT,
            session
                .completed_turn
                .wait_for(|finished| finished.as_ref() == Some(&previous_turn_id)),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Task prior completion was not acknowledged",
            )
        })?
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Task source closed before acknowledging completion",
            )
        })?;
        session.require_deadline_turn_authority()?;
        let session = if session.restart_required() {
            self.restart_task_for_input(peer, restart_by).await?
        } else {
            session
        };
        let encoded = serde_json::to_value(NativeTurnStartParams {
            thread_id: session.native_ref.clone(),
            input: task_native_input(params.text, params.correction_texts),
            cwd: None,
            model: Some(session.selected_model.clone()),
            cyber_access_program: session.cyber_access_program,
            effort: params
                .config
                .effort_override
                .or_else(|| session.selected_effort.clone()),
            collaboration_mode: None,
            sandbox_policy: None,
            client_user_message_id: Some(op_id.clone()),
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task detector steer params could not be encoded",
            )
        })?;
        let started_at = events::task_clock_now()?;
        let previous = session.event_turn.borrow().clone();
        session
            .event_turn
            .send(TaskEventTurn::Pending)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    "Task fact source closed before detector steer",
                )
            })?;
        let previous_steer = session.last_detector_steer.replace(TaskDetectorSteer {
            scope: params.scope.clone(),
            op_id,
            previous_turn_id,
            input_digest,
            corrections: params.corrections.clone(),
            started_at,
            turn_id: None,
        });
        let turn = match session
            .client
            .call("turn/start", encoded, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                session.last_detector_steer = previous_steer;
                session.event_turn.send_replace(previous);
                return Err(error);
            }
            result => result?,
        };
        let turn: NativeTurnStartResponse = serde_json::from_value(turn).map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Task detector steer omitted its exact turn identity",
            )
        })?;
        if turn.turn.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Task detector steer returned an empty identity",
            ));
        }
        let turn_id = turn.turn.id;
        let bound = session
            .event_turn
            .send(TaskEventTurn::Bound {
                scope: params.scope.clone(),
                turn_id: turn_id.clone(),
                started_at,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task fact source closed after detector dispatch",
                )
            });
        session
            .fact_sink
            .retain_correction_receipt(&params.scope, params.corrections.as_ref(), &turn_id)
            .await?;
        session
            .last_detector_steer
            .as_mut()
            .expect("detector receipt inserted above")
            .turn_id = Some(turn_id.clone());
        bound?;
        Ok(json!({"turn_id": turn_id}))
    }
}

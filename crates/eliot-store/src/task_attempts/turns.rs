use super::*;

impl Store {
    pub fn record_task_turn(
        &mut self,
        scope: &CommandScope,
        turn_op_id: &str,
        turn_id: &str,
        stop_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        scope.validate()?;
        require_nonempty(turn_op_id, "Task turn operation ID")?;
        require_nonempty(stop_op_id, "Task stop operation ID")?;
        require_native_key(turn_id, "turn_id")?;
        self.task_write(|tx| {
            Self::record_task_turn_tx(tx, scope, turn_op_id, turn_id, stop_op_id, now)
        })
    }

    pub(crate) fn record_task_turn_tx(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        turn_op_id: &str,
        turn_id: &str,
        stop_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        let state = load_task_execution_state_on(tx, &scope.task)?;
        let superseded = state.rev != scope.rev
            || state.r#gen != scope.r#gen
            || state
                .current_attempt
                .as_ref()
                .is_none_or(|attempt| attempt.id != scope.attempt_id);
        let intent = load_task_runtime_intent_on(tx, scope)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task turn scope was not found"))?;
        let revision_turn = intent.intent_kind == TaskIntentKind::RevisionChanged;
        let revision_input = intent.revision_input_operation.as_deref() == Some(turn_op_id);
        let superseded = if revision_input && !superseded {
            match require_current_task_scope_on(tx, scope) {
                Ok(()) => false,
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::StaleRevision | ErrorCode::StaleGeneration
                    ) =>
                {
                    true
                }
                Err(error) => return Err(error),
            }
        } else {
            superseded
        };
        let logical_id = if revision_turn {
            format!("task-turn-{}", scope.op_id)
        } else {
            turn_op_id.to_owned()
        };
        let turn_authorized = if revision_turn {
            (intent.dispatch_state == TaskDispatchState::Applied
                || (revision_input
                    && matches!(
                        intent.dispatch_state,
                        TaskDispatchState::Sending | TaskDispatchState::Unknown
                    )))
                && intents::matches_revision_turn_dispatch(tx, scope, &logical_id, turn_op_id)?
        } else {
            intent.intent_kind == TaskIntentKind::Start
                && matches!(
                    intent.dispatch_state,
                    TaskDispatchState::Sending
                        | TaskDispatchState::Unknown
                        | TaskDispatchState::Applied
                )
        };
        if !turn_authorized {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task turn scope has no sent start or acknowledged revision",
            ));
        }
        let send = NativeOperation::TaskInput(&intent, &logical_id);
        if intent.initial_turn_op_id.as_deref() != Some(&logical_id) {
            if superseded {
                return Ok(Change::without_events(false));
            }
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task turn operation does not match its committed intent",
            ));
        }
        if let (Some(CommandState::Applied), Some(prior)) = send.receipt() {
            if prior != turn_id {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task Attempt already has another native turn id",
                ));
            }
            return Ok(Change::without_events(!superseded));
        }
        if !send.advance(tx, CommandState::Applied, Some(turn_id), None, now)? {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task initial turn is not awaiting a receipt",
            ));
        }
        coordination::settle_task_mail_tx(tx, scope, turn_op_id, Some(now))?;
        let (accepted, mut events) = if superseded {
            transitions::observe_superseded_turn_tx(tx, scope, now)?;

            let mut events = vec![insert_task_event(
                tx,
                now,
                "task.turn_superseded",
                &scope.task,
                json!({"scope":scope,"turn_id":turn_id,"turn_op_id":turn_op_id}),
            )?];
            if !revision_turn
                && let Some(attempt) = state.current_attempt.as_ref()
                && scope_matches_attempt(scope, attempt)
            {
                reconcile_edited_start_on(tx, &state, attempt, scope, now, &mut events)?;
            }
            (false, events)
        } else if state.status == TaskStatus::Running
            && matches!(
                intent.attempt.status,
                AttemptStatus::Starting | AttemptStatus::Running
            )
        {
            if revision_turn && intent.attempt.status == AttemptStatus::Running {
                (true, Vec::new())
            } else {
                let transition = reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::ResumeApplied {
                        scope: scope.clone(),
                    },
                )?;
                (
                    true,
                    persist_task_execution_transition_tx(tx, &transition, None, now)?,
                )
            }
        } else {
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::LaunchApplied {
                    scope: scope.clone(),
                    native_work: NativeWorkEvidence::Observed,
                    now_ms: now,
                    stop_op_id: stop_op_id.to_owned(),
                },
            )?;
            let accepted = transition
                .facts
                .iter()
                .any(|fact| matches!(fact, TaskExecutionFact::LaunchApplied { .. }));
            (
                accepted,
                persist_task_execution_transition_tx(tx, &transition, None, now)?,
            )
        };
        if revision_turn && turn_op_id != logical_id {
            let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
            if let Some(retry) = reason.retry_turn.as_mut() {
                retry.applied = true;
                write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
            }
        }
        // Legacy starts could remain unresolved through the first SEND.
        if !revision_turn && intent.dispatch_state != TaskDispatchState::Applied {
            NativeOperation::task(tx, scope, TaskIntentKind::Start)?.transition(
                tx,
                CommandState::Applied,
                now,
            )?;
        }
        if revision_input {
            intents::apply_revision_input_tx(tx, scope, now)?;

            events.push(insert_task_event(
                tx,
                now,
                "task.revision_acknowledged",
                &scope.task,
                json!({"scope":scope,"turn_id":turn_id,"turn_op_id":turn_op_id}),
            )?);
        }
        if accepted && revision_turn && state.status == TaskStatus::Running {
            events.push(insert_task_event(
                tx,
                now,
                "task.turn_started",
                &scope.task,
                json!({"scope":scope,"turn_id":turn_id}),
            )?);
        }
        if accepted {
            events.extend(detector::settle_observed_report_tx(
                tx, scope, turn_id, now,
            )?);
        }
        Ok(Change {
            value: accepted,
            events,
        })
    }
}

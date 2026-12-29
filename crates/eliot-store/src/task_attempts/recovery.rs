use super::*;

impl Store {
    /// Persist a distinct readback command before invoking exact-process
    /// reconciliation. A retained readback is returned idempotently.
    pub fn plan_task_start_readback(
        &mut self,
        start: &CommandScope,
        readback_op_id: &str,
        now: i64,
    ) -> Result<TaskRuntimeIntent> {
        start.validate()?;
        require_nonempty(readback_op_id, "Task readback operation ID")?;
        self.task_write(|tx| {
            NativeOperation::task(tx, start, TaskIntentKind::Start)?.require(&[
                CommandState::Dispatched,
                CommandState::Unknown,
                CommandState::Applied,
            ])?;
            let process: Option<String> = tx
                .query_row(
                    "SELECT process_identity_json FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![start.task, start.r#gen, start.attempt_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?
                .flatten();
            if process.is_none() {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task has no recorded process to read back",
                ));
            }
            let retained: Option<String> = tx
                .query_row(
                    "SELECT scope_json FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND rev=?4 AND kind='readback'
                   AND state IN ('planned','sending','unknown')
                 ORDER BY created_at DESC,op_id DESC LIMIT 1",
                    params![start.task, start.r#gen, start.attempt_id, start.rev],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if let Some(retained) = retained {
                let retained_scope: CommandScope = decode_runtime_json(&retained)?;
                return load_task_runtime_intent_on(tx, &retained_scope)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Retained Task readback disappeared",
                    )
                });
            }
            let scope = CommandScope {
                op_id: readback_op_id.to_owned(),
                ..start.clone()
            };
            insert_task_intent_tx(
                tx,
                &scope,
                TaskIntentKind::Readback,
                Some("custody_recovery"),
                now,
            )?;
            NativeOperation::task(tx, &scope, TaskIntentKind::Readback)?.transition(
                tx,
                CommandState::Dispatched,
                now,
            )?;
            load_task_runtime_intent_on(tx, &scope)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task readback was not persisted",
                )
            })
        })
    }

    /// Retain the process and source readback before capturing Workspace WIP.
    /// The readback stays open until the normal stop transaction settles it.
    pub fn record_task_start_recovery_exit(
        &mut self,
        start: &CommandScope,
        readback: &CommandScope,
        proof: &TaskStopProof,
    ) -> Result<()> {
        let TaskStopProof::ProcessExited { identity, .. } = proof else {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task recovery requires a recorded process exit",
            ));
        };
        validate_process_identity(identity)?;
        self.task_write(|tx| {
            NativeOperation::task(tx, start, TaskIntentKind::Start)?.require(&[
                CommandState::Dispatched,
                CommandState::Unknown,
                CommandState::Applied,
            ])?;
            let probe = load_task_runtime_intent_on(tx, readback)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "Task recovery readback was not found")
            })?;
            if readback.execution_scope() != start.execution_scope()
                || readback.rev != start.rev
                || probe.intent_kind != TaskIntentKind::Readback
                || !matches!(
                    probe.dispatch_state,
                    TaskDispatchState::Sending | TaskDispatchState::Unknown
                )
                || probe.process_identity.as_ref() != Some(identity)
                || wip_start_on(tx, start)?.0 != *start
            {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Task exit evidence does not match its retained Runtime readback",
                ));
            }
            require_task_terminal_turn(tx, start)?;
            let mut reason = TaskIntentReason::read(db!(tx.query_row(
                "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
                [&readback.op_id],
                |row| row.get(0),
            )))?;
            if reason.recovery_exit.is_none() {
                reason.recovery_exit = Some(proof.clone());
                write_task_intent_reason_tx(tx, &readback.op_id, &reason)?;
            }
            Ok(())
        })
    }

    /// Retain an exact Stop exit proof before WIP capture can fail.
    /// This leaves custody open so the original Stop can finish normally.
    pub fn retain_task_stop_exit(
        &mut self,
        scope: &CommandScope,
        proof: &TaskStopProof,
    ) -> Result<()> {
        let TaskStopProof::ProcessExited { identity, .. } = proof else {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task stop recovery requires a recorded process exit",
            ));
        };
        scope.validate()?;
        validate_process_identity(identity)?;
        self.task_write(|tx| {
            NativeOperation::task(tx, scope, TaskIntentKind::Stop)?
                .require(&[CommandState::Dispatched, CommandState::Unknown])?;
            let stored: Option<ProcessIdentity> = tx
                .query_row(
                    "SELECT process_identity_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .map_err(sql_error!())?
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?;
            if stored.as_ref() != Some(identity) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task stop exit does not match the recorded process",
                ));
            }
            require_task_terminal_turn(tx, scope)?;
            let mut reason = TaskIntentReason::read(
                tx.query_row(
                    "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
                    [&scope.op_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?,
            )?;
            match reason.recovery_exit.as_ref() {
                Some(retained) if retained == proof => Ok(()),
                Some(_) => Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task stop already has different retained exit evidence",
                )),
                None => {
                    reason.recovery_exit = Some(proof.clone());
                    write_task_intent_reason_tx(tx, &scope.op_id, &reason)
                }
            }
        })
    }

    /// Settle the existing readback intent against the live Runtime.
    /// The host verifies the attachment before passing its original
    /// start, exact process birth and retained native session.
    pub fn settle_task_start_adoption(
        &mut self,
        start: &CommandScope,
        readback: &CommandScope,
        identity: &ProcessIdentity,
        session: &eliot_core::TaskNativeSession,
        now: i64,
    ) -> Result<Change<bool>> {
        start.validate()?;
        readback.validate()?;
        validate_process_identity(identity)?;
        self.task_write(|tx| {
            let refused = || Change::without_events(false);
            let Some(intent) = load_task_runtime_intent_on(tx, start)? else {
                return Ok(refused());
            };
            let Some(probe) = load_task_runtime_intent_on(tx, readback)? else {
                return Ok(refused());
            };
            if probe.intent_kind != TaskIntentKind::Readback
                || !matches!(
                    probe.dispatch_state,
                    TaskDispatchState::Sending | TaskDispatchState::Unknown
                )
                || readback.execution_scope() != start.execution_scope()
                || readback.rev != start.rev
                || intent.intent_kind != TaskIntentKind::Start
                || !matches!(
                    intent.dispatch_state,
                    TaskDispatchState::Applied
                        | TaskDispatchState::Sending
                        | TaskDispatchState::Unknown
                )
                || intent.process_identity.as_ref() != Some(identity)
                || intent
                    .external_adoption
                    .as_ref()
                    .is_some_and(|expected| expected != session)
                || intent
                    .native_scope
                    .as_deref()
                    .is_some_and(|retained| retained != session.native_scope)
                || intent
                    .native_ref
                    .as_deref()
                    .is_some_and(|retained| retained != session.native_ref)
            {
                return Ok(refused());
            }
            let state = load_task_execution_state_on(tx, &start.task)?;
            if !state.current_attempt.as_ref().is_some_and(|attempt| {
                scope_matches_attempt(start, attempt)
                    && (attempt.status == AttemptStatus::Stopping
                        || (attempt.status == AttemptStatus::Running
                            && intent.dispatch_state == TaskDispatchState::Applied
                            && intent.native_ref.is_some()
                            && intent.native_scope.is_some())
                        || (attempt.status == AttemptStatus::Starting
                            && intent.native_ref.is_some()
                            && intent.native_scope.is_some()
                            && intent.initial_turn_op_id.is_some()
                            && matches!(
                                intent.initial_turn_state,
                                Some(TaskDispatchState::Sending | TaskDispatchState::Unknown)
                            )))
            }) {
                return Ok(refused());
            }
            if !NativeOperation::task(tx, readback, TaskIntentKind::Readback)?.transition(
                tx,
                CommandState::Applied,
                now,
            )? {
                return Ok(refused());
            }
            retain_task_session(tx, start, &session.native_scope, &session.native_ref, now)?;
            NativeOperation::task(tx, start, TaskIntentKind::Start)?.transition(
                tx,
                CommandState::Applied,
                now,
            )?;
            let mut events = vec![insert_task_event(
                tx,
                now,
                "task.runtime_adopted",
                &start.task,
                json!({"start":start,"readback_op_id":readback.op_id,"process":identity}),
            )?];
            // An older daemon may have committed the terminal without
            // requesting a report. Reconcile it when adopting its session.
            events.extend(detector::recover_report_tx(
                tx,
                start,
                intent.turn_id.as_deref(),
                now,
            )?);
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    pub fn settle_task_start_recovery(
        &mut self,
        observed: &TaskRuntimeIntent,
        evidence: TaskStartRecovery<'_>,
        stop_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        let start = &observed.scope;
        start.validate()?;
        require_nonempty(stop_op_id, "Task stop operation ID")?;
        self.task_write(|tx| {
            let intent = load_task_runtime_intent_on(tx, start)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task start intent was not found"))?;
            let (mut proof, retained_wip) = match &evidence {
                TaskStartRecovery::Unproven => return Self::mark_task_start_unknown_on(tx, start, NativeWorkEvidence::Unknown, now),
                TaskStartRecovery::Reconciled(stop, resume) => {
                    require_nonempty(resume, "Task resume operation ID")?;
                    if stop.scope != *start {
                        return Err(Error::new(ErrorCode::ScopeMismatch, "Task recovery proof belongs to another start"));
                    }
                    stop.verify(tx)?;
                    let TaskStopProof::ProcessExited { identity, .. } = &stop.proof else {
                        return Err(Error::new(ErrorCode::ProcessCustodyUnproven, "Task recovery needs recorded process exit proof"));
                    };
                    validate_process_identity(identity)?;
                    if intent.intent_kind != TaskIntentKind::Start || intent.process_identity.as_ref() != Some(identity) {
                        return Err(Error::new(ErrorCode::Conflict, "Task recovery proof does not match recorded process"));
                    }
                    (stop.proof.clone(), stop.wip.clone())
                }
                TaskStartRecovery::HostRebooted { .. } | TaskStartRecovery::DamagedJournal { .. } => {
                    // A different Start may have reused the Attempt since the exit observation.
                    let (latest, wip) = wip_start_on(tx, start)?;
                    if &intent != observed || latest != *start || intent.is_unbound_restored_adoption_start()
                        || !db!(tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM task_attempt_custody c JOIN custody_binding b
                               ON b.singleton=1 AND b.namespace=c.custody_namespace
                             WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3 AND c.stop_proof_json IS NULL
                               AND NOT EXISTS(SELECT 1 FROM task_remote_runtimes r
                                 WHERE r.swarm_task_id=c.task_id AND r.gen=c.gen AND r.attempt_id=c.attempt_id))",
                            params![start.task,start.r#gen,start.attempt_id], |r| r.get::<_,bool>(0)))
                    {
                        return Ok(Change::without_events(false));
                    }
                    NativeOperation::task(tx,start,TaskIntentKind::Start)?
                        .require(&[CommandState::Dispatched,CommandState::Unknown,CommandState::Applied])?;
                    let mut exit_code = None;
                    if let TaskStartRecovery::DamagedJournal { identity, exit_code: code, .. } = &evidence {
                        if intent.process_identity.as_ref() != Some(*identity)
                            || task_source_runtime_on(tx, start)?.as_ref() != Some(start) {
                            return Err(Error::new(ErrorCode::ScopeMismatch, "Damaged journal does not match the exited Task Runtime"));
                        }
                        exit_code = *code;
                    }
                    if let Some(id) = &intent.initial_turn_op_id {
                        NativeOperation::TaskInput(&intent,id).transition(tx, CommandState::Unknown, now)?;
                    }
                    let proof = match &intent.process_identity {
                        Some(identity) => TaskStopProof::ProcessExited { identity: identity.clone(), exit_code, observed_at_ms: now },
                        None => TaskStopProof::ConfirmedAbsent { observed_at_ms: now },
                    };
                    (proof, wip.as_ref().map(encode_runtime_json).transpose()?)
                }
            };
            let loss = match &evidence {
                TaskStartRecovery::HostRebooted { loss } => Some(("host_rebooted", loss)),
                TaskStartRecovery::DamagedJournal { loss, .. } => Some(("journal_damaged", loss)),
                _ => None,
            };
            let state = load_task_execution_state_on(tx, &start.task)?;
            let (mut stopping, stop_scope, stop_reason, mut events) = if matches!(intent.attempt.status, AttemptStatus::Stopping | AttemptStatus::Lost) {
                let (raw, reason): (String, Option<String>) = tx.query_row(
                    "SELECT scope_json,reason FROM task_runtime_intents WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                     AND kind='stop' AND state IN ('planned','sending','unknown') ORDER BY created_at DESC,op_id DESC LIMIT 1",
                    params![start.task, start.r#gen, start.attempt_id], |row| Ok((row.get(0)?, row.get(1)?)),
                ).map_err(sql_error!())?;
                let scope = decode_runtime_json(&raw)?;
                // Apply the committed report decision even when recovery proved exit.
                let reason = TaskIntentReason::read(reason)?;
                if loss.is_some() && let Some(retained) = reason.recovery_exit {
                    if !matches!(&retained, TaskStopProof::ProcessExited { identity, .. } if Some(identity) == intent.process_identity.as_ref()) {
                        return Err(Error::new(ErrorCode::Conflict, "Retained exit belongs to another Task process"));
                    }
                    proof = retained;
                }
                if matches!(reason.reason.as_deref(), Some("false_done" | "missing_report"))
                    && let TaskStartRecovery::Reconciled(mut prepared, _) = evidence {
                    if begin_task_stop_on(tx, &scope, now)?.is_none() {
                        return Err(Error::new(ErrorCode::Conflict, "Task recovery lost its Stop receipt"));
                    }
                    prepared.scope = scope.clone();
                    let mut change = Self::record_task_stop_proof_on(tx, *prepared, now)?;
                    change.events.push(insert_task_event(tx, now, "task.custody_reaped", &start.task, json!({"start":start,"stop":scope,"proof":proof}))?);
                    return Ok(change);
                }
                (state, scope, reason.reason, Vec::new())
            } else {
                let event = if loss.is_none() && state.status == TaskStatus::Running && state.rev == start.rev
                    && intent.attempt.role == AttemptRole::Executor
                    && intent.attempt.status == AttemptStatus::Starting
                    && intent.attempt.native_work == NativeWorkEvidence::Observed
                    && matches!(intent.dispatch_state, TaskDispatchState::Sending | TaskDispatchState::Unknown | TaskDispatchState::Applied)
                    && intent.continuation.is_some() && intent.initial_turn_op_id.is_none()
                {
                    // The resumed process exited before dispatching the continuation turn.
                    // Keep the previous Attempt charge and retain the resume failure.
                    TaskExecutionEvent::LaunchRefused {
                        scope: start.clone(), route_failure: false,
                        auth_required: false,
                        native_work: intent.attempt.native_work, stop_op_id: stop_op_id.to_owned(),
                        gate_superseded:None,
                    }
                } else if state.status == TaskStatus::Review && intent.attempt.role == AttemptRole::Reviewer {
                    TaskExecutionEvent::ReviewExpired {
                        scope: start.clone(), stop_op_id: stop_op_id.to_owned(),
                    }
                } else {
                    TaskExecutionEvent::Recover {
                        scope: start.clone(),
                        stop_op_id: stop_op_id.to_owned(),
                    }
                };
                let recovery = reduce_task_execution(&state, &event)?;
                let events = persist_task_execution_transition_tx(tx, &recovery, now)?;
                let stop_scope = recovery.intents.iter().find_map(|intent| match intent {
                    TaskExecutionIntent::Stop { scope, .. } => Some(scope.clone()), _ => None,
                }).ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task recovery did not create a stop fence"))?;
                (recovery.state, stop_scope, None, events)
            };
            let native_work = if intent.turn_id.is_some() || intent.attempt.native_work == NativeWorkEvidence::Observed {
                NativeWorkEvidence::Observed
            } else {
                NativeWorkEvidence::Unknown
            };
            let trial_hold = provider_holds::task_probe_scope_on(tx, &start.op_id)?;
            let damaged = matches!(evidence, TaskStartRecovery::DamagedJournal { .. });
            if !damaged && let Some(hold) = trial_hold.as_deref() && stopping.status == TaskStatus::Running {
                let held = reduce_task_execution(&stopping, &TaskExecutionEvent::ProviderHold {
                    scope: CommandScope { rev: stopping.rev, ..stop_scope.clone() },
                    stop_op_id: stop_scope.op_id.clone(),
                })?;
                super::super::tasks::set_provider_wait_tx(tx, &start.task, Some(hold))?;
                events.extend(persist_task_execution_transition_tx(tx, &held, now)?);
                stopping = held.state;
            }
            let retry_manager = intent.attempt.role == AttemptRole::Manager && stop_scope.op_id == stop_op_id
                && intent.attempt.role.matches_task(stopping.status, stopping.held_reason.as_deref())
                && require_task_manager_authority(tx, &start.task, &start.attempt_id).is_ok();
            let resume = match &evidence {
                TaskStartRecovery::Reconciled(_, op) if trial_hold.is_none() && intent.native_scope.is_some() && intent.native_ref.is_some()
                && (stopping.status == TaskStatus::Running
                    || stopping.status == TaskStatus::Claimed
                    || retry_manager) => Some(*op),
                _ => None,
            };
            let retry = resume.is_some();
            let interrupted_turn = if retry && let Some(turn) = intent.turn_id.as_deref()
                && let TaskStartRecovery::Reconciled(prepared, _) = &evidence
                && prepared.binding.0.as_deref() == Some(turn)
                && prepared.terminal.as_ref().is_some_and(|(_, outcome)| outcome == "interrupted")
            {
                Some(turn)
            } else {
                None
            };
            let current = stopping.current_attempt.as_ref().ok_or_else(||
                Error::new(ErrorCode::SourceIntegrity, "Task recovery has no current Attempt"))?;
            stop_scope.validate_owner(current)?;
            // An edit can advance authority while a stop is in flight. The
            // exact stored stop owns the exit evidence, while resume uses the
            // current revision for new effects.
            let mut settled = reduce_task_execution(&stopping, &TaskExecutionEvent::StopConfirmed {
                scope: CommandScope { rev: current.authorized_rev, ..stop_scope.clone() },
                native_work,
                retry_start_op_id: resume.map(str::to_owned),
            })?;
            if loss.is_some() {
                settled.state.hold_unresolved_executor()?;
            }
            // Do not let a stopped auxiliary Attempt trigger reassignment.
            // Preserve a committed verdict, plan or Owner disposition instead.
            if damaged && !matches!(stop_reason.as_deref(), Some("review_verdict" | "analysis_verdict" | "manager_plan"))
                && matches!((settled.state.status, settled.state.held_reason.as_deref()),
                    (TaskStatus::Review, _) | (TaskStatus::Held, Some("analysis" | "children" | "provider" | "infra")))
            {
                owner_control::retain_paused_stage_tx(tx, &settled.state)?;
                settled.state.pause_for_owner()?;
            }
            if let Some(turn) = interrupted_turn {
                let [TaskExecutionIntent::Start { scope }] = settled.intents.as_slice() else {
                    return Err(Error::new(ErrorCode::SourceIntegrity, "Interrupted Task recovery did not plan a continuation"));
                };
                settled.intents = vec![TaskExecutionIntent::Continue {
                    scope: scope.clone(),
                    text: format!("Swarm recovered this Task after turn {turn} was interrupted. Read the current Task card and inspect the Workspace. Reconcile the interrupted turn's effects before continuing. Repeat an effect only after verifying it did not occur."),
                }];
            }
            for fact in &mut settled.facts {
                if let TaskExecutionFact::StopConfirmed { scope } = fact {
                    *scope = stop_scope.clone();
                }
            }
            // Continue consumes the old Runtime's exit proof when resetting
            // custody for the resumed session. Record it in this transaction
            // before persisting the replacement intent.
            transitions::record_stop_proof_tx(tx, start, &encode_runtime_json(&proof)?, now)?;
            if let TaskStartRecovery::Reconciled(prepared, _) = &evidence && let Some(drained) = &prepared.drained_instance {
                intents::record_drained_task_instance_tx(tx, start, drained)?;
            }
            if loss.is_some() && matches!(proof, TaskStopProof::ProcessExited { .. }) {
                // A reboot or a damaged journal with a recorded exit proves
                // this start's instance is finished. Retire its folder
                // through the ordinary reconcile when the Task ends; the
                // unread journal itself stays unknown.
                intents::record_drained_task_instance_tx(tx, start, start)?;
            }
            events.extend(persist_task_execution_transition_tx(tx, &settled, now)?);
            if retry {
                transitions::clear_recovered_process_tx(tx, start, now)?;
            }
            settle_task_stop_on(tx, &stop_scope, retained_wip, now)?;
            crate::tasks::sync_task_notice_tx(tx, &task_custody_wait_thread(start), None, now)?;
            if let TaskStartRecovery::DamagedJournal { identity, loss, .. } = &evidence
                && settled.state.status == TaskStatus::Held
                && matches!(settled.state.held_reason.as_deref(), Some("blocked:input" | "blocked:owner_stop"))
            {
                crate::tasks::sync_task_notice_tx(tx, &format!("task:{}", start.task), Some(&core::api::OwnerWait {
                    reason: "task_journal_damaged".into(),
                    next_step: format!("{loss}. Runtime family exited (PID {}). Stored receipts stand; unread effects are unknown. The journal is retained.", identity.pid),
                    next_at_ms: None,
                    owner_action: Some("Check the Workspace and external effects, then resume or cancel the Task.".into()),
                }), now)?;
            }
            if intent.attempt.role == AttemptRole::Analyst && stop_reason.as_deref() == Some("analysis_verdict") {
                events.extend(super::analysis::resolve_analysis_stop_tx(tx, &stop_scope, now)?);
            }
            if intent.attempt.role == AttemptRole::Reviewer && stop_scope.op_id.starts_with("verdict-stop-") {
                events.extend(super::analysis::resolve_review_stop_tx(tx, &stop_scope, now)?);
            }
            if retry && intent.initial_turn_state == Some(TaskDispatchState::Applied) {
                transitions::clear_recovered_turn_tx(tx, start, stopping.rev, interrupted_turn.is_some(), now)?;
            }
            // Process exit closes outstanding delivery to the old endpoint.
            // The replacement start carries and acknowledges the current card.
            intents::supersede_recovered_revisions_tx(tx, start, now)?;
            let mut result = json!({"start":start,"stop":stop_scope,"proof":proof});
            if let Some((cause, loss)) = loss {
                result["evidence"] = json!(cause);
                result["native_effect"] = json!("unknown");
                result["detail"] = json!(loss);
            }
            events.push(insert_task_event(tx, now, "task.custody_reaped", &start.task, result)?);
            Ok(Change { value: retry, events })
        })
    }
}

use super::*;

impl Store {
    pub fn prepare_task_stop_proof(
        &self,
        scope: &CommandScope,
        proof: &TaskStopProof,
        wip: Option<&TaskWip>,
    ) -> Result<PreparedTaskStop> {
        let _snapshot = self.begin_projection()?;
        let conn = &self.connection;
        scope.validate()?;
        if let TaskStopProof::ProcessExited { identity, .. } = proof {
            validate_process_identity(identity)?;
        }
        let process: Option<String> = db!(conn.query_row(
            "SELECT process_identity_json FROM task_attempt_custody
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        ));
        let stored_identity: Option<ProcessIdentity> =
            process.as_deref().map(decode_runtime_json).transpose()?;
        let canonical_proof = match (proof, stored_identity.as_ref()) {
            (
                TaskStopProof::ProcessExited {
                    identity,
                    exit_code,
                    observed_at_ms,
                },
                Some(stored),
            ) if stored == identity => TaskStopProof::ProcessExited {
                identity: stored.clone(),
                exit_code: *exit_code,
                observed_at_ms: *observed_at_ms,
            },
            (TaskStopProof::ProcessExited { .. }, _) => {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task stop proof does not match recorded process",
                ));
            }
            _ => proof.clone(),
        };
        let encoded = encode_runtime_json(&canonical_proof)?;
        let (binding, terminal) = source::task_terminal_evidence(conn, scope)?;
        let planned: Option<String> = if matches!(proof, TaskStopProof::ProcessExited { .. }) {
            db!(conn.query_row(
                "SELECT wip_json FROM task_runtime_intents WHERE op_id=?1",
                [&binding.2],
                |row| row.get(0),
            ))
        } else {
            None
        };
        if planned.as_deref().map(decode_wip).transpose()?.as_ref() != wip {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task WIP differs from its scanned plan",
            ));
        }
        let high_water = event_high_water(conn)?;
        let budget_receipts = usage_history::prepare_parked_budget(conn, scope)?;
        Ok(PreparedTaskStop {
            scope: scope.clone(),
            proof: canonical_proof,
            encoded,
            process,
            binding,
            terminal,
            drained_instance: None,
            wip: planned,
            high_water,
            budget_receipts,
        })
    }

    pub fn record_task_stop_proof(
        &mut self,
        stop: PreparedTaskStop,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| Self::record_task_stop_proof_on(tx, stop, now))
    }

    /// The absence check, dispatch receipt and proof share a transaction.
    /// A newly observed provider identity invalidates the snapshot.
    pub fn settle_unstarted_cloud_stop(
        &mut self,
        stop: PreparedTaskStop,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let scope = &stop.scope;
            let started: bool = db!(tx.query_row(
                "SELECT COALESCE((SELECT terminal_id IS NULL OR task_id IS NOT NULL
                 FROM task_remote_runtimes WHERE swarm_task_id=?1 AND gen=?2 AND attempt_id=?3
                 ORDER BY rev DESC LIMIT 1),0)",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            ));
            if started || !matches!(stop.proof, TaskStopProof::ConfirmedAbsent { .. }) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Remote Task start changed during Stop",
                ));
            }
            if begin_task_stop_on(tx, scope, now)?.is_none() {
                return Ok(Change::without_events(false));
            }
            Self::record_task_stop_proof_on(tx, stop, now)
        })
    }

    pub(super) fn record_task_stop_proof_on(
        tx: &Transaction<'_>,
        mut stop: PreparedTaskStop,
        now: i64,
    ) -> Result<Change<bool>> {
        let scope = &stop.scope;
        let proof = &stop.proof;
        NativeOperation::task(tx, scope, TaskIntentKind::Stop)?
            .require(&[CommandState::Dispatched, CommandState::Unknown])?;
        let existing = stop.verify(tx)?;
        let stop_reason = task_intent_reason_on(tx, &scope.op_id)?;
        if stop_reason
            .recovery_exit
            .as_ref()
            .is_some_and(|retained| retained != proof)
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task stop proof does not match its retained process exit",
            ));
        }
        if let Some(existing) = &existing {
            let retained: TaskStopProof = decode_runtime_json(existing)?;
            if retained != *proof {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task Attempt already has different stop proof",
                ));
            }
            let start_open: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_runtime_intents WHERE task_id=?1 AND gen=?2
                     AND attempt_id=?3 AND kind='start' AND state IN ('sending','unknown'))",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if start_open
                || (matches!(proof, TaskStopProof::ConfirmedAbsent { .. })
                    && stop.process.is_some())
            {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task stop proof cannot settle custody while a start is unresolved",
                ));
            }
        } else if matches!(proof, TaskStopProof::ConfirmedAbsent { .. }) {
            // An unspawned replacement has no turn to settle. Recovery
            // already proved the retained turn and drained its source
            // when it committed the preceding stop.
            let absent: bool = tx.query_row(
                    "SELECT i.state IN ('planned','superseded','refused')
                       AND c.process_identity_json IS NULL AND c.workspace_state IN ('not_reserved','ready','removed')
                       AND NOT EXISTS (SELECT 1 FROM task_runtime_intents pending
                         WHERE pending.task_id=i.task_id AND pending.gen=i.gen AND pending.attempt_id=i.attempt_id
                           AND pending.kind='start' AND pending.state IN ('sending','unknown'))
                       AND ((a.native_work IN ('not_observed','confirmed_absent')
                             AND c.native_scope IS NULL AND c.native_ref IS NULL AND c.turn_start_op_id IS NULL)
                            OR (c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND EXISTS (
                              SELECT 1 FROM task_runtime_intents s
                              WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                                AND s.kind='stop' AND s.state='confirmed_absent' AND s.updated_at<=i.created_at)))
                     FROM task_runtime_intents i JOIN task_attempts a
                       ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
                     JOIN task_custody_with_workspace c
                       ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                     WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.kind='start'
                     ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
            if !absent {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task Attempt absence is not proven by its exact dispatch and Workspace custody",
                ));
            }
        }
        if existing.is_none() {
            transitions::record_stop_proof_tx(tx, scope, &stop.encoded, now)?;
        }
        let state = load_task_execution_state_on(tx, &scope.task)?;
        let attempt = state.current_attempt.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task stop has no current Attempt",
            )
        })?;
        scope.validate_owner(attempt)?;
        // The receipt still belongs to the original Stop. A continuation
        // must use the revision the Attempt is now authorized to execute.
        let current_scope = CommandScope {
            rev: attempt.authorized_rev,
            ..scope.clone()
        };
        let native_session: bool = tx.query_row(
                "SELECT native_scope IS NOT NULL AND native_ref IS NOT NULL FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            ).map_err(sql_error!())?;
        let result_stop = matches!(
            stop_reason.reason.as_deref(),
            Some("task_result" | "false_done")
        );
        let park = native_session
            && result_stop
            && !matches!(
                state.status,
                TaskStatus::Ready | TaskStatus::Cancelled | TaskStatus::Done
            )
            && state.current_attempt.as_ref().is_some_and(|attempt| {
                attempt.native_work == core::NativeWorkEvidence::Observed
                    && (attempt.status == AttemptStatus::Stopping
                        || result_stop && attempt.status == AttemptStatus::Lost)
            });
        let event = if park && result_stop {
            TaskExecutionEvent::ResultParked {
                scope: current_scope.clone(),
            }
        } else {
            TaskExecutionEvent::StopConfirmed {
                scope: current_scope.clone(),
                native_work: if native_session {
                    NativeWorkEvidence::Observed
                } else if matches!(proof, TaskStopProof::ConfirmedAbsent { .. }) {
                    NativeWorkEvidence::ConfirmedAbsent
                } else {
                    NativeWorkEvidence::Unknown
                },
                now_ms: now,
                retry_start_op_id: None,
            }
        };
        let mut transition = reduce_task_execution(&state, &event)?;
        for fact in &mut transition.facts {
            if let TaskExecutionFact::StopConfirmed { scope: confirmed } = fact {
                *confirmed = scope.clone();
            }
        }
        if let Some(attempt) = transition.state.current_attempt.as_mut()
            && attempt.role == AttemptRole::Executor
            && attempt.status == AttemptStatus::Parked
            && attempt.authorized_rev < state.rev
        {
            attempt.authorized_rev = state.rev;
            authorize_edited_attempt_tx(tx, attempt, now)?;
        }
        let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
        settle_task_stop_on(tx, scope, stop.wip.take(), now)?;
        if let Some(start) = &stop.drained_instance {
            db!(tx.execute(
                "UPDATE task_runtime_intents SET instance_drained=1
                 WHERE op_id=?1 AND scope_json=?2 AND kind='start'
                   AND instance_binding IS NOT NULL AND instance_drained=0
                   AND EXISTS (
                       SELECT 1 FROM task_attempt_custody c JOIN custody_binding b ON b.singleton=1
                       WHERE c.task_id=?3 AND c.gen=?4 AND c.attempt_id=?5
                         AND c.custody_namespace=b.namespace)",
                params![start.op_id, encode_json(start)?, scope.task, scope.r#gen, scope.attempt_id],
            ));
        }
        if scope.rev == state.rev
            && stop_reason.reason.as_deref() == Some("missing_report")
            && attempt.role == AttemptRole::Manager
            && provider_holds::task_route_hold_on(tx, &attempt.route_binding, None)?.is_none()
            && let Some(previous) = detector::previous_manager_omission_on(tx, scope)?
        {
            let confirmed = events.iter().find(|event| event.kind == "task.stop_confirmed")
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing Manager stop confirmation"))?;
            let analysis = super::analysis::enter_manager_omission_analysis_tx(
                tx, scope, confirmed, &previous, now,
            )?;
            events.extend(analysis);
        }
        if scope.rev == state.rev
            && stop_reason.reason.as_deref() == Some("missing_report")
            && attempt.role == AttemptRole::Analyst
            && let Some(event) = super::analysis::record_analyst_exit_tx(tx, &transition.state, now)?
        {
            events.push(event);
        }
        events.extend(settle_parked_executor_budget_tx(tx, &stop, now)?);
        crate::tasks::sync_task_notice_tx(tx, &task_custody_wait_thread(scope), None, now)?;
        if stop_reason.reason.as_deref() == Some("analysis_verdict") {
            events.extend(super::analysis::resolve_analysis_stop_tx(tx, scope, now)?);
        }
        if stop_reason.reason.as_deref() == Some("review_verdict") {
            events.extend(super::analysis::resolve_review_stop_tx(tx, scope, now)?);
        }
        if stop_reason.reason.as_deref() == Some("false_done")
            && transition.state.status == TaskStatus::Running
        {
            let continuation = park.then(|| {
                    let detail = if !scope.op_id.starts_with(detector::MISSING_SUBMISSION_STOP)
                        && task_summary(tx, &scope.task)?.kind == core::api::TaskKind::Report
                    {
                        super::super::check_runs::MISSING_REPORT_DETAIL
                    } else {
                        "Your last turn ended without a Task result. Continue the Task and submit task.done when the result is ready, or report the blocker."
                    };
                    task_check_continuation_on(tx, &scope.task, format!("continue-{}",scope.op_id), detail.to_owned())
                }).transpose()?;
            let next = reduce_task_execution(
                &transition.state,
                &TaskExecutionEvent::ContinueFalseDone {
                    scope: current_scope,
                    continuation,
                },
            )?;
            events.extend(persist_task_result_transition_tx(tx, &next, now)?);
            events.push(insert_task_event(
                tx,
                now,
                "task.false_done_continuation",
                &scope.task,
                json!({"scope":scope}),
            )?);
        }
        Ok(Change {
            value: true,
            events,
        })
    }

    /// Select the original writer start after terminal source proof. Both
    /// normal stop and recovery therefore reconcile the same Git plan.
    pub fn task_wip_source(
        &self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
    ) -> Result<(CommandScope, Option<TaskWip>)> {
        self.require_acknowledged_controls()?;
        let (start, wip) = wip_start_on(&self.connection, scope)?;
        let source = load_task_runtime_intent_on(&self.connection, &start)?;
        let operation = load_task_runtime_intent_on(&self.connection, scope)?;
        if source
            .as_ref()
            .and_then(|intent| intent.process_identity.as_ref())
            != Some(identity)
            || start.execution_scope() != scope.execution_scope()
            || !operation.is_some_and(|intent| match intent.intent_kind {
                TaskIntentKind::Start => start == *scope,
                TaskIntentKind::Stop => matches!(
                    intent.dispatch_state,
                    TaskDispatchState::Sending | TaskDispatchState::Unknown
                ),
                _ => false,
            })
        {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task WIP writer does not match its retained start",
            ));
        }
        require_task_terminal_turn(&self.connection, scope)?;
        Ok((start, wip))
    }

    /// Return the previous receipt. Only Accepted authorizes a shutdown
    /// RPC. Dispatched and Unknown authorize exact family readback only.
    pub fn begin_task_stop(
        &mut self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<Option<CommandState>> {
        scope.validate()?;
        self.task_write(|tx| begin_task_stop_on(tx, scope, now))
    }

    /// Preserve the custody fence and report an unresolved exact operation once.
    pub fn mark_task_custody_unknown(
        &mut self,
        scope: &CommandScope,
        kind: TaskIntentKind,
        now: i64,
    ) -> Result<Vec<Event>> {
        scope.validate()?;
        let event = match kind {
            TaskIntentKind::Stop => "task.stop_unknown",
            TaskIntentKind::Readback => "task.custody_readback_unknown",
            TaskIntentKind::RevisionChanged => {
                return Err(Error::invalid_field(
                    "intent_kind",
                    "Task stop or readback custody operation",
                ));
            }
            TaskIntentKind::Start => {
                return Err(Error::invalid_field("kind", "Task custody operation"));
            }
        };
        self.task_write(|tx| {
                if !NativeOperation::task(tx, scope, kind)?.transition(tx, CommandState::Unknown, now)? {
                    return Ok(Vec::new());
                }
                Ok(vec![insert_task_event(tx, now, event, &scope.task, json!({"task_id":scope.task,"attempt_id":scope.attempt_id,"operation_id":scope.op_id}))?])
            })
    }
}

pub(super) fn begin_task_stop_on(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Option<CommandState>> {
    let stop = NativeOperation::task(tx, scope, TaskIntentKind::Stop)?;
    let prior = stop.receipt().0;
    match prior {
        Some(CommandState::Dispatched | CommandState::Unknown) => Ok(prior),
        _ if stop.transition(tx, CommandState::Dispatched, now)? => Ok(prior),
        _ => Ok(None),
    }
}

pub(super) fn close_pending_on(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    kind: TaskIntentKind,
    next: CommandState,
    now: i64,
) -> Result<()> {
    for original in read_intent_scopes(
        tx,
        "SELECT scope_json FROM task_runtime_intents WHERE task_id=?1 AND gen=?2
             AND attempt_id=?3 AND kind=?4 AND state IN ('sending','unknown')",
        params![
            scope.task,
            scope.r#gen,
            scope.attempt_id,
            runtime_enum_text(kind)?
        ],
    )? {
        NativeOperation::task(tx, &original, kind)?.transition(tx, next, now)?;
    }
    Ok(())
}

impl PreparedTaskStop {
    /// Accept the host's independent source-reader closure only for the
    /// process and original start already proved by this Stop.
    pub fn with_drained_instance(mut self, start: Option<CommandScope>) -> Self {
        self.drained_instance = start.filter(|start| {
            matches!(self.proof, TaskStopProof::ProcessExited { .. })
                && start.execution_scope() == self.scope.execution_scope()
                && self.binding.2.as_ref() == Some(&start.op_id)
        });
        self
    }

    pub(super) fn verify(&self, tx: &Transaction<'_>) -> Result<Option<String>> {
        let scope = &self.scope;
        let (process, existing): (Option<String>, Option<String>) = db!(tx.query_row(
            "SELECT process_identity_json,stop_proof_json FROM task_attempt_custody
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ));
        // The admitted turn and latest start must still be the ones proved
        // by the snapshot. Event IDs are immutable, but may be pruned.
        if process != self.process
            || source::task_admitted_turn_binding(tx, scope)? != self.binding
            || (self.terminal.is_some()
                && !db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE seq=?1 AND kind='turn.completed')",
                    [self.terminal.as_ref().map(|(seq, _)| seq)],
                    |row| row.get::<_, bool>(0),
                )))
        {
            return Err(unproven_task_terminal_turn());
        }
        if matches!(self.proof, TaskStopProof::ProcessExited { .. }) {
            let planned: Option<String> = db!(tx.query_row(
                "SELECT wip_json FROM task_runtime_intents WHERE op_id=?1",
                [&self.binding.2],
                |row| row.get(0),
            ));
            if planned != self.wip {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task WIP differs from its scanned plan",
                ));
            }
        }

        // The source is drained. A new terminal or a competing settlement
        // invalidates the ranked candidates. Bound the intervening read even
        // when preparation was descheduled for a long time.
        for kind in ["turn.completed", "task.budget_charged"] {
            let changed: bool = db!(tx.query_row(
                "SELECT COUNT(*)>64 OR COALESCE(MAX(task_id=?3 OR json_extract(data,'$.scope.task')=?3),0)
                 FROM (SELECT task_id,data FROM events INDEXED BY events_kind
                       WHERE kind=?1 AND seq>?2 LIMIT 65)",
                params![kind, self.high_water, scope.task], |row| row.get(0),
            ));
            if changed {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Task terminal evidence changed during stop preparation",
                ));
            }
        }
        Ok(existing)
    }
}

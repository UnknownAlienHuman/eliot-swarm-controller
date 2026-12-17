use super::*;

impl Store {
    /// Project the Owner wait of a Task whose executor route set is empty.
    /// A cyber-policy refusal names no Hold, so its wait is the Task's own.
    pub fn activate_task_provider_wait(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            if let Some(refusal) = super::tasks::task_cyber_policy_wait_on(tx, task)? {
                let wait = if refusal.r#final {
                    CYBER_POLICY_WAIT
                } else {
                    CYBER_POLICY_ROUTE_WAIT
                };
                super::tasks::sync_task_wait_tx(tx, task, Some(wait), now)?;
                return Ok(Vec::new());
            }
            provider_holds::activate_task_provider_wait_tx(tx, task, now)
        })
    }
}

pub(crate) fn task_account_blocker_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let hold = provider_holds::task_route_hold_on(conn, binding, command)?;
    if let Some((scope, retry_at_ms)) = hold {
        return Ok(Some(ClaimBlocker {
            reason: ClaimBlockerReason::Hold,
            blocking_ids: vec![scope],
            retry_at_ms,
            detail: Some("A provider Hold blocks the selected route".into()),
        }));
    }
    task_account_capacity_blocker_on(conn, binding, command)
}

fn task_account_capacity_blocker_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let routes = definitions::routes(conn)?;
    let account = routes
        .definition
        .as_ref()
        .and_then(|definition| definition.account.get(&binding.account_id))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task route account is missing"))?;
    let requested = command.map(|scope| CapacityIdentity::TaskAttempt(scope.attempt_id.clone()));
    if let Err(error) = capacity::require_account_room(
        conn,
        &binding.account_id,
        account,
        requested.as_ref(),
        false,
        None,
    ) {
        if error.code == ErrorCode::CapacityUnavailable {
            return Ok(Some(ClaimBlocker {
                reason: ClaimBlockerReason::Capacity,
                blocking_ids: vec![binding.account_id.clone()],
                retry_at_ms: None,
                detail: Some("Selected executor account has no available capacity".into()),
            }));
        }
        return Err(error);
    }
    Ok(None)
}

impl Store {
    pub fn task_route_is_qualified(
        &self,
        binding: &AcceptedRouteBinding,
        qualification: &RouteQualificationBinding,
    ) -> Result<bool> {
        self.ensure_committed_reads()?;
        admission_gate::qualified_binding_matches(&self.connection, binding, qualification)
    }

    pub fn task_route_blocker(
        &self,
        binding: &AcceptedRouteBinding,
    ) -> Result<Option<ClaimBlocker>> {
        self.ensure_committed_reads()?;
        task_account_blocker_on(&self.connection, binding, None)
    }
}

impl Store {
    pub fn task_provider_maintenance_pending(&self) -> Result<bool> {
        self.ensure_committed_reads()?;
        let turns = provider_holds::read_task_turn_outcomes(&self.connection)?;
        if let Some((_, turn)) = turns.first()
            && !provider_holds::task_turn_start_receipt_pending(&self.connection, turn)?
        {
            return Ok(true);
        }
        Ok(
            !provider_holds::held_executors_on(&self.connection)?.is_empty()
                || provider_holds::task_probe_work_pending(&self.connection)?,
        )
    }

    pub fn maintain_task_provider_holds(
        &mut self,
        now: i64,
        mut after: Option<String>,
    ) -> Result<Change<Option<String>>> {
        self.ensure_committed_reads()?;
        let turns = provider_holds::read_task_turn_outcomes(&self.connection)?;
        let waiting: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE task_probe_op IS NOT NULL)",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if turns.is_empty()
            && !waiting
            && provider_holds::held_executors_on(&self.connection)?.is_empty()
        {
            return Ok(Change::without_events(None));
        }
        self.task_write(|tx| {
            let policy = provider_holds::task_probe_policy(tx)?;
            let recovered = provider_holds::refresh_unknown_task_probes_tx(tx, now, &mut after)?;
            let mut events = recovered.events;
            for (live, (seq, turn)) in recovered
                .value
                .iter()
                .map(|row| (false, row))
                .chain(turns.iter().map(|row| (true, row)))
            {
                if live && provider_holds::task_turn_start_receipt_pending(tx, turn)? {
                    break;
                }
                let change =
                    provider_holds::apply_task_turn_outcome_tx(tx, *seq, turn, &policy, now)?;
                events.extend(change.events);
                match change.value {
                    Some(provider_holds::TaskProviderTransition::Held { scope, attempt }) => {
                        events.extend(enter_task_provider_hold_tx(tx, &attempt, &scope, now)?);
                    }
                    Some(provider_holds::TaskProviderTransition::CyberRefused {
                        scope,
                        auxiliary_route,
                    }) => {
                        events.extend(enter_task_cyber_policy_tx(
                            tx,
                            &scope,
                            turn,
                            *seq,
                            auxiliary_route.as_deref(),
                            now,
                        )?);
                    }
                    Some(provider_holds::TaskProviderTransition::AuxHeld { scope }) => {
                        let state = load_task_execution_state_on(tx, &scope.task)?;
                        let stop_op_id = format!("provider-stop-{}", scope.op_id);
                        let transition = reduce_task_execution(
                            &state,
                            &TaskExecutionEvent::Recover {
                                scope: scope.clone(),
                                now_ms: now,
                                evidence: eliot_core::RecoveryEvidence::Found,
                                stop_op_id,
                            },
                        )?;
                        events.extend(persist_task_execution_transition_tx(
                            tx,
                            &transition,
                            None,
                            now,
                        )?);
                    }
                    Some(provider_holds::TaskProviderTransition::ProbeSucceeded) => {
                        let state = load_task_execution_state_on(tx, &turn.scope.task)?;
                        if state.status == TaskStatus::Running
                            && state
                                .current_attempt
                                .as_ref()
                                .is_some_and(|attempt| turn.scope.validate_for(attempt).is_ok())
                        {
                            super::tasks::set_provider_wait_tx(tx, &turn.scope.task, None)?;
                            super::tasks::sync_task_wait_tx(tx, &turn.scope.task, None, now)?;
                            events.push(insert_task_event(
                                tx,
                                now,
                                "task.hold_lifted",
                                &turn.scope.task,
                                json!({"scope":turn.scope}),
                            )?);
                        }
                    }
                    None => {}
                }
                if live {
                    provider_holds::record_task_provider_cursor_tx(tx, *seq)?;
                }
            }
            for (attempt, hold) in provider_holds::held_executors_on(tx)? {
                events.extend(enter_task_provider_hold_tx(tx, &attempt, &hold, now)?);
            }
            Ok(Change {
                value: after,
                events,
            })
        })
    }

    pub fn continue_due_provider_task(
        &mut self,
        task: &str,
        hold: Option<&str>,
        reactions_enabled: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let [now, cutoff] = provider_holds::probe_times(now);
            let row: Option<(String, Option<String>)> = db!(tx
                .query_row(
                    &format!(
                        "SELECT a.route_binding_json, CASE WHEN h.scope IS NULL THEN (
                    SELECT probe.scope FROM provider_holds probe
                    JOIN task_runtime_intents i ON i.op_id=probe.task_probe_op
                    WHERE i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=a.attempt_id
                    ORDER BY probe.scope LIMIT 1) END
                    {} AND t.id=?4 AND h.scope IS ?5",
                        provider_holds::recoverable_provider_tasks()
                    ),
                    params![now, cutoff, CYBER_POLICY_WAIT, task, hold],
                    |row| Ok((row.get(0)?, row.get(1)?))
                )
                .optional());
            let Some((raw, pending_probe)) = row else {
                return Ok(Vec::new());
            };
            if hold.is_none() {
                let active_hold = match pending_probe {
                    Some(scope) => Some(scope),
                    None => provider_holds::task_route_hold_on(
                        tx,
                        &runtime::decode_runtime_json(&raw)?,
                        None,
                    )?
                    .map(|(scope, _)| scope),
                };
                if let Some(scope) = active_hold {
                    super::tasks::set_provider_wait_tx(tx, task, Some(&scope))?;
                    return Ok(vec![insert_task_event(
                        tx,
                        now,
                        "task.provider_wait_relinked",
                        task,
                        json!({"task_id":task,"hold_scope":scope}),
                    )?]);
                }
            }
            if !reactions_enabled {
                return Ok(Vec::new());
            }
            continue_task_provider_tx(tx, task, hold, now)
        })
    }
}

impl Store {
    /// Hold the retained route after the attached adapter proved the input was
    /// refused before dispatch. There is no native turn to settle.
    pub fn hold_task_provider_auth(
        &mut self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<Vec<Event>> {
        if self.task_runtime_intent(scope)?.is_some_and(|intent| {
            intent.intent_kind == TaskIntentKind::Start
                && matches!(
                    intent.dispatch_state,
                    TaskDispatchState::Sending | TaskDispatchState::Applied
                )
                && intent.attempt.status == AttemptStatus::Starting
        }) {
            return self
                .settle_task_launch_refused(
                    scope,
                    TaskLaunchRefusal::Provider(core::ProviderRestrictionKind::Auth),
                    None,
                    NativeWorkEvidence::Unknown,
                    &Ulid::generate().to_string(),
                    now,
                )
                .map(|change| change.events);
        }
        self.task_write(|tx| hold_running_task_provider_auth_tx(tx, scope, now))
    }
}

pub(super) fn hold_running_task_provider_auth_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
        state.status == TaskStatus::Running
            && scope.validate_for(attempt).is_ok()
            && attempt.status == AttemptStatus::Running
    }) else {
        return Ok(Vec::new());
    };
    let hold = provider_holds::record_task_launch_hold_tx(
        tx,
        &attempt.route_binding,
        core::ProviderRestrictionKind::Auth,
        now,
    )?;
    let mut events = hold.events;
    events.extend(enter_task_provider_hold_tx(tx, scope, &hold.value, now)?);
    Ok(events)
}

pub(crate) fn enter_task_provider_hold_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    blocker: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    if state.status != TaskStatus::Running
        || state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.status != AttemptStatus::Running || scope.validate_for(attempt).is_err()
        })
    {
        return Ok(Vec::new());
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::ProviderHold {
            scope: scope.clone(),
            stop_op_id: Ulid::generate().to_string(),
        },
    )?;
    let events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
    super::tasks::set_provider_wait_tx(tx, &scope.task, Some(blocker))?;
    Ok(events)
}

impl Store {
    /// Use the frozen profile for a resume, the current route for a refused
    /// adoption. A Hold moves an observed session to provider wait, but an
    /// adoption with no native work must stay parked until the Hold clears.
    pub(super) fn retained_route_candidate(&self, task: &str) -> Result<Option<TaskRuntimeIntent>> {
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let Some(intent) = retained_route_wait_on(conn, task)? else {
            return Ok(None);
        };
        let route = &intent.attempt.route_binding;
        let record = if intent.retained_resume {
            self.task_resume_qualification(route)?
        } else {
            self.route_qualification(&route.route_id)?
        };
        let Some(record) = record else {
            return Ok(None);
        };
        let adopted = intent.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent;
        if !retained_qualification_on(conn, &intent, &record.binding)?
            || (adopted && provider_holds::task_route_hold_on(conn, route, None)?.is_some())
            || !continuation_ready_on(conn, task, &intent.attempt, adopted)?
        {
            return Ok(None);
        }
        Ok(Some(intent))
    }

    pub fn continue_task_retained_route(
        &mut self,
        refused: &CommandScope,
        qualification: &RouteQualificationBinding,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(intent) = retained_route_wait_on(tx, &refused.task)? else {
                return Ok(Vec::new());
            };
            if intent.scope != *refused || !retained_qualification_on(tx, &intent, qualification)? {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &refused.task)?;
            continue_settled_task_tx(tx, &state, &intent.attempt, None, Some(qualification), now)
        })
    }
}

fn retained_qualification_on(
    conn: &Connection,
    intent: &TaskRuntimeIntent,
    qualification: &RouteQualificationBinding,
) -> Result<bool> {
    let compatible = if intent.retained_resume {
        intent.accepts_start_qualification(qualification)
    } else {
        intent
            .qualification_binding
            .as_ref()
            .is_some_and(|previous| {
                retained_route_matches(previous, qualification)
                    && qualification.version == previous.version
            })
    };
    Ok(compatible
        && intent.check_start_qualification(conn, qualification)?
            == RouteQualificationStatus::Qualified)
}

fn retained_route_wait_on(conn: &Connection, task: &str) -> Result<Option<TaskRuntimeIntent>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM tasks t
             JOIN task_runtime_intents i ON i.task_id=t.id AND i.gen=t.gen AND i.rev<=t.rev
                AND i.attempt_id=t.current_attempt_id AND i.kind='start' AND i.state='refused'
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=i.attempt_id
                AND a.authorized_rev=t.rev AND a.status='parked' AND a.role='executor'
             WHERE t.id=?1 AND t.status='held'
                AND t.held_reason IN ('blocked:route_missing','blocked:route_qualification')
                AND (a.native_work='observed' OR (a.native_work='confirmed_absent' AND EXISTS(
                    SELECT 1 FROM task_adoption_receipts ar WHERE ar.task_id=t.id AND ar.gen=t.gen
                      AND ar.attempt_id=a.attempt_id AND ar.state='admitted')))
             ORDER BY i.rev DESC,i.created_at DESC,i.op_id DESC LIMIT 1",
            [task],
            |row| row.get(0),
        )
        .optional());
    let Some(raw) = raw else {
        return Ok(None);
    };
    let scope = runtime::decode_runtime_json(&raw)?;
    let intent = runtime::load_task_runtime_intent_on(conn, &scope)?;
    Ok(intent.filter(|intent| {
        intent.retained_resume
            || (intent.external_adoption.is_some()
                && intent.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
                && intent.process_identity.is_none()
                && intent.initial_turn_state.is_none())
    }))
}

/// Stop the refused executor through the ordinary provider-hold transition,
/// without a route Hold, and record the refusal with its one-hop decision.
fn enter_task_cyber_policy_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn: &provider_holds::TaskTurnOutcome,
    turn_seq: i64,
    auxiliary_route: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let (route_id, rerouted) = if let Some(route) = auxiliary_route {
        (route.to_owned(), false)
    } else {
        let state = load_task_execution_state_on(tx, &scope.task)?;
        let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
            state.status == TaskStatus::Running
                && attempt.status == AttemptStatus::Running
                && scope.validate_for(attempt).is_ok()
        }) else {
            return Ok(Vec::new());
        };
        (
            attempt.route_binding.route_id.clone(),
            latest_task_cyber_policy_refusal_on(tx, &scope.task)?.is_some(),
        )
    };
    let message = turn
        .cyber_policy_refusal()
        .and_then(|error| error.message.as_deref())
        .map(|message| core::bound_chars(message, 1024));
    let mut events = vec![insert_task_event(
        tx,
        now,
        if auxiliary_route.is_some() {
            "task.auxiliary_cyber_policy_refused"
        } else {
            TASK_CYBER_POLICY_REFUSED
        },
        &scope.task,
        json!({
            "task_id": scope.task,
            "rev": scope.rev,
            "gen": scope.r#gen,
            "attempt_id": scope.attempt_id,
            "turn_id": turn.turn_id(),
            "turn_seq": turn_seq,
            "route_id": route_id,
            "code": core::CYBER_POLICY_REFUSAL,
            "message": message,
            "final": rerouted,
        }),
    )?];
    if auxiliary_route.is_some() {
        return Ok(events);
    }
    events.extend(enter_task_provider_hold_tx(
        tx,
        scope,
        CYBER_POLICY_WAIT,
        now,
    )?);
    if rerouted {
        super::tasks::sync_task_wait_tx(tx, &scope.task, Some(CYBER_POLICY_WAIT), now)?;
    }
    Ok(events)
}

pub(crate) fn continue_task_provider_tx(
    tx: &Transaction<'_>,
    task: &str,
    probe_hold: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, task)?;
    let Some(attempt) = state.current_attempt.as_ref() else {
        return Ok(Vec::new());
    };
    if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("provider") {
        return Ok(Vec::new());
    }
    let absent = probe_hold.is_none()
        && attempt.status == AttemptStatus::Lost
        && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent;
    if !absent
        && (attempt.status != AttemptStatus::Parked
            || attempt.native_work != NativeWorkEvidence::Observed)
    {
        return Ok(Vec::new());
    }
    continue_settled_task_tx(tx, &state, attempt, probe_hold, None, now)
}

fn continuation_ready_on(
    conn: &Connection,
    task: &str,
    attempt: &TaskAttempt,
    adopted: bool,
) -> Result<bool> {
    let blocked: bool = db!(conn.query_row(
        "SELECT (NOT ?3 AND NOT EXISTS(SELECT 1 FROM task_attempt_custody
            WHERE task_id=?1 AND attempt_id=?2 AND native_ref IS NOT NULL AND stop_proof_json IS NOT NULL))
          OR EXISTS(SELECT 1 FROM tasks t WHERE id=?1 AND EXISTS (
            SELECT 1 FROM json_each(t.depends) dep
            WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done'))) ",
        params![task, attempt.id, adopted],
        |row| row.get(0)
    ));
    Ok(!blocked && task_account_capacity_blocker_on(conn, &attempt.route_binding, None)?.is_none())
}

fn continue_settled_task_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    attempt: &TaskAttempt,
    probe_hold: Option<&str>,
    route_qualification: Option<&RouteQualificationBinding>,
    now: i64,
) -> Result<Vec<Event>> {
    let task = state.task_id.as_str();
    let adopted =
        route_qualification.filter(|_| attempt.native_work == NativeWorkEvidence::ConfirmedAbsent);
    let route = attempt.route_binding.scope()?;
    let account = AcceptedRouteBinding::account_scope(&attempt.route_binding.account_id);
    let provider_hold: Option<String> = db!(tx
        .query_row(
            "SELECT scope FROM provider_holds WHERE
         (scope IN (?1,?2) OR mapped_scope IN (?1,?2)) AND scope IS NOT ?3
         ORDER BY CASE WHEN scope=?1 OR mapped_scope=?1 THEN 0 ELSE 1 END,scope LIMIT 1",
            params![route, account, probe_hold],
            |row| row.get(0)
        )
        .optional());
    if provider_hold.is_some() && (route_qualification.is_none() || adopted.is_some()) {
        return Ok(Vec::new());
    }
    // A lost, absent start returns to Ready. Normal claim admission rechecks
    // dependencies and capacity and does not require a prior native session.
    if attempt.status != AttemptStatus::Lost
        && !continuation_ready_on(tx, task, attempt, adopted.is_some())?
    {
        return Ok(Vec::new());
    }
    let scope = CommandScope {
        op_id: Ulid::generate().to_string(),
        task: task.to_owned(),
        r#gen: attempt.r#gen,
        rev: state.rev,
        attempt_id: attempt.id.clone(),
    };
    let event = if route_qualification.is_some() {
        TaskExecutionEvent::RetainedRouteRechecked {
            scope: scope.clone(),
            provider_held: provider_hold.is_some(),
        }
    } else {
        TaskExecutionEvent::ProviderContinue {
            scope: scope.clone(),
            trial: probe_hold.is_some(),
        }
    };
    let transition = reduce_task_execution(state, &event)?;
    let mut events = admission_gate::supersede_provider_gate_tx(tx, task, now)?;
    super::tasks::set_provider_wait_tx(tx, task, provider_hold.as_deref().or(probe_hold))?;
    events.extend(persist_task_execution_transition_tx(
        tx,
        &transition,
        None,
        now,
    )?);
    if let Some(qualification) = adopted {
        transitions::rebind_parked_attempt_tx(tx, task, attempt, qualification, i64::MAX, now)?;
    }
    if provider_hold.is_some() || transition.state.status == TaskStatus::Ready {
        return Ok(events);
    }
    if let Some(hold) = probe_hold {
        super::provider_holds::reserve_task_probe_tx(tx, hold, &scope, now)?;
    }
    transitions::clear_parked_process_tx(tx, task, attempt, now)?;

    Ok(events)
}

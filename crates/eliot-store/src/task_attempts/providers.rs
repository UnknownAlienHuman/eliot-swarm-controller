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
            } else if db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks t JOIN provider_holds h ON h.scope=t.provider_wait_scope
                 WHERE t.id=?1 AND t.status='held' AND t.held_reason='provider' AND h.kind='quota')",
                [task], |row|row.get::<_,bool>(0))) {
                super::tasks::sync_task_wait_tx(tx, task, Some("provider"), now)?;
            }
            Ok(Vec::new())
        })
    }
}

pub(crate) fn task_account_blocker_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let hold = provider_holds::task_route_hold_on(conn, binding)?;
    if let Some((scope, retry_at_ms)) = hold {
        return Ok(Some(ClaimBlocker {
            reason: ClaimBlockerReason::Hold,
            blocking_ids: vec![scope],
            retry_at_ms,
            detail: Some(format!(
                "Waiting for {} ({})",
                binding.process_profile_id, binding.harness
            )),
        }));
    }
    task_account_capacity_blocker_on(conn, &binding.account_id, command)
}

pub(super) fn task_account_capacity_blocker_on(
    conn: &Connection,
    account_id: &str,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let routes = definitions::routes(conn)?;
    let account = routes
        .definition
        .as_ref()
        .and_then(|definition| definition.account.get(account_id))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task route account is missing"))?;
    let requested = command.map(|scope| CapacityIdentity::TaskAttempt(scope.attempt_id.clone()));
    if let Err(error) =
        capacity::require_account_room(conn, account_id, account, requested.as_ref(), false)
    {
        if error.code == ErrorCode::CapacityUnavailable {
            return Ok(Some(ClaimBlocker {
                reason: ClaimBlockerReason::Capacity,
                blocking_ids: vec![account_id.to_owned()],
                retry_at_ms: None,
                detail: Some(format!("Waiting for a slot on account {account_id}")),
            }));
        }
        return Err(error);
    }
    Ok(None)
}

impl Store {
    pub fn task_route_blocker(
        &self,
        binding: &AcceptedRouteBinding,
    ) -> Result<Option<ClaimBlocker>> {
        self.ensure_committed_reads()?;
        task_account_blocker_on(&self.connection, binding, None)
    }
}

pub(crate) fn provider_failed_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn: &Event,
    route: &str,
    cyber: bool,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = state
        .current_attempt
        .as_ref()
        .filter(|a| a.status == AttemptStatus::Running && scope.validate_for(a).is_ok())
    else {
        return Ok(Vec::new());
    };
    if cyber {
        return enter_task_cyber_policy_tx(tx, scope, turn, attempt, now);
    }
    if attempt.role == AttemptRole::Executor {
        return enter_task_provider_hold_tx(tx, scope, route, now);
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::Recover {
            scope: scope.clone(),
            stop_op_id: format!("provider-stop-{}", scope.op_id),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, now)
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
    let events = persist_task_execution_transition_tx(tx, &transition, now)?;
    super::tasks::set_provider_wait_tx(tx, &scope.task, Some(blocker))?;
    Ok(events)
}

impl Store {
    pub fn continue_task_retained_route(
        &mut self,
        refused: &CommandScope,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some((scope, attempt)) = retained_route_wait_on(tx, &refused.task)? else {
                return Ok(Vec::new());
            };
            if scope != *refused || !definitions::route_current(tx, &attempt.route_binding)? {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &refused.task)?;
            continue_settled_task_tx(tx, &state, &attempt, true, now)
        })
    }
}

pub(super) fn retained_route_wait_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<(CommandScope, TaskAttempt)>> {
    let attempt_id: Option<String> = db!(conn
        .query_row(
            "SELECT a.attempt_id FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
                AND a.authorized_rev=t.rev AND a.status='parked' AND a.role='executor'
             WHERE t.id=?1 AND t.status='held'
                AND t.held_reason IN ('blocked:route_missing','blocked:route_qualification')
                AND (a.native_work='observed' OR (a.native_work='confirmed_absent' AND EXISTS(
                    SELECT 1 FROM task_adoption_receipts ar WHERE ar.task_id=t.id AND ar.gen=t.gen
                      AND ar.attempt_id=a.attempt_id AND ar.state='admitted')))
             LIMIT 1",
            [task],
            |row| row.get(0),
        )
        .optional());
    let Some(attempt_id) = attempt_id else {
        return Ok(None);
    };
    let Some(attempt) = load_task_attempt_on(conn, task, attempt_id.clone())? else {
        return Ok(None);
    };
    Ok(Some((
        super::task_start_scope_on(conn, &attempt_id)?,
        attempt,
    )))
}

/// Stop the refused executor through the ordinary provider-hold transition,
/// without a route Hold, and record the refusal with its one-hop decision.
fn enter_task_cyber_policy_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn: &Event,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<Vec<Event>> {
    let auxiliary = attempt.role != AttemptRole::Executor;
    let rerouted = !auxiliary && latest_task_cyber_policy_refusal_on(tx, &scope.task)?.is_some();
    let message = turn.data["native_error"]["message"]
        .as_str()
        .map(|m| core::bound_chars(m, 1024));
    let mut events = vec![insert_task_event(
        tx,
        now,
        if auxiliary {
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
            "turn_id": turn.data["turn_id"],
            "turn_seq": turn.seq,
            "route_id": attempt.route_binding.route_id,
            "code": core::CYBER_POLICY_REFUSAL,
            "message": message,
            "final": rerouted,
        }),
    )?];
    if auxiliary {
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

impl Store {
    pub fn continue_provider_task(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| continue_task_provider_tx(tx, task, now))
    }
}

fn continue_task_provider_tx(tx: &Transaction<'_>, task: &str, now: i64) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, task)?;
    let Some(attempt) = state.current_attempt.as_ref() else {
        return Ok(Vec::new());
    };
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("provider")
        || tasks::task_cyber_policy_wait_on(tx, task)?.is_some()
    {
        return Ok(Vec::new());
    }
    let absent = attempt.status == AttemptStatus::Lost
        && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent;
    if !absent
        && (attempt.status != AttemptStatus::Parked
            || attempt.native_work != NativeWorkEvidence::Observed)
    {
        return Ok(Vec::new());
    }
    // Route edits wake the replacement controller. Don't race it by
    // clearing the stop proof for resume or returning an absent start to Ready.
    if !definitions::route_current(tx, &attempt.route_binding)? {
        return Ok(Vec::new());
    }
    continue_settled_task_tx(tx, &state, attempt, false, now)
}

fn continuation_ready_on(
    conn: &Connection,
    task: &str,
    attempt: &TaskAttempt,
    adopted: bool,
) -> Result<bool> {
    let blocked: bool = db!(conn.query_row(
        "SELECT (NOT ?3 AND NOT EXISTS(SELECT 1 FROM task_attempts a
            LEFT JOIN agents g ON g.attempt_id=a.attempt_id
            WHERE a.task_id=?1 AND a.attempt_id=?2
              AND a.native_work='observed' AND a.stop_proof_json IS NOT NULL
              AND (g.id IS NULL OR g.native_ref IS NOT NULL)))
          OR EXISTS(SELECT 1 FROM tasks t WHERE id=?1 AND EXISTS (
            SELECT 1 FROM json_each(t.depends) dep
            WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done'))) ",
        params![task, attempt.id, adopted],
        |row| row.get(0)
    ));
    Ok(!blocked
        && task_account_capacity_blocker_on(conn, &attempt.route_binding.account_id, None)?
            .is_none())
}

fn continue_settled_task_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    attempt: &TaskAttempt,
    retained_route: bool,
    now: i64,
) -> Result<Vec<Event>> {
    let task = state.task_id.as_str();
    let adopted = retained_route && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent;
    let provider_hold =
        provider_holds::task_route_hold_on(tx, &attempt.route_binding)?.map(|(scope, _)| scope);
    if provider_hold.is_some() && (!retained_route || adopted) {
        return Ok(Vec::new());
    }
    // A lost, absent start returns to Ready. Normal claim admission rechecks
    // dependencies and capacity and does not require a prior native session.
    if attempt.status != AttemptStatus::Lost && !continuation_ready_on(tx, task, attempt, adopted)?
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
    let event = if retained_route {
        TaskExecutionEvent::RetainedRouteRechecked {
            scope: scope.clone(),
            provider_held: provider_hold.is_some(),
        }
    } else {
        TaskExecutionEvent::ProviderContinue {
            scope: scope.clone(),
        }
    };
    let transition = reduce_task_execution(state, &event)?;
    let mut events = admission_gate::supersede_provider_gate_tx(tx, task, now)?;
    super::tasks::set_provider_wait_tx(tx, task, provider_hold.as_deref())?;
    events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
    if adopted {
        transitions::renew_parked_attempt_tx(tx, task, attempt, i64::MAX, now)?;
    }
    Ok(events)
}

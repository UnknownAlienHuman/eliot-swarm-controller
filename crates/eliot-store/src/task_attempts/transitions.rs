use super::*;

pub(crate) fn load_task_execution_state_on(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskExecutionState> {
    type StoredTaskState = (String, i64, i64, Option<String>, Option<String>);
    let row: Option<StoredTaskState> = conn
        .query_row(
            "SELECT status,rev,gen,held_reason,current_attempt_id
             FROM tasks WHERE id=?1",
            [task_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((status, rev, generation, held_reason, attempt_id)) = row else {
        return Err(Error::new(ErrorCode::NotFound, "Task not found"));
    };
    let current_attempt = attempt_id
        .map(|id| load_task_attempt_on(conn, task_id, id))
        .transpose()?
        .flatten();
    Ok(TaskExecutionState {
        task_id: task_id.to_owned(),
        status: read_task_enum_value(&status).map_err(sql_error!())?,
        rev,
        r#gen: generation,
        held_reason,
        current_attempt,
        pending_cancel: false,
    })
}

pub(crate) fn load_task_attempt_on(
    conn: &Connection,
    task_id: &str,
    attempt_id: String,
) -> Result<Option<TaskAttempt>> {
    let row = db!(conn.query_row(
        "SELECT gen,authorized_rev,role,n,status,native_work,deadline_ms,route_binding_json,independence
         FROM task_attempts WHERE task_id=?1 AND attempt_id=?2",
        params![task_id,attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?, read_task_enum(row,2)?, row.get(3)?,
            read_task_enum(row,4)?, read_task_enum(row,5)?, row.get(6)?,
            row.get::<_, String>(7)?, row.get::<_, Option<String>>(8)?)),
    ).optional());
    let Some((
        r#gen,
        authorized_rev,
        role,
        n,
        status,
        native_work,
        deadline_ms,
        route,
        independence,
    )) = row
    else {
        return Ok(None);
    };
    Ok(Some(TaskAttempt {
        id: attempt_id,
        task: task_id.to_owned(),
        r#gen,
        authorized_rev,
        role,
        n,
        status,
        native_work,
        deadline_ms,
        independence: independence
            .as_deref()
            .map(read_task_enum_value)
            .transpose()
            .map_err(sql_error!())?,
        route_binding: tasks::decode(&route)?,
    }))
}

pub(crate) fn persist_task_execution_transition_tx(
    tx: &Transaction<'_>,
    transition: &eliot_core::TaskExecutionTransition,
    now: i64,
) -> Result<Vec<Event>> {
    if transition
        .facts
        .iter()
        .any(|fact| matches!(fact, TaskExecutionFact::LaunchApplied { .. }))
        && super::tasks::task_infra_retry_on(tx, &transition.state.task_id)?
            .is_some_and(|retry| retry.kind == tasks::InfraRetryKind::Launch)
    {
        super::tasks::write_task_infra_retry_tx(tx, &transition.state.task_id, None)?;
    }
    let manager_failed = record_manager_exit_tx(tx, transition, now)?;
    super::tasks::apply_task_execution_state_tx(tx, &transition.state, now)?;
    if matches!(
        transition.state.status,
        TaskStatus::Cancelled | TaskStatus::Done
    ) {
        analysis::supersede_task_analysis_tx(
            tx,
            &transition.state.task_id,
            transition.state.rev,
            now,
        )?;
    }
    let attempt = transition.state.current_attempt.as_ref();
    let before = attempt
        .map(|a| capacity::attempt_account_tx(tx, &a.id))
        .transpose()?
        .flatten();
    if let Some(attempt) = attempt {
        // A replacement planned Start reuses this Attempt. Its original route
        // and deadline stay here, and its prepared checkout stays in custody.
        let route_binding = encode_json(&attempt.route_binding)?;
        db!(tx.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
                 native_work,deadline_ms,route_binding_json,created_at,updated_at,independence)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12,?13)
             ON CONFLICT(task_id,gen,attempt_id) DO UPDATE SET status=excluded.status,authorized_rev=excluded.authorized_rev,
                 budget_charge=excluded.budget_charge,native_work=excluded.native_work,updated_at=excluded.updated_at",
            params![attempt.task,attempt.r#gen,attempt.id,attempt.authorized_rev,enum_text(attempt.role)?,attempt.n,
                enum_text(attempt.status)?,"released",enum_text(attempt.native_work)?,
                attempt.deadline_ms,route_binding,now,attempt.independence.map(enum_text).transpose()?],
        ));
    }
    for intent in &transition.intents {
        match intent {
            TaskExecutionIntent::Start { scope } | TaskExecutionIntent::Continue { scope, .. } => {
                let text = match intent {
                    TaskExecutionIntent::Continue { text, .. } => Some(text),
                    _ => None,
                };
                db!(tx.execute(
                    "UPDATE task_attempts SET start_op_id=?2,start_text=?3,
                       stop_op_id=NULL,stop_reason=NULL,stop_proof_json=NULL,wip_json=NULL WHERE attempt_id=?1",
                    params![scope.attempt_id,scope.op_id,text],
                ));
            }
            TaskExecutionIntent::Stop { scope, reason } => {
                db!(tx.execute(
                    "UPDATE task_attempts SET stop_op_id=?2,stop_reason=?3 WHERE attempt_id=?1 AND stop_op_id IS NULL",
                    params![scope.attempt_id,scope.op_id,reason],
                ));
            }
            TaskExecutionIntent::RevisionChanged { scope } => {
                db!(tx.execute(
                    "UPDATE task_attempts SET start_text=?2 WHERE attempt_id=?1",
                    params![
                        scope.attempt_id,
                        format!(
                            "Read the updated .swarm/task.md and continue at revision {}.",
                            scope.rev
                        )
                    ]
                ));
            }
            TaskExecutionIntent::Readback { .. } => {}
        }
    }
    let mut events: Vec<Event> = transition
        .facts
        .iter()
        .map(|fact| {
            let kind = match fact {
                TaskExecutionFact::Claimed { .. } => "task.claimed",
                TaskExecutionFact::ClaimRefused { .. } => "task.claim_blocked",
                TaskExecutionFact::LaunchApplied { .. } => "task.launch_applied",
                TaskExecutionFact::Resumed { .. } => "task.resumed",
                TaskExecutionFact::ProviderHeld { .. } => "task.provider_hold",
                TaskExecutionFact::ProviderContinued { trial: true, .. } => "task.provider_probe",
                TaskExecutionFact::ProviderContinued { trial: false, .. } => "task.hold_lifted",
                TaskExecutionFact::RetainedRouteBlocked { .. } => "task.route_wait",
                TaskExecutionFact::RetainedRouteContinued { .. } => "task.hold_lifted",
                TaskExecutionFact::LaunchFailed { .. } => "task.launch_failed",
                TaskExecutionFact::Cancelled { .. } => "task.cancelled",
                TaskExecutionFact::StopConfirmed { .. } => "task.stop_confirmed",
                TaskExecutionFact::StopUnknown { .. } => "task.stop_unknown",
            };
            insert_task_event(tx, now, kind, &transition.state.task_id, json!(fact))
        })
        .collect::<Result<_>>()?;
    events.extend(manager_failed);
    if let Some(attempt) = attempt {
        events.extend(capacity::released_attempt_tx(tx, &attempt.id, before, now)?);
    }
    Ok(events)
}

fn record_manager_exit_tx(
    tx: &Transaction<'_>,
    transition: &eliot_core::TaskExecutionTransition,
    now: i64,
) -> Result<Option<Event>> {
    let state = &transition.state;
    let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
        attempt.role == AttemptRole::Manager
            && attempt
                .role
                .matches_task(state.status, state.held_reason.as_deref())
            && (attempt.status == AttemptStatus::Stopped
                || (attempt.status == AttemptStatus::Lost
                    && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent))
    }) else {
        return Ok(None);
    };
    if provider_holds::task_route_hold_on(tx, &attempt.route_binding, None)?.is_some() {
        return Ok(None);
    }
    let failed: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
           WHERE t.id=?1 AND t.rev=?2 AND a.attempt_id=?3 AND t.plan_pending_id IS NULL
             AND t.plan_ready=0 AND a.status<>'stopped'
             AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))",
        params![state.task_id, attempt.authorized_rev, attempt.id],
        |row| row.get(0),
    ));
    if !failed {
        return Ok(None);
    }
    infra::retain_aux_failure_tx(tx, attempt, super::tasks::InfraRetryKind::Children, now)?;
    Ok(Some(insert_task_event(
        tx,
        now,
        "task.manager_failed",
        &state.task_id,
        json!({"task_id":state.task_id,"attempt_id":attempt.id}),
    )?))
}

pub(crate) fn task_check_continuation_on(
    _conn: &Connection,
    _task: &str,
    op_id: String,
    text: String,
) -> Result<core::TaskCheckContinuation> {
    Ok(core::TaskCheckContinuation { op_id, text })
}

pub(crate) fn persist_task_result_transition_tx(
    tx: &Transaction<'_>,
    transition: &core::TaskExecutionTransition,
    now: i64,
) -> Result<Vec<Event>> {
    let events = persist_task_execution_transition_tx(tx, transition, now)?;
    Ok(events)
}

/// Require a scope to name the currently authorized, live Task Attempt.
///
/// This check intentionally allows both `claimed/starting` and
/// `running/running`: the first turn can be admitted after the start intent
/// was dispatched but before the native launch acknowledgement arrives.  It
/// is used at the event boundary as well as by fact submission, so stale
/// generation/revision input cannot reach a reducer or become a replay.
pub(crate) fn require_current_task_scope_on(conn: &Connection, scope: &CommandScope) -> Result<()> {
    scope.validate()?;
    let current = conn
        .query_row(
            "SELECT t.rev=?4 AND a.authorized_rev=?4,t.status,a.status,t.held_reason,a.role
             FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
                AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.gen=?2 AND t.current_attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id, scope.rev],
            |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    read_task_enum(row, 1)?,
                    read_task_enum(row, 2)?,
                    row.get::<_, Option<String>>(3)?,
                    read_task_enum::<AttemptRole>(row, 4)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((current_revision, task_status, attempt_status, held_reason, role)) = current else {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task command scope no longer names the current Attempt",
        ));
    };
    if !current_revision {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task command scope no longer names the current revision",
        ));
    }
    if !role.matches_task(task_status, held_reason.as_deref())
        || (scope.r#gen == 0 && role == AttemptRole::Executor)
        || !matches!(
            attempt_status,
            AttemptStatus::Starting | AttemptStatus::Running
        )
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task Attempt is no longer authorized for runtime input",
        ));
    }
    Ok(())
}

pub(super) fn authorize_edited_attempt_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET authorized_rev=?4,updated_at=?5
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND authorized_rev<?4",
        params![
            attempt.task,
            attempt.r#gen,
            attempt.id,
            attempt.authorized_rev,
            now
        ],
    ));

    Ok(())
}
pub(super) fn renew_parked_attempt_tx(
    tx: &Transaction<'_>,
    task: &str,
    attempt: &TaskAttempt,
    ttl: i64,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET deadline_ms=?3 WHERE task_id=?1 AND attempt_id=?2",
        params![task, attempt.id, now.saturating_add(ttl)],
    ));
    Ok(())
}

pub(super) fn bind_workspace_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE task_attempts SET workspace_id='task:'||attempt_id,updated_at=?4
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_id IS NULL",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    )
}

pub(crate) fn task_start_scope_on(conn: &Connection, attempt_id: &str) -> Result<CommandScope> {
    Ok(db!(conn.query_row(
        "SELECT task_id,gen,authorized_rev,start_op_id FROM task_attempts WHERE attempt_id=?1",
        [attempt_id],
        |r| Ok(CommandScope {
            task: r.get(0)?,
            r#gen: r.get(1)?,
            rev: r.get(2)?,
            attempt_id: attempt_id.to_owned(),
            op_id: r.get(3)?
        })
    )))
}

pub(crate) fn agent_task_scope_on(conn: &Connection, agent: i64) -> Result<Option<CommandScope>> {
    let id: Option<String> = db!(conn
        .query_row(
            "SELECT attempt_id FROM agents WHERE id=?1 AND attempt_id IS NOT NULL",
            [agent],
            |r| r.get(0)
        )
        .optional());
    id.map(|id| task_start_scope_on(conn, &id)).transpose()
}

pub(crate) fn task_agent_on(conn: &Connection, attempt_id: &str) -> Result<Option<Agent>> {
    let id: Option<i64> = db!(conn
        .query_row(
            "SELECT id FROM agents WHERE attempt_id=?1",
            [attempt_id],
            |r| r.get(0)
        )
        .optional());
    Ok(id
        .map(|id| load_agent_by_num(conn, id))
        .transpose()?
        .flatten())
}

impl Store {
    pub fn agent_task_scope(&self, agent: i64) -> Result<Option<CommandScope>> {
        agent_task_scope_on(&self.connection, agent)
    }

    pub fn task_agent(&self, attempt_id: &str) -> Result<Option<Agent>> {
        task_agent_on(&self.connection, attempt_id)
    }
}

pub(super) fn record_wip_tx(
    tx: &Transaction<'_>,
    start: &CommandScope,
    encoded: String,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_attempts SET wip_json=?4
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND wip_json IS NULL",
        params![start.task, start.r#gen, start.attempt_id, encoded],
    ));
    if changed == 0 {
        let saved: Option<String> = db!(tx.query_row(
            "SELECT wip_json FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
            params![start.task, start.r#gen, start.attempt_id],
            |row| row.get(0),
        ));
        if saved.as_deref() != Some(encoded.as_str()) {
            return Err(Error::new(ErrorCode::Conflict, "Task WIP plan changed"));
        }
    }
    Ok(())
}

pub(crate) fn request_input_tx(tx: &Transaction<'_>, attempt: &str, text: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET start_text=COALESCE(start_text,?2) WHERE attempt_id=?1",
        params![attempt, text]
    ));
    Ok(())
}
pub(super) fn input_admitted_tx(tx: &Transaction<'_>, attempt: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET start_text=NULL WHERE attempt_id=?1",
        [attempt]
    ));
    Ok(())
}
pub(super) fn writer_ended_tx(tx: &Transaction<'_>, attempt: &str, now: i64) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET stop_proof_json=?2,
         history=CASE WHEN wip_json IS NULL THEN history ELSE
            json_insert(coalesce(history,'{\"wips\":[]}'),'$.wips[#]',json_object(
                'scope',json_object('task',task_id,'gen',gen,'rev',authorized_rev,
                    'attempt_id',attempt_id,'op_id',stop_op_id),
                'status','applied','proof_kind','confirmed_absent','settled_at_ms',?3,
                'parent_oid',wip_json->>'parent','commit_oid',wip_json->>'commit',
                'reference','refs/swarm/wip/'||(wip_json->>'commit'))) END
         WHERE attempt_id=?1",
        params![
            attempt,
            encode_json(&TaskStopProof::ConfirmedAbsent {
                observed_at_ms: now
            })?,
            now
        ]
    ));
    Ok(())
}

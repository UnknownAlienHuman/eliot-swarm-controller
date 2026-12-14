use super::*;

pub(crate) fn load_task_execution_state_on(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskExecutionState> {
    type StoredTaskState = (String, i64, i64, String, Option<String>, Option<String>);
    let row: Option<StoredTaskState> = conn
        .query_row(
            "SELECT status,rev,gen,counters,held_reason,current_attempt_id
             FROM tasks WHERE id=?1",
            [task_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((status, rev, generation, counters, held_reason, attempt_id)) = row else {
        return Err(Error::new(ErrorCode::NotFound, "Task not found"));
    };
    let counters: Value = serde_json::from_str(&counters).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task counters are invalid",
        )
    })?;
    let launch_failures = counters
        .get("launch_failures")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stored Task launch failure counter is invalid",
            )
        })?;
    let current_attempt = attempt_id
        .map(|id| load_task_attempt_on(conn, task_id, id))
        .transpose()?
        .flatten();
    Ok(TaskExecutionState {
        task_id: task_id.to_owned(),
        status: read_task_enum_value(&status).map_err(sql_error!())?,
        rev,
        r#gen: generation,
        launch_failures,
        launch_infra_trial: infra::launch_trial(&counters, rev)?,
        false_done: counters
            .get("false_done")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored Task false_done counter is invalid",
                )
            })?,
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
        route_binding: runtime::decode_runtime_json(&route)?,
    }))
}

pub(crate) fn persist_task_execution_transition_tx(
    tx: &Transaction<'_>,
    transition: &eliot_core::TaskExecutionTransition,
    qualification: Option<&RouteQualificationBinding>,
    now: i64,
) -> Result<Vec<Event>> {
    infra::observe_local_transition_tx(tx, transition, now)?;
    let manager_failed = record_manager_exit_tx(tx, transition, now)?;
    super::tasks::apply_task_execution_state_tx(tx, &transition.state, now)?;
    if transition.state.status == TaskStatus::Cancelled {
        supersede_cancelled_task_dispatches_tx(tx, &transition.state.task_id, now)?;
    }
    corrections::supersede_revoked_corrections_tx(tx, &transition.state.task_id)?;
    if transition
        .state
        .current_attempt
        .as_ref()
        .is_none_or(|attempt| attempt.status != AttemptStatus::Starting)
    {
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-workspace:{}", transition.state.task_id),
            None,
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
             ON CONFLICT(task_id,gen,attempt_id) DO UPDATE SET status=excluded.status,
                 budget_charge=excluded.budget_charge,native_work=excluded.native_work,updated_at=excluded.updated_at",
            params![attempt.task,attempt.r#gen,attempt.id,attempt.authorized_rev,enum_text(attempt.role)?,attempt.n,
                enum_text(attempt.status)?,"released",enum_text(attempt.native_work)?,
                attempt.deadline_ms,route_binding,now,attempt.independence.map(enum_text).transpose()?],
        ));
        let custody_namespace: String = db!(tx.query_row(
            "SELECT namespace FROM custody_binding WHERE singleton=1",
            [],
            |row| row.get(0)
        ));
        db!(tx.execute(
            "INSERT OR IGNORE INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,updated_at)
             VALUES (?1,?2,?3,?4,?5)",
            params![attempt.task,attempt.r#gen,attempt.id,custody_namespace,now],
        ));
        if let Some(binding) = qualification {
            db!(tx.execute(
                "UPDATE task_attempt_custody SET qualification_binding_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND (qualification_binding_json IS NULL OR qualification_binding_json=?4)",
                params![
                    attempt.task,
                    attempt.r#gen,
                    attempt.id,
                    encode_json(binding)?,
                    now
                ],
            ));
        }
    }
    for intent in &transition.intents {
        let (scope, kind, reason) = match intent {
            TaskExecutionIntent::Start { scope } => (scope, TaskIntentKind::Start, None),
            TaskExecutionIntent::Continue { scope, text } => {
                (scope, TaskIntentKind::Start, Some(text.as_str()))
            }
            TaskExecutionIntent::RevisionChanged { scope } => {
                (scope, TaskIntentKind::RevisionChanged, None)
            }
            TaskExecutionIntent::Stop { scope, reason } => {
                (scope, TaskIntentKind::Stop, Some(reason.as_str()))
            }
            TaskExecutionIntent::Readback { scope } => {
                NativeOperation::task(tx, scope, TaskIntentKind::Start)?.transition(
                    tx,
                    CommandState::Unknown,
                    now,
                )?;
                continue;
            }
        };
        let attempt =
            transition.state.current_attempt.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "Task intent has no Attempt")
            })?;
        scope.validate_for(attempt)?;
        // Cancel, owner pause or a late launch receipt can request a stop
        // from Lost. Keep the original pending proof and operation.
        if kind == TaskIntentKind::Stop
            && db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='stop'
               AND state IN ('planned','sending','unknown') AND op_id<>?4)",
                params![scope.task, scope.r#gen, scope.attempt_id, scope.op_id],
                |row| row.get::<_, bool>(0),
            ))
        {
            continue;
        }
        if matches!(intent, TaskExecutionIntent::Continue { .. })
            && attempt.status == AttemptStatus::Starting
        {
            reset_task_resume_custody_tx(tx, scope, now)?;
        }
        insert_task_intent_tx(tx, scope, kind, reason, now)?;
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
    let restarts = super::tasks::record_task_manager_failure_tx(tx, &state.task_id, &attempt.id)?;
    if restarts == Some(3) {
        let next_at = infra::schedule_local_retry_tx(
            tx,
            &state.task_id,
            state.rev,
            super::tasks::InfraRetryKind::Children,
            now,
        )?;
        let wait = core::api::OwnerWait {
            reason: "The manager ended three times without submitting a plan".into(),
            next_step: "Swarm will recheck manager admission after the retry interval.".into(),
            next_at_ms: Some(next_at),
            owner_action: Some(super::tasks::infra_fixed_owner_action(
                &state.task_id,
                state.rev,
            )),
        };
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-manager:{}", state.task_id),
            Some(&wait),
            now,
        )?;
    }
    restarts
        .map(|restarts| {
            insert_task_event(
                tx,
                now,
                "task.manager_failed",
                &state.task_id,
                json!({"task_id":state.task_id,"attempt_id":attempt.id,"aux_restarts":restarts}),
            )
        })
        .transpose()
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
    let events = persist_task_execution_transition_tx(tx, transition, None, now)?;
    Ok(events)
}

fn reset_task_resume_custody_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_attempt_custody SET process_identity_json=NULL,stop_proof_json=NULL,
             turn_id=NULL,turn_start_state=NULL,turn_start_op_id=NULL,updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND stop_proof_json IS NOT NULL
           AND native_scope IS NOT NULL AND native_ref IS NOT NULL",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task continuation requires proven park and a native session",
        ));
    }
    Ok(())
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
pub(super) fn settle_noncurrent_remote_attempt_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Option<Event>> {
    let before = capacity::attempt_account_tx(tx, &scope.attempt_id)?;
    db!(tx.execute(
        "UPDATE task_attempts SET status='stopped',native_work='observed',
            budget_charge=CASE WHEN budget_charge='reserved' THEN 'spent' ELSE budget_charge END,updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND status IN ('starting','running','stopping','lost')",
        params![scope.task,scope.r#gen,scope.attempt_id,now],
    ));
    capacity::released_attempt_tx(tx, &scope.attempt_id, before, now)
}

pub(super) fn settle_task_detector_turn_tx(
    tx: &Transaction<'_>,
    steer: &TaskDetectorSteer,
    turn_id: Option<&str>,
    now: i64,
) -> Result<()> {
    if let Some(turn_id) = turn_id {
        db!(tx.execute(
            "UPDATE task_attempt_custody SET turn_id=?2,updated_at=?3
             WHERE attempt_id=?1 AND turn_id=?4 AND EXISTS (
                SELECT 1 FROM tasks WHERE id=?5 AND rev=?6 AND gen=?7 AND current_attempt_id=?1)",
            params![
                steer.scope.attempt_id,
                turn_id,
                now,
                steer.previous_turn_id,
                steer.scope.task,
                steer.scope.rev,
                steer.scope.r#gen
            ],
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
    intents::supersede_unsent_task_commands(tx, attempt, now)
}

pub(super) fn begin_task_start_tx(
    tx: &Transaction<'_>,
    intent: &TaskRuntimeIntent,
    qualification: &RouteQualificationBinding,
    executable: &RouteExecutableIdentity,
    now: i64,
) -> Result<bool> {
    if !task_start_authority_on(tx, intent, qualification, executable, now)? {
        return Ok(false);
    }
    let scope = &intent.scope;
    if !NativeOperation::task(tx, scope, TaskIntentKind::Start)?.transition(
        tx,
        CommandState::Dispatched,
        now,
    )? {
        return Ok(false);
    }
    let changed = tx
        .execute(
            "UPDATE task_attempt_custody SET qualified_executable_json=?4,updated_at=?5,
                qualification_binding_json=?6
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
            params![
                scope.task,
                scope.r#gen,
                scope.attempt_id,
                encode_runtime_json(executable)?,
                now,
                encode_runtime_json(qualification)?,
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Task qualification custody changed",
        ));
    }
    Ok(true)
}

fn task_start_authority_on(
    tx: &Transaction<'_>,
    intent: &TaskRuntimeIntent,
    qualification: &RouteQualificationBinding,
    executable: &RouteExecutableIdentity,
    now: i64,
) -> Result<bool> {
    let scope = &intent.scope;
    if intent.intent_kind != TaskIntentKind::Start
        || intent.dispatch_state != TaskDispatchState::Planned
        || qualification.target.executable.as_ref() != Some(executable)
        || !matches!(intent.attempt.status, AttemptStatus::Starting)
        || intent
            .workspace
            .as_ref()
            .is_none_or(|workspace| !workspace.ready)
    {
        return Ok(false);
    }
    if !intent.accepts_start_qualification(qualification) {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Task route qualification does not match the retained Attempt",
        ));
    }
    if let Some(preparation) = intent
        .workspace
        .as_ref()
        .and_then(|workspace| workspace.preparation.as_ref())
    {
        crate::cleanup::require_workspace_unreserved(
            tx,
            &preparation.worktree_path,
            Some(&preparation.repo_common_dir),
        )?;
    }
    let current: Option<(TaskStatus, Option<String>, Option<String>)> = tx
            .query_row(
                "SELECT status,current_attempt_id,held_reason FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![scope.task, scope.rev, scope.r#gen],
                |row| Ok((read_runtime_enum_from_row(row, 0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
    let Some((status, attempt_id, held_reason)) = current else {
        return Ok(false);
    };
    if !intent
        .attempt
        .role
        .matches_task(status, held_reason.as_deref())
        || attempt_id.as_deref() != Some(scope.attempt_id.as_str())
        || (status != TaskStatus::Running && intent.attempt.deadline_ms <= now)
    {
        return Ok(false);
    }
    if intent.attempt.role == AttemptRole::Manager {
        require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
    }
    if intent.adopted_attempt {
        Store::require_task_adoption_project_on(tx, scope)?;
    }
    require_bound_executor_start_on(tx, intent)?;
    if intent.attempt.role == AttemptRole::Executor
        && !super::admission_gate::claim_sender_admitted_on(
            tx,
            scope,
            &intent.attempt.route_binding,
        )?
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Executor Gate basis changed before start",
        ));
    }
    let exact = route_qualification_is_exact(tx, intent, qualification, executable)?;
    if !exact {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Task route qualification or account admission changed before dispatch",
        ));
    }
    Ok(true)
}

pub(super) fn retain_task_session(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    native_scope: &str,
    native_ref: &str,
    now: i64,
) -> Result<()> {
    require_native_key(native_scope, "native_scope")?;
    require_native_key(native_ref, "native_ref")?;
    let changed_adoption: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_adoption_receipts
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
               AND (native_scope!=?4 OR native_ref!=?5))",
        params![
            scope.task,
            scope.r#gen,
            scope.attempt_id,
            native_scope,
            native_ref
        ],
        |row| row.get(0),
    ));
    if changed_adoption {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task start receipt does not match its admitted external native session",
        ));
    }
    let matched = db!(tx.execute(
        "UPDATE task_attempt_custody SET native_scope=?4,native_ref=?5,updated_at=?6
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
               AND (native_scope IS NULL OR native_scope=?4)
               AND (native_ref IS NULL OR native_ref=?5)",
        params![
            scope.task,
            scope.r#gen,
            scope.attempt_id,
            native_scope,
            native_ref,
            now
        ],
    ));
    if matched != 1 {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task Attempt does not own this native session identity",
        ));
    }
    Ok(())
}

impl TaskRuntimeIntent {
    pub(crate) fn write_send_receipt(
        &self,
        tx: &Transaction<'_>,
        id: &str,
        state: &str,
        turn: Option<&str>,
        now: i64,
    ) -> Result<bool> {
        let s = &self.scope;
        let prior = &self.initial_turn_op_id;
        Ok(db!(tx.execute(
            "UPDATE task_attempt_custody SET turn_start_op_id=?4,turn_start_state=?5,turn_id=?6,updated_at=?7
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND turn_start_op_id IS ?8
               AND (?5!='sending' OR (native_scope IS NOT NULL AND native_ref IS NOT NULL
                    AND process_identity_json IS NOT NULL AND COALESCE(turn_start_state,'') NOT IN ('sending','unknown')))",
            params![s.task, s.r#gen, s.attempt_id, id, state, turn, now, prior]
        )) == 1)
    }
}

impl Store {
    pub fn mark_task_start_unknown(
        &mut self,
        scope: &CommandScope,
        native_work: NativeWorkEvidence,
        now: i64,
    ) -> Result<Change<bool>> {
        scope.validate()?;
        self.task_write(|tx| Self::mark_task_start_unknown_on(tx, scope, native_work, now))
    }

    pub(super) fn mark_task_start_unknown_on(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        native_work: NativeWorkEvidence,
        now: i64,
    ) -> Result<Change<bool>> {
        if NativeOperation::task(tx, scope, TaskIntentKind::Start)?.transition(
            tx,
            CommandState::Unknown,
            now,
        )? {
            let before = capacity::attempt_account_tx(tx, &scope.attempt_id)?;
            tx.execute(
                "UPDATE task_attempts SET native_work=CASE
                         WHEN native_work='observed' THEN native_work ELSE ?4 END,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![
                    scope.task,
                    scope.r#gen,
                    scope.attempt_id,
                    runtime_enum_text(native_work)?,
                    now
                ],
            )
            .map_err(sql_error!())?;
            let event = super::super::insert_task_event(
                tx,
                now,
                "task.launch_unknown",
                &scope.task,
                serde_json::json!({
                    "task_id": scope.task,
                    "rev": scope.rev,
                    "gen": scope.r#gen,
                    "attempt_id": scope.attempt_id,
                    "operation_id": scope.op_id,
                }),
            )?;
            let mut events = vec![event];
            events.extend(capacity::released_attempt_tx(
                tx,
                &scope.attempt_id,
                before,
                now,
            )?);
            return Ok(Change {
                value: true,
                events,
            });
        }
        Ok(Change::without_events(false))
    }

    pub fn record_task_runtime_process(
        &mut self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
        now: i64,
    ) -> Result<()> {
        scope.validate()?;
        validate_process_identity(identity)?;
        self.task_write(|tx| {
            NativeOperation::task(tx, scope, TaskIntentKind::Start)?
                .require(&[CommandState::Dispatched, CommandState::Unknown])?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT process_identity_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?
                .flatten();
            if let Some(existing) = existing {
                let prior: ProcessIdentity = decode_runtime_json(&existing)?;
                if prior != *identity {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task Attempt already has another recorded process identity",
                    ));
                }
                return Ok(());
            }
            tx.execute(
                "UPDATE task_attempt_custody SET process_identity_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND process_identity_json IS NULL",
                params![
                    scope.task,
                    scope.r#gen,
                    scope.attempt_id,
                    encode_runtime_json(identity)?,
                    now,
                ],
            )
            .map_err(sql_error!())?;
            Ok(())
        })
    }

    pub fn rearm_task_planned_claims_on_boot(&mut self, now: i64) -> Result<usize> {
        self.task_write(|tx| {
            let attempts = tx.prepare_cached(
                "SELECT a.task_id,a.gen,a.attempt_id,t.workflow_rev FROM task_attempts a
                 JOIN tasks t ON t.id=a.task_id AND t.current_attempt_id=a.attempt_id
                 JOIN accepted_definitions w ON w.kind='workflow' AND w.revision=t.workflow_rev
                 JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
                 WHERE (t.status='claimed' OR (a.role='manager' AND t.status='held' AND t.held_reason='children'))
                   AND a.status='starting' AND a.deadline_ms<=?1
                   AND c.claim_deadline_rearmed=0
                   AND EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id AND i.kind='start' AND i.state='planned')
                   AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id AND i.kind='start' AND i.state!='planned')"
            ).map_err(sql_error!())?.query_map([now], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
            }).map_err(sql_error!())?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql_error!())?;
            let mut rearmed = 0;
            for (task, generation, attempt, workflow_rev) in &attempts {
                let workflow = match definitions::workflow_at_revision(tx, *workflow_rev) {
                    Ok(Some(workflow)) => workflow,
                    Ok(None) => continue,
                    Err(error) if definitions::is_definition_decode_failure(&error) => continue,
                    Err(error) => return Err(error),
                };
                let ttl = i64::try_from(workflow.limits.claim_ttl_min).map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "Task claim TTL exceeds Store range")
                })?.saturating_mul(60_000);
                tx.execute(
                    "UPDATE task_attempts SET deadline_ms=?4,updated_at=?5 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![task, generation, attempt, now.saturating_add(ttl), now],
                ).map_err(sql_error!())?;
                tx.execute(
                    "UPDATE task_attempt_custody SET claim_deadline_rearmed=1,updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![task, generation, attempt, now],
                ).map_err(sql_error!())?;
                rearmed += 1;
            }
            Ok(rearmed)
        })
    }
}

pub(super) fn charge_reserved_attempt_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET budget_charge='spent',native_work='observed',updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND budget_charge='reserved'",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    ));
    Ok(())
}

pub(super) fn observe_superseded_turn_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    tx.execute(
                    "UPDATE task_attempts SET native_work='observed',
                         budget_charge=CASE WHEN budget_charge='reserved' THEN 'spent' ELSE budget_charge END,
                         updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id, now],
                ).map_err(sql_error!())?;
    Ok(())
}

pub(super) fn clear_refused_process_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    absent_proof: &str,
    encoded_identity: &str,
    now: i64,
) -> Result<()> {
    let changed = tx
        .execute(
            "UPDATE task_attempt_custody
                     SET process_identity_json=NULL,
                         stop_proof_json=CASE
                           WHEN native_scope IS NOT NULL AND native_ref IS NOT NULL
                             AND stop_proof_json IS NOT NULL
                           THEN stop_proof_json ELSE ?4 END,
                         updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND process_identity_json=?6
                       AND (workspace_id IS NULL OR EXISTS (
                         SELECT 1 FROM workspaces w WHERE w.id=task_attempt_custody.workspace_id
                           AND w.phase IN ('ready','removed')))",
            params![
                scope.task,
                scope.r#gen,
                scope.attempt_id,
                absent_proof,
                now,
                encoded_identity,
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task custody changed before native authentication refusal settled",
        ));
    }
    Ok(())
}

pub(super) fn record_stop_proof_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    encoded: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE task_attempt_custody SET stop_proof_json=?4,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
        params![scope.task, scope.r#gen, scope.attempt_id, encoded, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn clear_recovered_process_tx(
    tx: &Transaction<'_>,
    start: &CommandScope,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE task_attempt_custody SET stop_proof_json=NULL,process_identity_json=NULL,
                       updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
        params![start.task, start.r#gen, start.attempt_id, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn clear_recovered_turn_tx(
    tx: &Transaction<'_>,
    start: &CommandScope,
    stopping_rev: i64,
    interrupted: bool,
    now: i64,
) -> Result<()> {
    // An accepted turn for this revision can be retained on resume.
    // An older turn cannot stand in for the edited card's first turn.
    tx.execute(
                    "UPDATE task_attempt_custody SET turn_start_op_id=NULL,turn_start_state=NULL,
                       turn_id=NULL,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND (?7 OR ((?4 OR EXISTS (
                         SELECT 1 FROM task_runtime_intents i
                         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=?6
                           AND i.kind='revision_changed' AND i.state IN ('planned','sending','unknown','applied')
                       ))
                       AND NOT EXISTS (
                         SELECT 1 FROM task_runtime_intents i
                         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=?6
                           AND i.kind='revision_changed' AND i.state='applied'
                           AND task_attempt_custody.turn_start_op_id='task-turn-' || i.op_id
                       )))",
                    params![start.task, start.r#gen, start.attempt_id, start.rev < stopping_rev, now, stopping_rev,
                        interrupted],
                ).map_err(sql_error!())?;
    Ok(())
}

pub(super) fn rebind_parked_attempt_tx(
    tx: &Transaction<'_>,
    task: &str,
    attempt: &TaskAttempt,
    qualification: &RouteQualificationBinding,
    ttl: i64,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET deadline_ms=?3 WHERE task_id=?1 AND attempt_id=?2",
        params![task, attempt.id, now.saturating_add(ttl)],
    ));
    db!(tx.execute(
            "UPDATE task_attempt_custody SET qualification_binding_json=?3,qualified_executable_json=NULL
             WHERE task_id=?1 AND attempt_id=?2",
            params![task, attempt.id, encode_json(qualification)?],
        ));
    Ok(())
}

pub(super) fn clear_parked_process_tx(
    tx: &Transaction<'_>,
    task: &str,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    // The terminal receipt that led to the Hold remains committed in events.
    // Reset only the dispatch slot on this reaped endpoint.
    db!(tx.execute(
        "UPDATE task_attempt_custody SET stop_proof_json=NULL,process_identity_json=NULL,
            turn_id=NULL,turn_start_op_id=NULL,turn_start_state=NULL,updated_at=?3
         WHERE task_id=?1 AND attempt_id=?2",
        params![task, attempt.id, now],
    ));
    Ok(())
}

pub(super) fn bind_workspace_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE task_attempt_custody SET workspace_id='task:'||attempt_id,updated_at=?4
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_id IS NULL",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    )
}

//! Exact-scope Task runtime outbox and native custody receipts.

use super::*;

mod controller;
pub(super) use super::transitions::begin_task_start_tx;

// A stopping Attempt keeps the exact pending Stop across restarts. Its
// readback retry time controls dispatch independently of this deadline.
// A fresh Stop can postdate the claim deadline. Give it its first
// dispatch, but include interrupted sends and deferred readbacks on boot.
// Project the Task key directly so a single expiry check can seek the
// Task before looking up its latest Start or pending Stop.
pub(super) const TASK_CLAIM_EXPIRATIONS: &str = "
        SELECT i.scope_json, t.id AS task_id, i.op_id, CASE WHEN i.kind='start' AND a.role IN ('reviewer','analyst') THEN a.deadline_ms
            ELSE MAX(a.deadline_ms, COALESCE(CASE WHEN json_valid(i.reason)
                THEN json_extract(i.reason,'$.wait.expire_at_ms') END, 0)) END AS deadline
        FROM tasks t
        JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
        JOIN task_runtime_intents i ON i.op_id=(
          SELECT latest.op_id FROM task_runtime_intents latest
          WHERE latest.task_id=t.id AND latest.gen=t.gen AND latest.attempt_id=a.attempt_id
            AND latest.kind=CASE WHEN a.status='stopping' THEN 'stop' ELSE 'start' END
            AND (latest.kind='start' OR latest.state IN ('planned','sending','unknown'))
          ORDER BY latest.created_at DESC,latest.rev DESC,latest.op_id DESC LIMIT 1)
        WHERE ((a.status='stopping' AND (a.deadline_ms>i.created_at OR i.state IN ('sending','unknown')
                OR CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.retry_at_ms') END IS NOT NULL))
            OR ((t.status='claimed' OR (t.status='held' AND t.held_reason='children' AND a.role='manager'))
                AND a.status='starting')
            OR (t.status='review' AND a.role='reviewer' AND a.status='starting')
            OR (t.status='held' AND t.held_reason='analysis' AND a.role='analyst'
                AND a.status IN ('starting','running')))
          AND i.state IN ('planned','sending','unknown','applied','refused')
          AND NOT EXISTS (SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id)";

pub(super) const TASK_RUNTIME_DISPATCH: &str = "
        WITH dispatch AS (
          SELECT i.scope_json, i.task_id, i.op_id, i.created_at, i.kind, i.state,
                 NOT (i.kind='start' AND i.state='planned') AS control,
                 COALESCE(CASE WHEN json_valid(i.reason)
                     THEN json_extract(i.reason,'$.wait.retry_at_ms') END, CASE
                    WHEN i.kind='revision_changed' AND i.state<>'applied'
                      OR i.kind='start' AND i.state IN ('sending','unknown')
                    THEN i.updated_at+1000
                    ELSE i.updated_at
                 END) AS deadline,
                 CASE
                    WHEN i.kind='stop' THEN 0
                    WHEN i.state IN ('sending','unknown') THEN 1
                    ELSE 2
                 END AS priority
          FROM task_runtime_intents i
          JOIN tasks t ON t.id=i.task_id
          JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
          JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
          WHERE (?3 IS NULL OR i.task_id=?3)
           AND i.task_id NOT IN (SELECT key FROM json_each(?2) WHERE value)
          AND NOT EXISTS (
            SELECT 1 FROM tasks held_gate
            WHERE held_gate.id=i.task_id
              AND i.kind='start' AND i.state='planned'
              AND json_extract(held_gate.gate_wait,'$.retained_start_scope.op_id')=i.op_id
              AND json_extract(held_gate.gate_wait,'$.state')<>'approved'
              AND EXISTS (
                SELECT 1 FROM accepted_definitions workflow
                WHERE workflow.kind='workflow'
                  AND workflow.revision=(SELECT MAX(current.revision) FROM accepted_definitions current WHERE current.kind='workflow')
                  AND json_extract(workflow.definition,'$.gate.claim')='owner'
                  AND json_extract(held_gate.gate_wait,'$.workflow_rev')=workflow.revision
              )
          )
          AND NOT EXISTS (SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id
                AND (i.kind NOT IN ('stop','revision_changed') OR (rr.orphan=1 AND rr.terminal_id IS NULL)))
          AND (
            i.state='planned' AND (i.kind='stop' OR
              (i.kind='start' AND a.status='starting' AND t.current_attempt_id=i.attempt_id AND (
                (a.role='executor' AND t.status IN ('claimed','running'))
                OR (a.role='analyst' AND t.status='held' AND t.held_reason='analysis')
                OR (a.role='manager' AND t.status='held' AND t.held_reason='children')
                OR (a.role='reviewer' AND t.status='review')
              )))
            OR (i.kind='stop' AND i.state IN ('sending','unknown'))
            OR (i.kind='revision_changed' AND i.state IN ('planned','sending','unknown') AND EXISTS (
              SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id
                AND (rr.terminal_id IS NOT NULL OR (rr.orphan=0 AND i.state='planned'))
            ))
            OR (
              i.kind='start' AND i.state IN ('sending','unknown') AND i.rev<t.rev
              AND t.current_attempt_id=i.attempt_id AND t.status IN ('claimed','running')
              AND a.status IN ('starting','running') AND a.authorized_rev=t.rev
            )
            OR (
              i.kind='start' AND i.state IN ('sending','unknown','applied')
              AND a.status IN ('starting','running','stopping','lost')
              AND (CASE WHEN json_valid(i.reason)
                       THEN json_extract(i.reason,'$.wait.recover_start') END = 1
                   OR (c.turn_start_state='confirmed_absent' AND instr(c.turn_start_op_id,'task-turn-')<>1
                       AND a.status='starting' AND a.authorized_rev=i.rev
                       AND t.current_attempt_id=i.attempt_id AND t.rev=i.rev AND t.gen=i.gen))
              AND NOT EXISTS (
                SELECT 1 FROM task_runtime_intents newer
                WHERE newer.task_id=i.task_id AND newer.gen=i.gen AND newer.attempt_id=i.attempt_id
                  AND newer.kind='start'
                  AND (newer.created_at,newer.rev,newer.op_id)>(i.created_at,i.rev,i.op_id)
              )
            )
            OR (
              i.kind='revision_changed' AND i.state IN ('sending','unknown')
              AND c.process_identity_json IS NOT NULL
            )
            OR (
              i.kind='revision_changed' AND i.state IN ('planned','applied')
              AND t.current_attempt_id=i.attempt_id AND t.rev=i.rev AND t.gen=i.gen
              AND t.status IN ('claimed','running') AND a.authorized_rev=i.rev
              AND a.status IN ('starting','running') AND c.process_identity_json IS NOT NULL
              AND (t.status='running' OR a.deadline_ms>?1)
              AND (
                (i.state='planned' AND NOT EXISTS (
                   SELECT 1 FROM task_runtime_intents old
                   WHERE old.task_id=i.task_id AND old.gen=i.gen
                     AND old.attempt_id=i.attempt_id AND old.rev<i.rev
                     AND old.kind IN ('start','revision_changed','readback')
                     AND old.state IN ('planned','sending','unknown')
                ))
                -- Only a legacy revision ACK can still need an initial turn.
                -- A correction is applied by its input receipt. A later Start
                -- replaces the custody turn, not that receipt.
                OR (i.state='applied'
                    AND CASE WHEN json_valid(i.reason)
                        THEN json_extract(i.reason,'$.revision_input') END IS NOT 1
                    AND (c.turn_start_state='confirmed_absent'
                         OR c.turn_start_op_id IS NOT 'task-turn-' || i.op_id)
                    AND NOT EXISTS (
                      SELECT 1 FROM task_runtime_intents newer
                      WHERE newer.attempt_id=i.attempt_id AND newer.kind='start'
                        AND newer.rev=i.rev AND newer.state='applied'
                        AND (newer.created_at,newer.op_id)>(i.created_at,i.op_id)
                    ))
              )
            )
          )
        )";

pub(super) fn load_task_runtime_intent_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskRuntimeIntent>> {
    scope.validate()?;
    let row = conn
        .query_row(
            "SELECT i.scope_json,i.kind,i.state,i.updated_at,i.reason,
                    t.project_id,a.role,a.n,a.authorized_rev,a.status,
                    a.native_work,a.deadline_ms,a.route_binding_json,
                    c.custody_namespace,c.workspace_json,c.workspace_ready,c.workspace_state,
                    c.workspace_process_json,c.qualification_binding_json,c.qualified_executable_json,
                    c.process_identity_json,c.native_scope,c.native_ref,c.turn_id,c.stop_proof_json,
                    w.definition,c.turn_start_op_id,c.turn_start_state,
                    (SELECT scope_json FROM task_runtime_intents si
                      WHERE si.task_id=i.task_id AND si.gen=i.gen AND si.attempt_id=i.attempt_id
                        AND si.kind='start' ORDER BY si.created_at,si.rev,si.op_id LIMIT 1),
                    (SELECT si.scope_json FROM task_runtime_intents si
                      WHERE si.task_id=i.task_id AND si.gen=i.gen AND si.attempt_id=i.attempt_id
                        AND si.kind='start' AND i.kind='stop'
                        AND (CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason')
                                  ELSE i.reason END = 'revision_boundary_timeout'
                             OR (CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason')
                                      ELSE i.reason END = 'owner_stop'
                                 AND si.state IN ('sending','unknown')))
                      ORDER BY si.created_at DESC,si.rev DESC,si.op_id DESC LIMIT 1),
                    a.independence,
                    (i.kind='start' AND i.state IN ('planned','sending','refused')
                     AND c.process_identity_json IS NULL
                     AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL
                     AND COALESCE(c.turn_start_state,'') NOT IN ('sending','unknown')
                     AND EXISTS (
                       SELECT 1 FROM task_runtime_intents s
                       WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                         AND s.kind='stop' AND s.state='confirmed_absent')
                     AND NOT EXISTS (
                       SELECT 1 FROM task_runtime_intents p
                       WHERE p.task_id=i.task_id AND p.gen=i.gen AND p.attempt_id=i.attempt_id
                         AND p.op_id<>i.op_id
                         AND p.kind IN ('start','stop','readback','revision_changed')
                         AND (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned')))),
                    (SELECT s.wip_json FROM task_runtime_intents s
                      WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                        AND s.kind='stop' AND s.state='confirmed_absent'
                      ORDER BY s.created_at DESC,s.op_id DESC LIMIT 1),
                    CASE WHEN ar.start_op_id=i.op_id AND i.kind='start'
                         THEN json_object('native_scope',ar.native_scope,'native_ref',ar.native_ref) END,
                    ar.start_op_id IS NOT NULL
             FROM task_runtime_intents i
             JOIN tasks t ON t.id=i.task_id
             JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
             JOIN task_custody_with_workspace c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
             LEFT JOIN task_adoption_receipts ar ON ar.task_id=i.task_id
                 AND ar.gen=i.gen AND ar.attempt_id=i.attempt_id
             LEFT JOIN export_pending w ON w.task_id=i.task_id AND w.rev=a.authorized_rev
             WHERE i.op_id=?1",
            [&scope.op_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, String>(9)?,
                    row.get::<_, String>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, String>(12)?,
                    row.get::<_, String>(13)?,
                    row.get::<_, Option<String>>(14)?,
                    row.get::<_, bool>(15)?,
                    row.get::<_, String>(16)?,
                    row.get::<_, Option<String>>(17)?,
                    row.get::<_, Option<String>>(18)?,
                    row.get::<_, Option<String>>(19)?,
                    row.get::<_, Option<String>>(20)?,
                    row.get::<_, Option<String>>(21)?,
                    row.get::<_, Option<String>>(22)?,
                    row.get::<_, Option<String>>(23)?,
                    row.get::<_, Option<String>>(24)?,
                    row.get::<_, Option<String>>(25)?,
                    row.get::<_, Option<String>>(26)?,
                    row.get::<_, Option<String>>(27)?,
                    row.get::<_, Option<String>>(28)?,
                    row.get::<_, Option<String>>(29)?,
                    row.get::<_, Option<String>>(30)?,
                    row.get::<_, bool>(31)?,
                    row.get::<_, Option<String>>(32)?,
                    row.get::<_, Option<String>>(33)?,
                    row.get::<_, bool>(34)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((
        scope_json,
        kind,
        dispatch,
        updated_at,
        reason,
        project_id,
        role,
        n,
        authorized_rev,
        status,
        native_work,
        deadline_ms,
        route_binding_json,
        custody_namespace,
        workspace_json,
        workspace_ready,
        workspace_state,
        workspace_process_json,
        qualification_binding_json,
        qualified_executable_json,
        process_identity_json,
        native_scope,
        native_ref,
        turn_id,
        stop_proof_json,
        task_definition_json,
        turn_start_op_id,
        turn_start_state,
        original_start_scope_json,
        recovery_start_scope_json,
        independence,
        retained_resume,
        wip_json,
        external_adoption_json,
        adopted_attempt,
    )) = row
    else {
        return Ok(None);
    };
    let stored_scope: CommandScope = decode_runtime_json(&scope_json)?;
    if stored_scope != *scope {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task runtime operation scope does not match its stored receipt",
        ));
    }
    let route_binding: AcceptedRouteBinding = decode_runtime_json(&route_binding_json)?;
    let attempt = TaskAttempt {
        id: scope.attempt_id.clone(),
        task: scope.task.clone(),
        role: read_runtime_enum(&role)?,
        n,
        r#gen: scope.r#gen,
        authorized_rev,
        route_binding,
        deadline_ms,
        status: read_runtime_enum(&status)?,
        native_work: read_runtime_enum(&native_work)?,
        independence: independence.as_deref().map(read_runtime_enum).transpose()?,
    };
    if !scope_matches_attempt(scope, &attempt) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task runtime receipt is not bound to its Attempt",
        ));
    }
    let workspace = workspace_json
        .map(|workspace_json| {
            let stored: TaskWorkspaceReadback = decode_runtime_json(&workspace_json)?;
            let workspace_scope = original_start_scope_json
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?
                .unwrap_or_else(|| scope.clone());
            Ok::<_, Error>(TaskWorkspaceCustody {
                scope: workspace_scope,
                project_id: project_id.clone(),
                attempt: attempt.clone(),
                preparation: Some(stored.preparation),
                handoff: stored.handoff,
                ready: workspace_ready,
                state: workspace_state.clone(),
                workspace_process: workspace_process_json
                    .as_deref()
                    .map(decode_runtime_json)
                    .transpose()?,
                task_definition: task_definition_json
                    .as_deref()
                    .map(decode_runtime_json)
                    .transpose()?,
                stop_proof: stop_proof_json
                    .as_deref()
                    .map(decode_runtime_json)
                    .transpose()?,
                wip: wip_json.as_deref().map(decode_wip).transpose()?,
            })
        })
        .transpose()?;
    let intent_kind = read_runtime_enum(&kind)?;
    let external_adoption = external_adoption_json
        .as_deref()
        .map(decode_runtime_json)
        .transpose()?;
    let reason = TaskIntentReason::read(reason)?;
    let revision_digest =
        if intent_kind == TaskIntentKind::RevisionChanged && !reason.revision_input {
            match reason.reason {
                Some(ref digest) => {
                    eliot_core::TaskRevisionChangedParams {
                        scope: scope.clone(),
                        task_md_digest: digest.clone(),
                    }
                    .validate()?;
                    Some(digest.clone())
                }
                None if matches!(dispatch.as_str(), "planned" | "superseded") => None,
                None => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task revision intent has no task.md digest",
                    ));
                }
            }
        } else {
            None
        };
    Ok(Some(TaskRuntimeIntent {
        scope: scope.clone(),
        project_id,
        attempt,
        qualification_binding: qualification_binding_json
            .as_deref()
            .map(decode_runtime_json)
            .transpose()?,
        intent_kind,
        dispatch_state: read_runtime_enum(&dispatch)?,
        workspace,
        custody_namespace,
        qualified_executable: qualified_executable_json
            .as_deref()
            .map(decode_runtime_json)
            .transpose()?,
        process_identity: process_identity_json
            .as_deref()
            .map(decode_runtime_json)
            .transpose()?,
        native_scope,
        native_ref,
        retained_resume,
        external_adoption,
        adopted_attempt,
        turn_id,
        initial_turn_op_id: turn_start_op_id,
        initial_turn_state: turn_start_state
            .as_deref()
            .map(read_runtime_enum)
            .transpose()?,
        changed_at_ms: updated_at,
        revision_digest,
        revision_input_operation: reason.revision_input.then(|| {
            reason.retry_turn.as_ref().map_or_else(
                || format!("task-turn-{}", scope.op_id),
                |turn| turn.dispatch_id.clone(),
            )
        }),
        continuation: if intent_kind == TaskIntentKind::Start {
            reason.reason
        } else {
            None
        },
        recovery_deferred: reason.wait.is_some_and(|wait| wait.recover_start),
        recovery_start: recovery_start_scope_json
            .as_deref()
            .map(decode_runtime_json)
            .transpose()?,
        recovery_exit: reason.recovery_exit,
    }))
}

pub(super) fn decode_runtime_json<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task runtime data is invalid",
        )
    })
}

pub(super) fn encode_runtime_json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Task runtime data could not be encoded",
        )
    })
}

pub(super) fn runtime_enum_text(value: impl serde::Serialize) -> Result<String> {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(value)) => Ok(value),
        _ => Err(Error::new(
            ErrorCode::Internal,
            "Task runtime enum could not be encoded",
        )),
    }
}

pub(super) fn read_runtime_enum<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task runtime enum is invalid",
        )
    })
}

pub(super) fn read_runtime_enum_from_row<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    let value: String = row.get(column)?;
    serde_json::from_value(serde_json::Value::String(value)).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

pub(super) fn scope_matches_attempt(scope: &CommandScope, attempt: &TaskAttempt) -> bool {
    scope.rev <= attempt.authorized_rev && scope.validate_owner(attempt).is_ok()
}

pub(super) fn reconcile_edited_start_on(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    attempt: &TaskAttempt,
    start: &CommandScope,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if NativeOperation::task(tx, start, TaskIntentKind::Start)?.transition(
        tx,
        CommandState::Applied,
        now,
    )? {
        events.push(insert_task_event(
            tx,
            now,
            "task.start_reconciled",
            &start.task,
            json!({"scope":start}),
        )?);
    }
    if !matches!(
        attempt.status,
        AttemptStatus::Starting | AttemptStatus::Running
    ) || !matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
        || (state.status == TaskStatus::Claimed && now >= attempt.deadline_ms)
    {
        return Ok(());
    }
    let retained: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
               WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND rev=?4 AND kind='revision_changed'
                 AND state IN ('planned','sending','unknown','applied'))",
            params![attempt.task, attempt.r#gen, attempt.id, state.rev],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !retained {
        let scope = CommandScope {
            op_id: Ulid::generate().to_string(),
            rev: state.rev,
            ..start.clone()
        };
        insert_task_intent_tx(tx, &scope, TaskIntentKind::RevisionChanged, None, now)?;
    }
    Ok(())
}

pub(super) fn route_qualification_is_exact(
    conn: &Connection,
    intent: &TaskRuntimeIntent,
    qualification: &RouteQualificationBinding,
    executable: &RouteExecutableIdentity,
) -> Result<bool> {
    let accepted = &intent.attempt.route_binding;
    let target = &qualification.target;
    if !(target.route_id == accepted.route_id
        && target.harness == accepted.harness
        && target.model == accepted.model
        && target.account_id == accepted.account_id
        && target.process_profile_id == accepted.process_profile_id
        && target.process_profile_rev.as_deref() == Some(accepted.process_profile_rev.as_str())
        && target.executable.as_ref() == Some(executable)
        && intent.check_start_qualification(conn, qualification)?
            == RouteQualificationStatus::Qualified)
    {
        return Ok(false);
    }
    Ok(super::task_account_blocker_on(conn, accepted, Some(&intent.scope))?.is_none())
}

pub(super) fn validate_process_identity(identity: &ProcessIdentity) -> Result<()> {
    if identity.host_boot_id.trim().is_empty() || identity.pid == 0 || identity.start_time == 0 {
        return Err(Error::invalid_field(
            "process_identity",
            "Task process identity",
        ));
    }
    Ok(())
}

pub(super) fn require_native_key(value: &str, field: &str) -> Result<()> {
    require_nonempty(value, field)?;
    if value.len() > 4096 || value.chars().any(char::is_control) {
        return Err(Error::invalid_field(field, "native identity"));
    }
    Ok(())
}

pub(super) fn read_intent_scopes(
    conn: &Connection,
    sql: &str,
    bindings: impl rusqlite::Params,
) -> Result<Vec<CommandScope>> {
    let mut statement = conn.prepare_cached(sql).map_err(sql_error!())?;
    let rows = statement
        .query_map(bindings, |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    rows.map(|row| {
        let raw = row.map_err(sql_error!())?;
        let scope: CommandScope = decode_runtime_json(&raw)?;
        scope.validate()?;
        Ok(scope)
    })
    .collect()
}

pub(super) fn require_bound_executor_start_on(
    conn: &Connection,
    intent: &TaskRuntimeIntent,
) -> Result<()> {
    if intent.attempt.role != AttemptRole::Executor {
        return Ok(());
    }
    let Some(binding) = workspace_binding_on(conn, &intent.scope)? else {
        return Ok(());
    };
    let project = super::projects::project_registration_tx(conn, &intent.project_id)?;
    if !binding.matches_route(&intent.attempt.route_binding)?
        || project
            .as_ref()
            .is_none_or(|project| !binding.matches_project(project))
        || intent.workspace.as_ref().is_none_or(|workspace| {
            workspace
                .preparation
                .as_ref()
                .zip(workspace.comparison_base())
                .is_none_or(|(input, base)| !binding.matches_workspace(input, base))
        })
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Task Start does not match its original launch binding",
        ));
    }
    Ok(())
}

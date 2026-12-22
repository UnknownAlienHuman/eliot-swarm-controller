//! Read-only authority checks for initial scans and explicit local retries.
use super::*;

pub(super) fn first_scan_id(scope: &CommandScope, receipt: &TaskCheckReceipt) -> String {
    format!("secret-scan-first-{}-{}", receipt.job_id, scope.op_id)
}

pub(super) fn scan_scope_is_ready_on(
    conn: &Connection,
    state: &core::TaskExecutionState,
    scope: &CommandScope,
    key: &SecretScanKey,
) -> Result<bool> {
    if !scope_is_current(state, scope) {
        return Ok(false);
    }
    if let Some(authorized) =
        crate::task_attempts::checkpoint::checkpoint_scan_authorized_on(conn, scope, key)?
    {
        return Ok(authorized);
    }
    if state.status == TaskStatus::Checking
        && !matches!(crate::tasks::task_result_on(conn, &scope.task)?,
            Some(TaskResult::Change {scope: current, base, tree, commit, ..})
                if current == *scope && base == key.base && tree == key.tree && commit == key.tip)
    {
        return Ok(false);
    }
    if scan_scope_is_ready(state) {
        return Ok(true);
    }
    if state.status == TaskStatus::Held
        && state.held_reason.as_deref() == Some("infra:cloud_import")
        && state.current_attempt.as_ref().is_some_and(|attempt| {
            attempt.role == eliot_core::AttemptRole::Executor
                && attempt.status == AttemptStatus::Stopped
                && attempt.native_work == core::NativeWorkEvidence::Observed
        })
    {
        return Ok(true);
    }
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("gate:merge")
        || !state.current_attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.status,
                AttemptStatus::Parked | AttemptStatus::Stopped
            )
        })
    {
        return Ok(false);
    }
    // The current Attempt was fenced above and can be the parked Reviewer.
    // The held Gate binds the scan to the frozen Candidate and outgoing Step.
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM integration_steps s JOIN tasks t ON t.id=s.task_id
             WHERE s.id=?1 AND s.task_id=?2 AND s.rev=?3 AND s.gen=?4
               AND s.kind='push_main' AND s.state='planned'
               AND json_extract(t.gate_wait,'$.subject.kind')='merge'
               AND json_extract(t.gate_wait,'$.subject.step_id')=s.id
               AND json_extract(t.gate_wait,'$.subject.candidate')=json_extract(s.input,'$.commit')
               AND json_extract(t.gate_wait,'$.subject.outgoing')=s.new_oid
               AND json_extract(s.input,'$.base')=?5 AND json_extract(s.input,'$.tree')=?6
               AND s.new_oid=?7
        )",
        params![
            scope.op_id,
            scope.task,
            scope.rev,
            scope.r#gen,
            key.base,
            key.tree,
            key.tip
        ],
        |row| row.get(0),
    )))
}

pub(super) fn scan_scope_is_ready(state: &core::TaskExecutionState) -> bool {
    (matches!(
        state.status,
        TaskStatus::Checking | TaskStatus::Queued | TaskStatus::Integrating
    ) || state.status == TaskStatus::Held && state.held_reason.as_deref() == Some("analysis"))
        && state.current_attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.status,
                AttemptStatus::Parked | AttemptStatus::Stopped
            )
        })
        || state.status == TaskStatus::Running
            && state.current_attempt.as_ref().is_some_and(|attempt| {
                attempt.role == eliot_core::AttemptRole::Executor
                    && attempt.status == AttemptStatus::Stopped
                    && attempt.native_work == core::NativeWorkEvidence::Observed
            })
}

/// Reconstruct only a local result-check hold. Analyst and cloud intake
/// can report the same hold reason but do not own this frozen result.
pub(crate) fn local_secret_scan_hold_on(
    conn: &Connection,
    state: &core::TaskExecutionState,
    expected_reason: &str,
) -> Result<Option<(TaskResult, WorkspacePreparationInput)>> {
    let event_kind = match expected_reason {
        "blocked:secret_scan" => "task.secret_scan_finding",
        "infra:secret_scan" => "task.secret_scan_unavailable",
        _ => return Ok(None),
    };
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some(expected_reason)
        || !state.current_attempt.as_ref().is_some_and(|attempt| {
            attempt.role == eliot_core::AttemptRole::Executor
                && matches!(
                    attempt.status,
                    AttemptStatus::Parked | AttemptStatus::Stopped
                )
        })
        || crate::tasks::task_infra_custody_open_on(conn, &state.task_id)?
        || crate::tasks::task_has_open_integration_tx(conn, &state.task_id)?
    {
        return Ok(None);
    }
    let Some(result) = crate::tasks::task_result_on(conn, &state.task_id)? else {
        return Ok(None);
    };
    let TaskResult::Change {
        scope,
        base,
        tree,
        commit,
        check_run_ids: Some(_),
        ..
    } = &result
    else {
        return Ok(None);
    };
    if !scope_is_current(state, scope)
        || ![base, tree, commit]
            .into_iter()
            .all(|oid| core::api::is_git_oid(oid))
    {
        return Ok(None);
    }
    let repository: Option<String> = db!(conn.query_row(
        "SELECT p.repo_common_dir FROM tasks t JOIN project_registrations p ON p.id=t.project_id
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND t.current_attempt_id=?4
           AND t.done_seq>0 AND t.pending_edit_id IS NULL
           AND json_type(t.pending)='array' AND json_array_length(t.pending)=0
           AND EXISTS (
               SELECT 1 FROM events e WHERE e.kind='task.result_change' AND e.source='daemon'
                 AND e.family='task' AND e.seq>t.done_seq
                 AND json_extract(e.data,'$.submission_seq')=t.done_seq
                 AND json_extract(e.data,'$.scope.task')=t.id
                 AND json_extract(e.data,'$.scope.rev')=t.rev
                 AND json_extract(e.data,'$.scope.gen')=t.gen
                 AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id
                 AND json_extract(e.data,'$.scope.op_id')=?5
                 AND (
                     SELECT h.kind=?6 AND json_extract(h.data,'$.scope.op_id')=?5
                            AND json_type(h.data,'$.terminal_id') IS NULL
                     FROM events h
                     WHERE h.kind IN ('task.secret_scan_finding','task.secret_scan_unavailable')
                       AND h.seq>e.seq AND h.source='daemon' AND h.family='task'
                       AND json_extract(h.data,'$.scope.task')=t.id
                       AND json_extract(h.data,'$.scope.rev')=t.rev
                       AND json_extract(h.data,'$.scope.gen')=t.gen
                       AND json_extract(h.data,'$.scope.attempt_id')=t.current_attempt_id
                     ORDER BY h.seq DESC LIMIT 1
                 )
           )",
        params![scope.task,scope.rev,scope.r#gen,scope.attempt_id,scope.op_id,event_kind],
        |row| row.get(0),
    ).optional());
    let Some(repository) = repository else {
        return Ok(None);
    };
    let input = task_scope_workspace_on(conn, scope)?;
    if input.base_oid != *base
        || core::workspace_path_key(&input.repo_common_dir) != core::workspace_path_key(&repository)
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "The secret scan hold Workspace base or registered repository changed",
        ));
    }
    Ok(Some((result, input)))
}

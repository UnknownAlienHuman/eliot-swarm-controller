use super::*;

// Use the same evidence fence in controller discovery and at the writer.
// Claim advances gen before Start reads its predecessor. Keep the last
// executor until a later executor actually has a ready checkout.
macro_rules! released_task_workspace {
    () => {
        "((t.status IN ('done','cancelled') OR
            (c.gen<t.gen AND (a.role<>'executor' OR EXISTS (
                SELECT 1 FROM task_attempts newer
                JOIN workspaces nw ON nw.id=newer.workspace_id
                WHERE newer.task_id=c.task_id AND newer.gen>c.gen AND newer.gen<=t.gen
                  AND newer.role='executor' AND nw.phase='ready'
                  AND nw.agent IS NULL AND nw.target_generation=newer.gen))
              AND NOT EXISTS (SELECT 1 FROM task_analysis_subjects s
                WHERE s.task_id=c.task_id AND s.closed_at IS NULL
                  AND c.attempt_id IN (s.executor_attempt_id,s.analyst_attempt_id))))
          AND NOT EXISTS (SELECT 1 FROM integration_steps pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.kind<>'cleanup'
              AND pending.state IN ('planned','sending','unknown'))
          AND NOT EXISTS (SELECT 1 FROM check_runs r
            WHERE r.task_id=c.task_id AND r.gen=c.gen AND r.attempt_id=c.attempt_id
              AND r.status IN ('queued','running')))"
    };
}

pub(crate) const RELEASED_TASK_WORKSPACE: &str = released_task_workspace!();

// A parked row has no deadline; exclude it before MIN(deadline) and keep
// all recovery and restart-clean ownership in the original projection.
macro_rules! ordinary_cleanup_park {
    ($outcome:literal) => {
        concat!(
            "(j.state IS 'planned' AND j.outcome IS '",
            $outcome,
            "'
           AND j.sender_armed IS 0 AND j.sender_process IS NULL
           AND json_extract(j.admissions,'$.restart_clean_release') IS NULL
           AND json_extract(j.admissions,'$.gate') IS NULL)"
        )
    };
}

macro_rules! cleanup_outside_root_filter {
    () => {
        concat!(
            " AND NOT (",
            ordinary_cleanup_park!("workspace_outside_root"),
            "
           AND json_extract(j.admissions,'$.outside_root.root') IS :cleanup_root
           AND json_extract(j.admissions,'$.outside_root.path')
               IS json_extract(c.workspace_json,'$.worktree_path'))"
        )
    };
}

// A wait that asks the Owner for an action has no timer: the row below
// is parked while its stored Owner wait names this same outcome with an
// action to take. The deadline and dispatch queries share this test.
macro_rules! cleanup_fact_wait {
    () => {
        concat!(
            "(json_extract(t.counters,'$.waits.task-cleanup:' || c.attempt_id || '.value.reason')",
            " IS 'task_cleanup_' || j.outcome",
            " AND json_extract(t.counters,'$.waits.task-cleanup:' || c.attempt_id || '.value.owner_action') IS NOT NULL)"
        )
    };
}

pub(crate) const CLEANUP_FACT_WAIT: &str = cleanup_fact_wait!();

// A current Owner gate is parked out of selection: the decision itself
// retries the step. A stale gate stays selected and due.
macro_rules! cleanup_gate_park {
    () => {
        concat!(
            " AND NOT (",
            "j.state IS 'planned' AND j.outcome IS 'gate'",
            " AND json_extract(j.admissions,'$.effect') IS NOT 'remove_worktree'",
            " AND c.updated_at<=j.updated_at",
            " AND json_extract(j.admissions,'$.gate.view.rev') IS t.rev",
            " AND json_extract(j.admissions,'$.gate.view.gen') IS t.gen",
            " AND json_extract(j.admissions,'$.gate.view.policy_rev') IS COALESCE(t.policy_rev,0)",
            " AND json_extract(j.admissions,'$.gate.view.workflow_rev') IS",
            " (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow'))"
        )
    };
}

macro_rules! custody_blocked_cleanup {
    () => {
        concat!(
            "(",
            ordinary_cleanup_park!("agent_not_quiescent"),
            " AND j.sender_started IS 0 AND EXISTS (SELECT 1 FROM task_attempts active WHERE active.attempt_id=c.attempt_id AND active.status IN ('starting','running','stopping')))"
        )
    };
}

pub(crate) const CUSTODY_BLOCKED_CLEANUP: &str = custody_blocked_cleanup!();

// The Start scope is a pure function of the Attempt row itself:
// task_assignment_history derives its 'start' rows 1:1 from task_attempts
// (scope_json = json_object of the Attempt's own columns, present exactly
// when start_op_id IS NOT NULL). Joining that view back on the correlated
// first-Start subquery forced SQLite to materialize the whole history and
// build a transient op_id index on every call (measured 29 ms vs 0.1 ms
// per Task on the M33 database copy, M34). Admission binds the exact
// receipt by key and rechecks the same live cleanup predicates.
macro_rules! task_workspace_cleanups {
    () => {
        concat!("
    SELECT json_object('task',a.task_id,'gen',a.gen,'attempt_id',a.attempt_id,
               'op_id',a.start_op_id,'rev',a.authorized_rev) AS scope_json,
           c.task_id,j.id,j.state,t.rev,
           CASE WHEN j.state='planned'
                THEN json_extract(j.admissions,'$.effect','$.removal_wip.commit')
                ELSE j.state END AS dispatch_phase,
           CASE WHEN j.id IS NULL THEN c.updated_at
                WHEN ", ordinary_cleanup_park!("workspace_outside_root"), " THEN j.updated_at
                -- A still-selected gate row has a stale Gate and must be
                -- tried now: the decision supersedes it and opens a new one
                -- or removes the branch. A current Gate never reaches this
                -- arm; it is parked out of selection above.
                WHEN j.state='planned' AND (
                    j.outcome IS NULL
                    OR j.outcome='gate'
                ) THEN j.updated_at
                -- A wait that asks the Owner for an action has no timer:
                -- the row waits while its stored Owner wait names this
                -- same outcome with an action to take. It wakes on a new
                -- Task event, daemon restart or cleanup command instead
                -- of retrying every 30 s.
                WHEN j.state IN ('planned','unknown')
                     AND ", cleanup_fact_wait!(), " THEN j.updated_at
                WHEN j.state='planned' AND j.outcome='agent_not_quiescent'
                     AND c.updated_at>j.updated_at THEN c.updated_at
                ELSE j.updated_at+30000 END AS deadline
    FROM task_custody_with_workspace c
    JOIN tasks t ON t.id=c.task_id
    JOIN task_attempts a ON a.task_id=c.task_id AND a.gen=c.gen AND a.attempt_id=c.attempt_id
    LEFT JOIN integration_steps j ON j.id=(
        SELECT s.id FROM integration_steps s WHERE s.task_id=t.id AND s.gen=c.gen AND s.kind='cleanup'
          AND json_extract(s.input,'$.scope.attempt_id')=c.attempt_id
          AND NOT (s.state='cancelled' AND s.outcome IS 'restart_clean_authority_invalid')
          AND json_extract(s.admissions,'$.effect') IS NOT 'remove_remote_branch'
        ORDER BY (s.state IN ('planned','sending','unknown')) DESC,s.updated_at DESC,s.id DESC LIMIT 1)
    WHERE c.workspace_json IS NOT NULL AND c.workspace_state<>'removed'
      AND a.start_op_id IS NOT NULL
      AND (", released_task_workspace!(), " OR EXISTS (
        SELECT 1 FROM integration_steps retained
        WHERE retained.id=j.id AND retained.kind='cleanup'
          AND retained.state IN ('planned','sending','unknown','failed')
          AND json_extract(retained.admissions,'$.restart_clean_release') IS NOT NULL
      ) OR EXISTS (
        SELECT 1 FROM task_attempts successor
        JOIN task_assignment_history next_start ON next_start.task_id=successor.task_id
          AND next_start.gen=successor.gen AND next_start.attempt_id=successor.attempt_id
          AND next_start.kind='start' AND next_start.state='planned' AND next_start.rev=t.rev
        JOIN task_custody_with_workspace successor_c ON successor_c.task_id=successor.task_id
          AND successor_c.gen=successor.gen AND successor_c.attempt_id=successor.attempt_id
        JOIN task_admissions launch ON launch.id=t.id AND launch.task_id=t.id
          AND launch.method='task.create_from_bound_launch'
        WHERE successor.task_id=t.id AND successor.gen=t.gen
          AND successor.attempt_id=t.current_attempt_id AND successor.role='executor'
          AND successor.status='starting' AND successor.authorized_rev=t.rev
          AND successor_c.workspace_json IS NULL
          AND t.status IN ('claimed','running')
          AND c.gen<successor.gen AND c.workspace_ready=1 AND c.workspace_state='ready'
          AND json_extract(launch.receipt,'$.binding.branch') IS NOT NULL
          AND json_extract(c.workspace_json,'$.requested_branch')=
              json_extract(launch.receipt,'$.binding.branch')
          AND (json_extract(c.workspace_json,'$.base_oid')=
              json_extract(launch.receipt,'$.binding.base_oid')
              OR (json_extract(launch.receipt,'$.binding.base_oid') IS NULL
              AND json_extract(c.workspace_json,'$.base_oid') IS NOT NULL))
          AND (a.status IN ('stopped','parked') OR
               (a.status='lost' AND a.native_work='confirmed_absent'
                AND json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'))
          AND c.stop_proof_json IS NOT NULL
          AND ((json_extract(c.stop_proof_json,'$.kind')='process_exited'
                AND json_extract(c.stop_proof_json,'$.identity.host_boot_id')=json_extract(c.process_identity_json,'$.host_boot_id')
                AND json_extract(c.stop_proof_json,'$.identity.pid')=json_extract(c.process_identity_json,'$.pid')
                AND json_extract(c.stop_proof_json,'$.identity.start_time')=json_extract(c.process_identity_json,'$.start_time'))
            OR (json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'
                AND c.process_identity_json IS NULL))
          AND EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=t.id AND s.gen>=c.gen AND s.gen<successor.gen
              AND s.executor_attempt_id=c.attempt_id
              AND s.closed_at IS NOT NULL
              AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
              AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
                SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
                  AND json_extract(e.data,'$.scope.task')=s.task_id
                  AND json_extract(e.data,'$.scope.gen')=s.gen
                  AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
                  AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
                  AND json_extract(e.data,'$.status')='ready')))
          AND NOT EXISTS (SELECT 1 FROM task_assignment_history pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.attempt_id=c.attempt_id
              AND pending.kind IN ('start','stop','readback','revision_changed')
              AND pending.state IN ('planned','sending','unknown'))
      ))
      AND (j.id IS NULL OR j.state NOT IN ('done','cancelled'))
", cleanup_outside_root_filter!(), " AND NOT ", custody_blocked_cleanup!(), cleanup_gate_park!())
    };
}

pub(crate) const TASK_WORKSPACE_CLEANUPS: &str = task_workspace_cleanups!();

/// An active replacement may release its exact stopped predecessor only after
/// the accepted restart_clean resolution, while the replacement Start remains
/// planned. The ordinary cleanup journal still supplies the external-effect
/// sender fence and its archive/worktree/branch readbacks.
pub(crate) fn task_restart_clean_release_eligible_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    task_rev: i64,
) -> Result<bool> {
    prior_scope.validate()?;
    let Some(workspace) = Store::task_workspace_custody_on(conn, prior_scope)? else {
        return Ok(false);
    };
    if workspace.scope != *prior_scope
        || !workspace.ready
        || workspace.attempt.role != AttemptRole::Executor
        || !launch::task_writer_stopped_on(conn, &prior_scope.attempt_id)?
    {
        return Ok(false);
    }
    let Some(input) = workspace.preparation.as_ref() else {
        return Ok(false);
    };
    let binding = super::tasks::task_launch_binding_on(conn, &prior_scope.task)?;
    let Some(binding) = binding else {
        return Ok(false);
    };
    if binding.branch.is_none() || !binding.matches_workspace(input, &input.base_oid) {
        return Ok(false);
    }

    let current: Option<(i64, i64, String, String, Option<String>)> = db!(conn
        .query_row(
            "SELECT t.rev,t.gen,t.current_attempt_id,t.status,
           (SELECT i.scope_json FROM task_assignment_history i
            WHERE i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=t.current_attempt_id
              AND i.kind='start' AND i.state='planned' AND i.rev=t.rev
            ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1)
         FROM tasks t WHERE t.id=?1",
            [&prior_scope.task],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?
            )),
        )
        .optional());
    let Some((rev, generation, attempt_id, status, Some(scope_json))) = current else {
        return Ok(false);
    };
    if rev != task_rev
        || generation <= prior_scope.r#gen
        || !matches!(status.as_str(), "claimed" | "running")
    {
        return Ok(false);
    }
    let replacement_scope: CommandScope = tasks::decode(&scope_json)?;
    if replacement_scope.task != prior_scope.task
        || replacement_scope.rev != rev
        || replacement_scope.r#gen != generation
        || replacement_scope.attempt_id != attempt_id
    {
        return Ok(false);
    }
    let Some(replacement) = load_task_attempt_on(
        conn,
        &replacement_scope.task,
        replacement_scope.attempt_id.clone(),
    )?
    else {
        return Ok(false);
    };
    if replacement.role != AttemptRole::Executor
        || replacement.status != AttemptStatus::Starting
        || replacement.authorized_rev != rev
        || Store::task_workspace_custody_on(conn, &replacement_scope)?.is_some()
        || !analysis::restart_clean_applied_on(conn, &replacement_scope, prior_scope.r#gen)?
    {
        return Ok(false);
    }
    let exact_verdict: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen>=?2 AND s.gen<?4 AND s.executor_attempt_id=?3
           AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean')",
        params![
            prior_scope.task,
            prior_scope.r#gen,
            prior_scope.attempt_id,
            replacement_scope.r#gen
        ],
        |row| row.get(0),
    ));
    if !exact_verdict {
        return Ok(false);
    }
    let open_effect: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_assignment_history i
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3
           AND i.kind IN ('start','stop','readback','revision_changed')
           AND i.state IN ('planned','sending','unknown'))",
        params![prior_scope.task, prior_scope.r#gen, prior_scope.attempt_id],
        |row| row.get(0),
    ));
    Ok(!open_effect)
}

/// Immutable authority captured when an active restart-clean cleanup step is
/// first planned. Later Task edits may supersede its Start, but cannot erase
/// the exact accepted verdict that authorized release of this predecessor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskRestartCleanReleaseAuthorization {
    pub(crate) successor_scope: CommandScope,
    pub(crate) analysis_gen: i64,
    pub(crate) analyst_attempt_id: String,
    pub(crate) verdict_id: String,
}

pub(crate) fn task_restart_clean_release_authorization_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    task_rev: i64,
) -> Result<Option<TaskRestartCleanReleaseAuthorization>> {
    if !task_restart_clean_release_eligible_on(conn, prior_scope, task_rev)? {
        return Ok(None);
    }
    let successor_scope_json: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM tasks t JOIN task_assignment_history i
           ON i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND t.rev=?2 AND t.status IN ('claimed','running')
           AND i.kind='start' AND i.state='planned' AND i.rev=t.rev
         ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1",
            params![prior_scope.task, task_rev],
            |row| row.get::<_, String>(0),
        )
        .optional());
    let Some(successor_scope_json) = successor_scope_json else {
        return Ok(None);
    };
    let successor_scope: CommandScope = tasks::decode(&successor_scope_json)?;
    let verdict: Option<(i64, String, String)> = db!(conn
        .query_row(
            "SELECT s.gen,s.analyst_attempt_id,json_extract(s.verdict,'$.request.id')
         FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen>=?2 AND s.gen<?3 AND s.executor_attempt_id=?4
           AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
           AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
             SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
               AND json_extract(e.data,'$.scope.task')=s.task_id
               AND json_extract(e.data,'$.scope.gen')=s.gen
               AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
               AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
               AND json_extract(e.data,'$.status')='ready'))
         ORDER BY s.gen DESC LIMIT 1",
            params![
                prior_scope.task,
                prior_scope.r#gen,
                successor_scope.r#gen,
                prior_scope.attempt_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((analysis_gen, analyst_attempt_id, verdict_id)) = verdict else {
        return Ok(None);
    };
    Ok(Some(TaskRestartCleanReleaseAuthorization {
        successor_scope,
        analysis_gen,
        analyst_attempt_id,
        verdict_id,
    }))
}

pub(crate) fn task_restart_clean_release_authorization_valid_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    authorization: &TaskRestartCleanReleaseAuthorization,
) -> Result<bool> {
    prior_scope.validate()?;
    authorization.successor_scope.validate()?;
    if authorization.successor_scope.task != prior_scope.task
        || authorization.successor_scope.r#gen <= prior_scope.r#gen
        || authorization.analyst_attempt_id.is_empty()
        || authorization.verdict_id.is_empty()
    {
        return Ok(false);
    }
    let Some(workspace) = Store::task_workspace_custody_on(conn, prior_scope)? else {
        return Ok(false);
    };
    if workspace.scope != *prior_scope
        || !workspace.ready
        || workspace.attempt.role != AttemptRole::Executor
        || !launch::task_writer_stopped_on(conn, &prior_scope.attempt_id)?
    {
        return Ok(false);
    }
    let Some(input) = workspace.preparation.as_ref() else {
        return Ok(false);
    };
    let Some(binding) = super::tasks::task_launch_binding_on(conn, &prior_scope.task)? else {
        return Ok(false);
    };
    if binding.branch.is_none() || !binding.matches_workspace(input, &input.base_oid) {
        return Ok(false);
    }
    let successor = &authorization.successor_scope;
    if Store::task_workspace_custody_on(conn, successor)?.is_some()
        || !analysis::restart_clean_applied_on(
            conn,
            &authorization.successor_scope,
            prior_scope.r#gen,
        )?
    {
        return Ok(false);
    }
    let verdict_is_exact_and_applied: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen=?2 AND s.analyst_attempt_id=?3
           AND s.executor_attempt_id=?4 AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.id')=?5
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
           AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
             SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
               AND json_extract(e.data,'$.scope.task')=s.task_id
               AND json_extract(e.data,'$.scope.gen')=s.gen
               AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
               AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
               AND json_extract(e.data,'$.status')='ready'))) ",
        params![
            prior_scope.task,
            authorization.analysis_gen,
            authorization.analyst_attempt_id,
            prior_scope.attempt_id,
            authorization.verdict_id
        ],
        |row| row.get(0),
    ));
    let open_effect: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_assignment_history i
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3
           AND i.kind IN ('start','stop','readback','revision_changed')
           AND i.state IN ('planned','sending','unknown'))",
        params![prior_scope.task, prior_scope.r#gen, prior_scope.attempt_id],
        |row| row.get(0),
    ));
    Ok(verdict_is_exact_and_applied && !open_effect)
}

#[cfg(test)]
#[test]
fn outside_root_filter_does_not_park_recovery_or_restart_clean() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    let sql = concat!(
        "WITH j(state,outcome,admissions,sender_armed,sender_process,updated_at) AS
              (VALUES (?1,'workspace_outside_root',?2,?4,NULL,10)),
              c(workspace_json) AS (VALUES (json_object('worktree_path',?3)))
         SELECT CASE WHEN ",
        ordinary_cleanup_park!("workspace_outside_root"),
        "
                   THEN j.updated_at ELSE j.updated_at+30000 END FROM j,c WHERE true",
        cleanup_outside_root_filter!()
    );
    let evaluate = |state: &str, authority: Option<&str>, new_path: &str, root: &str, armed| {
        let mut admissions = serde_json::json!({
            "outside_root":{"root":"/old/worktrees","path":"/current/w"}
        });
        if let Some(authority) = authority {
            admissions[authority] = serde_json::json!({"proof":"retained"});
        }
        rusqlite::OptionalExtension::optional(db.query_row(
            sql,
            rusqlite::params![state, admissions.to_string(), new_path, armed, root],
            |row| row.get::<_, i64>(0),
        ))
        .unwrap()
    };
    assert_eq!(
        evaluate("planned", None, "/current/w", "/old/worktrees", 0),
        None
    );
    assert_eq!(
        evaluate("planned", None, "/current/w", "/current/worktrees", 0),
        Some(10)
    );
    assert_eq!(
        evaluate("planned", None, "/new/path", "/old/worktrees", 0),
        Some(10)
    );
    for state in ["unknown", "sending"] {
        assert_eq!(
            evaluate(state, None, "/current/w", "/old/worktrees", 0),
            Some(30_010)
        );
    }
    for authority in ["restart_clean_release", "gate"] {
        assert_eq!(
            evaluate(
                "planned",
                Some(authority),
                "/current/w",
                "/old/worktrees",
                0
            ),
            Some(30_010)
        );
    }
    assert_eq!(
        evaluate("planned", None, "/current/w", "/old/worktrees", 1),
        Some(30_010)
    );
}

use super::*;

pub(crate) const TASK_GATE_DECIDE: &str = "task.gate.decide";

pub(crate) fn require_open_task_gate(
    request: &TaskGateDecisionRequest,
    gate: &TaskGateView,
) -> Result<()> {
    if request.task_id == gate.task_id
        && request.gate_id == gate.id
        && request.expected_rev == gate.rev
        && gate.state == TaskGateState::Open
    {
        return Ok(());
    }
    Err(stale_task_gate())
}

pub(crate) fn stale_task_gate() -> Error {
    Error::new(
        ErrorCode::StaleSubject,
        "Gate changed. Read the current Task Gate.",
    )
}

pub(crate) fn open_task_gate_on(
    conn: &Connection,
    task: &TaskSummary,
    workflow_rev: i64,
    subject: TaskGateSubject,
) -> Result<TaskGateView> {
    Ok(TaskGateView {
        id: ulid::Ulid::generate().to_string(),
        task_id: task.task_id.clone(),
        rev: task.rev,
        r#gen: task.r#gen,
        workflow_rev,
        policy_rev: task_gate_policy_revision(conn, &task.task_id)?,
        subject,
        state: TaskGateState::Open,
    })
}

pub(crate) fn task_gate_policy_revision(conn: &Connection, task: &str) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(policy_rev,0) FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

pub(crate) fn task_gate_event(
    tx: &Transaction<'_>,
    gate: &TaskGateView,
    kind: &str,
    now: i64,
) -> Result<Event> {
    insert_task_event(
        tx,
        now,
        kind,
        &gate.task_id,
        json!({"task_id":gate.task_id,"gate_id":gate.id,"rev":gate.rev,"gen":gate.r#gen,"subject":gate.subject}),
    )
}

// Keep Tasks before integration_steps in SQLite's join order. Only a review
// with a reserved ticket needs a lookup of the exact step in its result.
pub(super) const REBASED_REVIEW_RESERVATIONS: &str = "
    SELECT t.id,s.common_dir,s.updated_at AS reserved_at,
           60000*json_extract(workflow.definition,'$.limits.review_ttl_min') AS ttl
    FROM tasks t
    CROSS JOIN integration_steps s ON s.id=json_extract(t.result,'$.scope.op_id')
      AND s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
    JOIN accepted_definitions workflow ON workflow.kind='workflow'
      AND workflow.revision=json_extract(t.result,'$.workflow_rev')
    WHERE t.status='review' AND t.queue_ticket>0
      AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'";

pub(crate) fn rebased_review_deadline(conn: &Connection, task: &str) -> Result<Option<i64>> {
    conn.prepare_cached(&format!(
        "SELECT reserved_at,ttl FROM ({REBASED_REVIEW_RESERVATIONS}) WHERE id=?1"
    ))
    .map_err(sql_error!())?
    .query_row([task], |row| {
        Ok(row.get::<_, i64>(0)?.saturating_add(row.get(1)?))
    })
    .optional()
    .map_err(sql_error!())
}

/// Read the frozen result written by completion or by the assigned reviewer.
/// The older Gate records retain the same result and id without an outer view.
pub(crate) fn review_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT gate_wait FROM tasks WHERE id=?1 AND status='held'
           AND (held_reason='gate:accept_review' OR (held_reason='gate'
                AND json_extract(gate_wait,'$.subject.kind')='report'
                AND json_extract(gate_wait,'$.author_attempt_id') IS NULL))
           AND json_extract(gate_wait,'$.kind')='accept_review'
           AND json_extract(gate_wait,'$.rev')=rev AND json_extract(gate_wait,'$.gen')=gen
           AND json_extract(gate_wait,'$.workflow_rev')=COALESCE(workflow_rev,creation_workflow_rev)
           AND COALESCE(json_extract(gate_wait,'$.policy_rev'),0)=COALESCE(policy_rev,0)",
            [task],
            |row| row.get(0),
        )
        .optional());
    #[derive(serde::Deserialize)]
    struct ReviewGate {
        id: String,
        rev: i64,
        r#gen: i64,
        workflow_rev: i64,
        policy_rev: Option<i64>,
        subject: core::api::TaskVerdictSubject,
        author_attempt_id: Option<String>,
    }
    let Some(raw) = raw else { return Ok(None) };
    let gate: ReviewGate = decode(&raw)?;
    let verdict_id = gate.author_attempt_id.map(|_| gate.id.clone());
    Ok(Some(TaskGateView {
        id: gate.id,
        task_id: task.to_owned(),
        rev: gate.rev,
        r#gen: gate.r#gen,
        workflow_rev: gate.workflow_rev,
        policy_rev: gate.policy_rev.unwrap_or_default(),
        subject: TaskGateSubject::AcceptReview {
            result: gate.subject,
            verdict_id,
        },
        state: TaskGateState::Open,
    }))
}

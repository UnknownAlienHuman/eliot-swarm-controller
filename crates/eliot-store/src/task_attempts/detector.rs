//! A Task only decides whether the Agent reported the assigned result.
use super::*;
use crate::tasks::{MISSING_REPORT_STOP, PENDING_TASK_DONE};
use eliot_core::{TaskBlocker, TaskDetectorCounters, TaskResultTransition};
pub(super) fn pending_done(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} AND t.id=?1)"),
        [task],
        |row| row.get(0),
    )))
}
fn running_attempt<'a>(
    state: &'a core::TaskExecutionState,
    scope: &CommandScope,
) -> Option<&'a core::TaskAttempt> {
    state.current_attempt.as_ref().filter(|attempt| {
        attempt
            .role
            .matches_task(state.status, state.held_reason.as_deref())
            && state.rev == scope.rev
            && attempt.status == AttemptStatus::Running
            && scope.validate_for(attempt).is_ok()
    })
}
pub(in crate::task_attempts) fn read_detector_counters(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskDetectorCounters> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(json_extract(counters,'$.no_progress_turns'),0),
                COALESCE(json_extract(counters,'$.no_progress'),0),
                COALESCE(json_extract(counters,'$.stop_blocks'),0),
                COALESCE(json_extract(counters,'$.cant'),0)
         FROM tasks WHERE id=?1",
        [task_id],
        |row| Ok(TaskDetectorCounters {
            no_progress_turns: row.get(0)?,
            no_progress: row.get(1)?,
            stop_blocks: row.get(2)?,
            cant: row.get(3)?,
        }),
    )))
}

pub(super) fn bind_blocker_turn(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    data: &mut Value,
) -> Result<()> {
    if let Some(agent) = task_agent_on(tx, &scope.attempt_id)? {
        data["turn_id"] = json!(agent.active_turn);
    }
    Ok(())
}

/// Only an unresolved assignment needs another worker. A submitted result
/// still belongs to the result controller, even if its Agent has since exited.
pub(crate) fn lost_assignment_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    unknown_review: bool,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = running_attempt(&state, scope) else {
        return Ok(Vec::new());
    };
    let stop_op_id = Ulid::generate().to_string();
    let event = match (attempt.role, unknown_review) {
        (AttemptRole::Reviewer, true) => TaskExecutionEvent::ReviewTurnUnknown {
            scope: scope.clone(),
            stop_op_id,
        },
        (AttemptRole::Reviewer, false) => TaskExecutionEvent::ReviewExpired {
            scope: scope.clone(),
            stop_op_id,
        },
        (_, true) => return Ok(Vec::new()),
        (_, false) => TaskExecutionEvent::ReportMissing {
            scope: scope.clone(),
            stop_op_id,
            repeated: false,
        },
    };
    let transition = reduce_task_execution(&state, &event)?;
    let mut events = persist_task_execution_transition_tx(tx, &transition, now)?;
    events.push(insert_task_event(
        tx,
        now,
        "task.stop",
        &scope.task,
        json!({
            "scope":scope,"role":attempt.role,"action":"reassign",
            "reason":if unknown_review {"review_turn_unknown"} else {"agent_exited"}
        }),
    )?);
    Ok(events)
}

pub(crate) fn settle_observed_report_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = running_attempt(&state, scope) else {
        return Ok(Vec::new());
    };
    if pending_done(tx, &scope.task)? || state.pending_cancel {
        return Ok(Vec::new());
    }
    let blocker:Option<(i64,String)>=db!(tx.query_row(
        "SELECT seq,json_extract(data,'$.request.text') FROM events WHERE kind='task.blocked_submitted'
           AND json_extract(data,'$.scope.attempt_id')=?1 AND json_extract(data,'$.scope.rev')=?2
           AND json_extract(data,'$.turn_id')=?3 ORDER BY seq DESC LIMIT 1",
        params![scope.attempt_id,scope.rev,turn_id],|r|Ok((r.get(0)?,r.get(1)?))).optional());
    let mut stop_data = json!({"scope":scope,"turn_id":turn_id,"role":attempt.role});
    let event = if let Some((seq, text)) = blocker {
        let (blocker, explanation) = TaskBlocker::parse(&text);
        let mut counters = read_detector_counters(tx, &scope.task)?;
        let repeated = blocker == TaskBlocker::Cant
            && counters.cant > 0
            && crate::tasks::blocker_text_on(tx, &scope.task, blocker.reason())?.is_some_and(
                |last| explanation.is_empty() || TaskBlocker::parse(&last).1 == explanation,
            );
        counters.cant = if repeated {
            counters.cant.saturating_add(1)
        } else {
            u32::from(blocker == TaskBlocker::Cant)
        };
        crate::tasks::set_task_detector_counters_tx(tx, scope, counters)?;
        stop_data["submission_seq"] = json!(seq);
        stop_data["reason"] = json!(blocker.reason());
        stop_data["detail"] = json!(text);
        stop_data["action"] = json!("hold");
        TaskExecutionEvent::ResultSubmitted {
            scope: scope.clone(),
            result: TaskResultTransition::Blocked { blocker, repeated },
            park_op_id: format!("result-park-{seq}"),
        }
    } else {
        // A queued steer is already the next input. Do not request a report
        // in another turn or reassign the Task before the Agent has read it.
        if let Some(agent) = task_agent_on(tx, &attempt.id)?
            && earliest_pending_send(tx, parse_agent_id(&agent.id)?, agent.generation)?.is_some()
        {
            return Ok(Vec::new());
        }
        let repeated:bool=db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE kind='task.stop' AND json_extract(data,'$.scope.attempt_id')=?1
                AND json_extract(data,'$.scope.rev')=?2 AND json_extract(data,'$.reason')='missing_report')",
            params![attempt.id,scope.rev],|r|r.get(0)));
        stop_data["reason"] = json!("missing_report");
        if !repeated {
            let text = match attempt.role {
                AttemptRole::Reviewer => {
                    "Submit task.verdict with your review findings and decision."
                }
                AttemptRole::Analyst => {
                    "Submit task.verdict with your analysis, evidence and decision."
                }
                AttemptRole::Manager => "Submit task.plan with the full next set of children.",
                AttemptRole::Executor => {
                    "Submit task.done with your result or task.blocked with the blocker, naming the Task revision you worked on."
                }
            };
            transitions::request_input_tx(tx, &attempt.id, text)?;
            stop_data["action"] = json!("steer");
            return Ok(vec![insert_task_event(
                tx,
                now,
                "task.stop",
                &scope.task,
                stop_data,
            )?]);
        }
        stop_data["action"] = json!("reassign");
        TaskExecutionEvent::ReportMissing {
            scope: scope.clone(),
            repeated,
            stop_op_id: format!("{MISSING_REPORT_STOP}{}", Ulid::generate()),
        }
    };
    let transition = reduce_task_execution(&state, &event)?;
    let analysis = transition.state.held_reason.as_deref() == Some("analysis");
    if analysis {
        stop_data["action"] = json!("analysis");
    }
    let stop = insert_task_event(tx, now, "task.stop", &scope.task, stop_data)?;
    if let Some(reason) = stop.data["reason"]
        .as_str()
        .filter(|r| TaskBlocker::is_hold(r))
    {
        db!(tx.execute(
            "INSERT INTO task_blockers(task_id,gen,attempt_id,reason,rev,detail)
             VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(attempt_id,reason) DO UPDATE SET rev=excluded.rev,detail=excluded.detail",
            params![
                scope.task,
                scope.r#gen,
                scope.attempt_id,
                reason,
                scope.rev,
                stop.data["detail"].as_str()
            ],
        ));
    }
    let mut events = vec![stop];
    events.extend(persist_task_result_transition_tx(tx, &transition, now)?);
    if analysis {
        events.extend(super::analysis::enter_task_analysis_tx(
            tx, scope, &events[0], now,
        )?);
    }
    Ok(events)
}
pub(super) struct ReviewFailure {
    pub binding: AcceptedRouteBinding,
    pub outcome: String,
    pub stop: CommandScope,
}

pub(super) fn review_failures_on(
    conn: &Connection,
    subject: &core::api::TaskVerdictSubject,
) -> Result<Vec<ReviewFailure>> {
    let (task, rev, generation) = subject.coordinates();
    let mut stmt=db!(conn.prepare_cached("SELECT a.route_binding_json,a.stop_reason,a.attempt_id,a.stop_op_id
       FROM task_attempts a JOIN task_admissions r ON r.id=a.start_op_id AND r.task_id=a.task_id
       WHERE a.task_id=?1 AND a.authorized_rev=?2 AND a.gen=?3 AND a.role='reviewer' AND a.status='stopped'
       AND r.digest=?4 AND r.method=?5 AND a.stop_reason IN ('review_runtime_exited','review_ttl','review_launch_failed','review_turn_unknown','missing_report') ORDER BY a.n DESC"));
    let mut rows = db!(stmt.query(params![
        task,
        rev,
        generation,
        canonical::digest_serializable(subject)?,
        analysis::REVIEW_ASSIGNMENT
    ]));
    let mut failures = Vec::new();
    while let Some(row) = db!(rows.next()) {
        failures.push(ReviewFailure {
            binding: tasks::decode(&db!(row.get::<_, String>(0)))?,
            outcome: db!(row.get(1)),
            stop: CommandScope {
                task: task.to_owned(),
                rev,
                r#gen: generation,
                attempt_id: db!(row.get(2)),
                op_id: db!(row.get(3)),
            },
        });
    }
    Ok(failures)
}

//! Required reading and missing reports.
use super::*;
use crate::tasks::{MISSING_REPORT_STOP, PENDING_TASK_DONE};
use eliot_core::{
    TaskBlocker, TaskDetectorCounters, TaskResultTransition, TaskStopCallbackResponse,
};
use std::path::{Path, PathBuf};

fn document_key(workspace: &Path, path: &str) -> PathBuf {
    let path = workspace.join(path);
    Path::new(core::workspace_path_key(&path.to_string_lossy()).as_ref())
        .components()
        .collect()
}

// A Goal launch can already contain the rendered source block. Count only
// intact sections, never the path list or a "first N of M bytes" excerpt.
fn inline_documents(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split_once(TaskDefinition::SOURCE_HEADER)
        .into_iter()
        .flat_map(|(_, block)| block.split("\n\n=== ").skip(1))
        .filter_map(|section| {
            let (header, body) = section.split_once('\n')?;
            let (path, identity) = header
                .strip_suffix(" bytes, complete) ===")?
                .rsplit_once(" (file sha256 ")?;
            let (hash, bytes) = identity.split_once(", ")?;
            let (_, body) = body.split_once("text\n")?;
            let content = body.get(..bytes.parse::<usize>().ok()?)?;
            (hash.len() == 16 && core::api::sha256_hex(content.as_bytes()).starts_with(hash))
                .then(|| serde_json::from_str(path).ok())
                .flatten()
        })
}

fn unread_documents(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    agent: &Agent,
) -> Result<(i64, Vec<String>)> {
    let (_, mut definition) = tasks::task_definition_on(tx, &scope.task)?;
    let id = parse_agent_id(&agent.id)?;
    let workspace = Path::new(agent.workspace.as_deref().unwrap_or_default());
    let architecture: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND verb='launch'
           AND json_extract(args,'$.task_architecture')=1)",
        [id],
        |r| r.get(0)
    ));
    if architecture {
        definition
            .required_sources
            .push(TaskDefinition::ARCHITECTURE.into());
    }
    if definition.required_sources.is_empty() {
        return Ok((0, Vec::new()));
    }
    // The Agent belongs to one Attempt. Use the committed stream boundary,
    // not the later, asynchronous delivery of its refreshed card.
    let compacted: i64 = db!(tx.query_row(
        "SELECT coalesce(max(seq),0) FROM events INDEXED BY events_agent WHERE agent=?1 AND source='stream'
           AND kind='session.context.compacted'",
        [id],
        |r| r.get(0)
    ));
    let mut read = HashSet::new();
    let mut covered = BTreeMap::<PathBuf, i64>::new();
    let mut query = db!(tx.prepare_cached(
        "SELECT f.value->>'path', f.value->>'line_start', f.value->>'line_end', f.value->>'eof'
         FROM events e INDEXED BY events_agent, json_each(e.data,'$.file_reads') f
         WHERE e.agent=?1 AND e.seq>?2 AND e.source='stream' AND e.kind='tool.completed'
           AND e.data->>'status'='completed'
           AND (f.value->>'complete'=1 OR f.value->>'line_end' IS NOT NULL)
         UNION ALL
         SELECT f.value->>'path', NULL, NULL, NULL FROM agents a, json_each(a.instruction_delivery,'$.files') f
         WHERE a.id=?1 AND ?2=0 AND f.value->>'delivery_status'='complete'
           AND coalesce(f.value->>'delivery_redacted',0)=0 ORDER BY 2"
    ));
    let mut rows = db!(query.query(params![id, compacted]));
    while let Some(row) = db!(rows.next()) {
        let path = document_key(workspace, &db!(row.get::<_, String>(0)));
        // Pages are zero-based, end-exclusive and ordered by start. A gap
        // cannot be filled by a later row, even for out-of-order tool calls.
        if let Some(start) = db!(row.get::<_, Option<i64>>(1)) {
            let through = covered.entry(path.clone()).or_default();
            if start > *through {
                continue;
            }
            *through = (*through).max(db!(row.get(2)));
            if !db!(row.get::<_, bool>(3)) {
                continue;
            }
        }
        read.insert(path);
    }
    let card_read = read.contains(&document_key(workspace, ".swarm/task.md"));
    let mut include_inline = |text: &str| {
        read.extend(inline_documents(text).map(|path| document_key(workspace, &path)));
    };
    if card_read {
        include_inline(&definition.source_request);
    }
    // A queued or refused input has not reached the model.
    let mut inputs = db!(tx.prepare_cached(
        "SELECT c.args->>'text' FROM events e INDEXED BY events_agent JOIN commands c ON c.id=e.data->>'command_id'
         WHERE e.agent=?1 AND e.seq>?2 AND e.source='stream' AND e.kind='turn.started'
           AND c.target=?1 AND instr(c.args->>'text',?3)>0"
    ));
    let mut inputs = db!(inputs.query(params![id, compacted, TaskDefinition::SOURCE_HEADER]));
    while let Some(row) = db!(inputs.next()) {
        include_inline(&db!(row.get::<_, String>(0)));
    }
    definition
        .required_sources
        .retain(|p| read.insert(document_key(workspace, p)));
    Ok((compacted, definition.required_sources))
}

/// One budget for native Stop, returned submissions and turn-end steering.
pub(super) fn document_stop_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    agent: &Agent,
    role: AttemptRole,
    ended_turn: Option<&str>,
    now: i64,
) -> Result<Option<Change<TaskStopCallbackResponse>>> {
    if !role.requires_reading() {
        return Ok(None);
    }
    let (compacted, unread) = unread_documents(tx, scope, agent)?;
    let mut counters = read_detector_counters(tx, &scope.task)?;
    if unread.is_empty() {
        if counters.stop_blocks != 0 {
            counters.stop_blocks = 0;
            tasks::set_task_detector_counters_tx(tx, scope, counters)?;
        }
        return Ok(None);
    }
    let previous: Option<i64> = db!(tx
        .query_row(
            "SELECT json_array_length(data,'$.unread') FROM events WHERE kind='task.stop'
           AND data->'scope'->>'attempt_id'=?1 AND data->'scope'->>'rev'=?2 AND seq>?3
           AND data->>'reason'='unread_documents' ORDER BY seq DESC LIMIT 1",
            params![scope.attempt_id, scope.rev, compacted],
            |row| row.get(0)
        )
        .optional());
    let block = counters.commit_stop_block(previous, unread.len() as i64);
    tasks::set_task_detector_counters_tx(tx, scope, counters)?;
    let action = if !block {
        "analysis"
    } else if ended_turn.is_some() {
        "steer"
    } else {
        "block"
    };
    let turn = ended_turn
        .or(agent.active_turn.as_deref())
        .unwrap_or_default();
    let stop = insert_task_event(
        tx,
        now,
        "task.stop",
        &scope.task,
        json!({"scope":scope,"turn_id":turn,"role":role,"reason":"unread_documents",
            "unread":unread,"action":action,"stop_blocks":counters.stop_blocks}),
    )?;
    let mut events = vec![stop];
    let value = if block {
        let reason = format!(
            "Read each of these documents in full before submitting: {}. For large files, use consecutive Read pages, Get-Content -Encoding utf8 FILE | Select-Object -Skip N -First M (start at 0, omit -First on the last page), or sed -n '1,100p' FILE then sed -n '101,$p' FILE.",
            unread.join(", ")
        );
        if ended_turn.is_some() {
            transitions::request_input_tx(tx, &scope.attempt_id, &reason)?;
        }
        TaskStopCallbackResponse::Block { reason }
    } else {
        events.extend(super::analysis::enter_task_analysis_tx(
            tx, scope, &events[0], now,
        )?);
        TaskStopCallbackResponse::Continue
    };
    Ok(Some(Change { value, events }))
}

pub(super) fn pending_done(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} AND t.id=?1)"),
        [task],
        |row| row.get(0),
    )))
}

pub(super) fn pending_blocker(
    conn: &Connection,
    scope: &CommandScope,
    turn_id: &str,
) -> Result<Option<(i64, String)>> {
    Ok(db!(conn.query_row(
        "SELECT seq,json_extract(data,'$.request.text') FROM events WHERE kind='task.blocked_submitted'
           AND json_extract(data,'$.scope.attempt_id')=?1 AND json_extract(data,'$.scope.rev')=?2
           AND json_extract(data,'$.turn_id')=?3 ORDER BY seq DESC LIMIT 1",
        params![scope.attempt_id, scope.rev, turn_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()))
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
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = running_attempt(&state, scope) else {
        return Ok(Vec::new());
    };
    let stop_op_id = Ulid::generate().to_string();
    let event = match attempt.role {
        AttemptRole::Reviewer => TaskExecutionEvent::ReviewExpired {
            scope: scope.clone(),
            stop_op_id,
        },
        _ => TaskExecutionEvent::ReportMissing {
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
            "reason":"agent_exited"
        }),
    )?);
    Ok(events)
}

pub(crate) fn settle_observed_report_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn_id: &str,
    outcome: core::TurnOutcome,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = running_attempt(&state, scope) else {
        return Ok(Vec::new());
    };
    if pending_done(tx, &scope.task)? || state.pending_cancel {
        return Ok(Vec::new());
    }
    let mut stop_data = json!({"scope":scope,"turn_id":turn_id,"role":attempt.role});
    let event = if let Some((seq, text)) = pending_blocker(tx, scope, turn_id)? {
        let (blocker, explanation) = TaskBlocker::parse(&text);
        let mut counters = read_detector_counters(tx, &scope.task)?;
        let repeated_cant = blocker == TaskBlocker::Cant
            && counters.cant > 0
            && crate::tasks::blocker_text_on(tx, &scope.task, blocker.reason())?.is_some_and(
                |last| explanation.is_empty() || TaskBlocker::parse(&last).1 == explanation,
            );
        let repeated = repeated_cant
            || (scope.rev > 1
                && matches!(blocker, TaskBlocker::Input | TaskBlocker::Cant)
                && db!(tx.query_row(
                "SELECT b.detail FROM task_admissions e JOIN task_attempts a ON a.task_id=e.task_id
                 JOIN task_blockers b ON b.attempt_id=a.attempt_id
                 WHERE e.task_id=?1 AND e.method='task.edit' AND e.principal GLOB 'manager:*'
                   AND json_extract(e.receipt,'$.rev')=?2 AND b.rev=?2-1
                   AND b.reason IN ('blocked:input','blocked:cant') ORDER BY b.gen DESC LIMIT 1",
                params![scope.task, scope.rev], |r| r.get::<_, String>(0)
            ).optional())
                .is_some_and(|last| TaskBlocker::parse(&last).1 == explanation));
        counters.cant = if repeated_cant {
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
    } else if attempt.role == AttemptRole::Executor && outcome != core::TurnOutcome::Success {
        // The controller recovers failed turns, not missing reports.
        return Ok(Vec::new());
    } else {
        // A queued steer is already the next input. Do not request a report
        // in another turn or reassign the Task before the Agent has read it.
        if let Some(agent) = task_agent_on(tx, &attempt.id)? {
            if earliest_pending_send(tx, parse_agent_id(&agent.id)?, agent.generation)?.is_some() {
                return Ok(Vec::new());
            }
            if outcome == core::TurnOutcome::Success
                && let Some(stop) =
                    document_stop_tx(tx, scope, &agent, attempt.role, Some(turn_id), now)?
            {
                return Ok(stop.events);
            }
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
       AND r.digest=?4 AND r.method=?5 AND a.stop_reason IN ('review_runtime_exited','review_ttl','review_launch_failed','missing_report') ORDER BY a.n DESC"));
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

//! Freezes detector evidence with the native completion and owns its outbox.

use super::*;
use eliot_core::{AnalysisSubject, TaskDetectorAction, TaskDetectorCounters, TaskTurnSnapshot};
use std::path::PathBuf;

/// F is supplied by the daemon's Git port for an exact admitted turn.
pub struct TaskTurnCapture {
    pub turn_id: String,
    pub turn_op_id: String,
    pub fingerprint: String,
}

impl Store {
    pub fn task_turn_capture_boundary(
        &self,
        runtime: &CommandScope,
        scope: &CommandScope,
        turn_id: &str,
    ) -> Result<Option<(String, PathBuf)>> {
        self.ensure_committed_reads()?;
        capture_boundary_on(&self.connection, runtime, scope, turn_id)
    }
}

fn capture_boundary_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
    turn_id: &str,
) -> Result<Option<(String, PathBuf)>> {
    if task_source_runtime_on(conn, scope)?.as_ref() != Some(runtime) {
        return Ok(None);
    }
    conn.query_row(
        "SELECT c.turn_start_op_id,json_extract(c.workspace_json,'$.worktree_path')
         FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
         JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
         JOIN task_runtime_intents r ON r.op_id=?6 AND r.attempt_id=a.attempt_id
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND a.attempt_id=?4 AND a.authorized_rev=t.rev
           AND t.status IN ('claimed','running') AND a.role='executor'
           AND a.status IN ('starting','running') AND r.source_state='open'
           AND c.workspace_state='ready' AND c.workspace_ready=1
           AND (c.turn_id=?5 OR (c.turn_id IS NULL AND c.turn_start_state IN ('sending','unknown')))
           AND c.turn_start_op_id IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM task_counter_observations o WHERE o.attempt_id=?4
                         AND o.runtime_id=?6 AND o.native_turn_id=?5)",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id, turn_id, runtime.op_id],
        |row| Ok((row.get(0)?, PathBuf::from(row.get::<_, String>(1)?))),
    ).optional().map_err(sql_error)
}

pub(in crate::task_attempts) fn read_detector_counters(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskDetectorCounters> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(json_extract(counters,'$.no_progress_turns'),0),
                COALESCE(json_extract(counters,'$.no_progress'),0),
                COALESCE(json_extract(counters,'$.stop_blocks'),0)
         FROM tasks WHERE id=?1",
        [task_id],
        |row| Ok(TaskDetectorCounters {
            no_progress_turns: row.get(0)?,
            no_progress: row.get(1)?,
            stop_blocks: row.get(2)?,
        }),
    )))
}

pub(crate) fn record_task_turn_observation_tx(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    scope: &CommandScope,
    event: &Event,
    capture: Option<&TaskTurnCapture>,
    now: i64,
) -> Result<Vec<Event>> {
    let Some(turn_id) = event.data["turn_id"].as_str().filter(|id| !id.is_empty()) else {
        return Ok(Vec::new());
    };
    let retained: Option<(i64, Vec<u8>, Option<String>)> = db!(tx.query_row(
        "SELECT source_seq,digest,snapshot FROM task_counter_observations
         WHERE attempt_id=?1 AND runtime_id=?2 AND native_turn_id=?3",
        params![scope.attempt_id,runtime.op_id,turn_id],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional());
    if let Some((seq, expected_digest, snapshot)) = retained {
        let snapshot = snapshot.as_deref().map(decode_snapshot).transpose()?;
        if observation_digest(runtime, scope, event, turn_id, seq, snapshot.as_ref())? != expected_digest {
            return Err(Error::new(ErrorCode::IdConflict, "Task counter observation key was reused"));
        }
        return Ok(Vec::new());
    }
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let eligible = event.data["current"] == true
        && matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
        && state.current_attempt.as_ref().is_some_and(|attempt| {
            attempt.role == AttemptRole::Executor && scope.validate_for(attempt).is_ok()
        });
    let snapshot = if let Some(capture) = capture
        && eligible
        && capture.turn_id == turn_id
        && capture_boundary_on(tx, runtime, scope, turn_id)?
            .is_some_and(|(op_id, _)| capture.turn_op_id == op_id)
    {
        task_check_key_on(tx, scope, &capture.fingerprint)?.map(|check_key| TaskTurnSnapshot {
            fingerprint: capture.fingerprint.clone(),
            check_key,
        })
    } else {
        None
    };
    let digest = observation_digest(runtime, scope, event, turn_id, event.seq, snapshot.as_ref())?;
    let mut counters = read_detector_counters(tx, &scope.task)?;
    let action = if eligible {
        let previous: Option<String> = db!(tx.query_row(
            "SELECT snapshot FROM task_counter_observations
             WHERE task_id=?1 AND gen=?2 AND source_seq<?3 AND applied=1 AND snapshot IS NOT NULL
             ORDER BY source_seq DESC LIMIT 1",
            params![scope.task,scope.r#gen,event.seq],
            |row| row.get(0),
        ).optional());
        let previous = previous.as_deref().map(decode_snapshot).transpose()?;
        counters.observe_turn(previous.as_ref(), snapshot.as_ref(), false)
    } else {
        None
    };
    db!(tx.execute(
        "INSERT INTO task_counter_observations(attempt_id,runtime_id,native_turn_id,task_id,rev,
             gen,source_seq,digest,snapshot,applied,outcome)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![scope.attempt_id,runtime.op_id,turn_id,scope.task,scope.rev,scope.r#gen,event.seq,
            digest,snapshot.as_ref().map(encode_json).transpose()?,eligible,encode_json(&action)?],
    ));
    if eligible && snapshot.is_some() {
        super::super::tasks::set_task_detector_counters_tx(tx, scope, counters)?;
    }
    let Some(action) = action else {
        return Ok(Vec::new());
    };
    let stop = insert_daemon_event(tx, now, "task.stop", "task", None, None, json!({
        "scope":scope, "reason":"no_progress", "action":action, "source_seq":event.seq,
        "no_progress_turns":counters.no_progress_turns,
    }))?;
    let mut events = vec![stop];
    match action {
        TaskDetectorAction::Steer => {
            let op_id = format!("detector-steer-{}", event.seq);
            db!(tx.execute(
                "INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,updated_at)
                 VALUES (?1,?2,?3,?4,?5,'planned',?6)",
                params![op_id,scope.task,scope.attempt_id,event.seq,encode_json(scope)?,now],
            ));
        }
        TaskDetectorAction::Analysis => {
            let analysis = enter_task_analysis_tx(tx, scope, &events[0], now)?;
            events.extend(analysis);
        }
    }
    Ok(events)
}

fn observation_digest(
    runtime: &CommandScope,
    scope: &CommandScope,
    event: &Event,
    turn_id: &str,
    sequence: i64,
    snapshot: Option<&TaskTurnSnapshot>,
) -> Result<Vec<u8>> {
    canonical::digest(&json!({
        "scope":scope, "runtime_id":runtime.op_id, "turn_id":turn_id, "sequence":sequence,
        "outcome":event.data.get("outcome"), "snapshot":snapshot,
    }))
}

fn decode_snapshot(encoded: &str) -> Result<TaskTurnSnapshot> {
    serde_json::from_str(encoded)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored Task snapshot is invalid"))
}

fn task_check_key_on(
    conn: &Connection,
    scope: &CommandScope,
    _fingerprint: &str,
) -> Result<Option<String>> {
    let workflow: String = db!(conn.query_row(
        "SELECT w.definition FROM tasks t JOIN accepted_definitions w ON w.kind='workflow'
         AND w.revision=t.workflow_rev WHERE t.id=?1 AND t.rev=?2",
        params![scope.task,scope.rev],
        |row| row.get(0),
    ));
    let workflow: core::api::WorkflowDefinition = serde_json::from_str(&workflow)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored Task workflow is invalid"))?;
    let checks = workflow.checks.keys().map(|id| (id, "error", Option::<i32>::None, Option::<String>::None))
        .collect::<Vec<_>>();
    encode_json(&checks).map(Some)
}

pub(in crate::task_attempts) fn enter_task_analysis_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop: &Event,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let active: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND closed_at IS NULL)",
        [&scope.task],
        |row| row.get(0),
    ));
    if active {
        return Ok(Vec::new());
    }
    let evidence = json!({"stop":stop.data, "stop_seq":stop.seq});
    let subject = AnalysisSubject {
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        held_reason: "analysis".to_owned(),
        packet_digest: canonical::digest(&evidence)?
            .iter().map(|byte| format!("{byte:02x}")).collect(),
    };
    let transition = reduce_task_execution(&state, &TaskExecutionEvent::EnterAnalysis {
        scope: scope.clone(),
        stop_op_id: format!("detector-park-{}", stop.seq),
    })?;
    db!(tx.execute(
        "INSERT INTO task_analysis_subjects(packet_digest,task_id,rev,gen,subject,evidence,executor_attempt_id)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![subject.packet_digest,scope.task,scope.rev,scope.r#gen,encode_json(&subject)?,
            encode_json(&evidence)?,scope.attempt_id],
    ));
    let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
    events.push(insert_daemon_event(tx, now, "task.analysis_requested", "task", None, None,
        json!({"scope":scope,"subject":subject,"held_reason":transition.state.held_reason}))?);
    Ok(events)
}

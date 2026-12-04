//! Freezes detector evidence with the native completion and owns its outbox.

use super::*;
use eliot_core::{TaskDetectorAction, TaskDetectorCounters, TaskTurnSnapshot};
use std::path::PathBuf;

/// F is supplied by the daemon's Git port for an exact admitted turn.
pub struct TaskTurnCapture {
    pub turn_id: String,
    pub turn_op_id: String,
    pub fingerprint: String,
    pub project_check_required: bool,
}

#[derive(Clone)]
pub struct TaskDetectorSteer {
    pub scope: CommandScope,
    pub op_id: String,
    pub previous_turn_id: String,
    pub state: TaskDispatchState,
}

impl Store {
    pub fn task_turn_capture_boundary(
        &self,
        runtime: &CommandScope,
        scope: &CommandScope,
        turn_id: &str,
    ) -> Result<Option<(String, PathBuf, String)>> {
        self.ensure_committed_reads()?;
        capture_boundary_on(&self.connection, runtime, scope, turn_id)
    }

    pub fn next_task_detector_steer(
        &self,
        task: &str,
        now: i64,
    ) -> Result<Option<TaskDetectorSteer>> {
        self.ensure_committed_reads()?;
        self.connection.query_row(
            "SELECT s.scope,s.op_id,o.native_turn_id,s.state
             FROM task_detector_steers s JOIN task_counter_observations o ON o.source_seq=s.source_seq
             WHERE s.task_id=?1 AND (s.state='planned' OR
               (s.state IN ('sending','unknown') AND s.updated_at+30000<=?2))
             ORDER BY s.source_seq LIMIT 1",
            params![task,now],
            |row| Ok((row.get::<_, String>(0)?,row.get(1)?,row.get(2)?,read_task_enum(row,3)?)),
        ).optional().map_err(sql_error!())?.map(|(raw,op_id,previous_turn_id,state)| {
            let scope = serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored steer scope is invalid"))?;
            Ok(TaskDetectorSteer {scope,op_id,previous_turn_id,state})
        }).transpose()
    }

    pub fn begin_task_detector_steer(
        &mut self,
        steer: &TaskDetectorSteer,
        text: Result<String>,
        now: i64,
    ) -> Result<Option<core::TaskAttemptInitialSendParams>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &steer.scope.task)?;
            let current = state.status == TaskStatus::Running
                && state.current_attempt.as_ref().is_some_and(|attempt| {
                    attempt.role == AttemptRole::Executor
                        && attempt.status == AttemptStatus::Running
                        && steer.scope.validate_for(attempt).is_ok()
                });
            let scope_json = encode_json(&steer.scope)?;
            if !current {
                db!(tx.execute(
                    "UPDATE task_detector_steers SET state='superseded',updated_at=?2
                     WHERE op_id=?1 AND scope=?3 AND state='planned'",
                    params![steer.op_id, now, scope_json]
                ));
                return Ok(None);
            }
            let active: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_detector_steers s
                 JOIN task_counter_observations o ON o.source_seq=s.source_seq
                 JOIN task_attempt_custody c ON c.attempt_id=s.attempt_id
                 WHERE s.op_id=?1 AND s.scope=?2 AND c.turn_id=o.native_turn_id
                   AND c.turn_id=?3 AND c.turn_start_state='applied')",
                params![steer.op_id, scope_json, steer.previous_turn_id],
                |row| row.get(0),
            ));
            let (budget, reserved, usd_left, unresolved) =
                super::super::tasks::budget_balance(tx, &steer.scope.task)?;
            let wall = budget.saturating_sub(reserved);
            let route = &state
                .current_attempt
                .as_ref()
                .expect("checked current Attempt")
                .route_binding;
            let permitted = active
                && wall > 0
                && !unresolved
                && usd_left.is_none_or(|left| left > 0.0)
                && task_account_blocker_on(tx, route, Some(&steer.scope))?.is_none();
            let config = super::super::config_overlay::task_send_config(tx, &steer.scope)?;
            let changed = db!(tx.execute(
                "UPDATE task_detector_steers SET state=?2,updated_at=?3,config_revision=?5
                 WHERE op_id=?1 AND scope=?4 AND state='planned'",
                params![
                    steer.op_id,
                    if permitted { "sending" } else { "superseded" },
                    now,
                    scope_json,
                    permitted.then_some(config.config_revision),
                ]
            ));
            if !permitted || changed != 1 {
                return Ok(None);
            }
            reserve_task_detector_turn_tx(tx, &steer.scope, wall)?;
            let (_, workflow) = super::super::tasks::budget_workflow(tx)?;
            corrections::pick_task_corrections_tx(
                tx,
                &steer.scope,
                &steer.op_id,
                core::TaskAttemptInitialSendParams {
                    scope: steer.scope.clone(),
                    text: text?,
                    next_turn_op_id: Some(steer.op_id.clone()),
                    previous_turn_id: Some(steer.previous_turn_id.clone()),
                    budget_ms: wall
                        .unsigned_abs()
                        .min(workflow.limits.turn_max_min.saturating_mul(60_000)),
                    config,
                    corrections: None,
                    correction_texts: Vec::new(),
                },
            )
            .map(Some)
        })
    }

    pub fn settle_task_detector_steer(
        &mut self,
        steer: &TaskDetectorSteer,
        outcome: TaskDispatchState,
        turn_id: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let changed = db!(tx.execute(
                "UPDATE task_detector_steers SET state=?2,updated_at=?3
                 WHERE op_id=?1 AND scope=?4 AND state IN ('sending','unknown')",
                params![steer.op_id,enum_text(outcome)?,now,encode_json(&steer.scope)?],
            ));
            if changed != 1 {
                return Ok(Vec::new());
            }
            settle_task_detector_turn_tx(tx,steer,outcome,turn_id,now)?;
            let wait = matches!(outcome, TaskDispatchState::Unknown | TaskDispatchState::Refused).then(|| core::api::OwnerWait {
                reason: "detector_steer".into(),
                next_step: if outcome == TaskDispatchState::Unknown {
                    "Read back the original steer before taking any further action.".into()
                } else {
                    "Wait for the current Task Attempt to accept input again.".into()
                },
                next_at_ms: None,
                owner_action: None,
            });
            super::super::coordination::sync_owner_wait_tx(tx,&format!("task-steer:{}",steer.op_id),wait.as_ref(),now)?;
            if steer.state == TaskDispatchState::Unknown && outcome == TaskDispatchState::Unknown {
                return Ok(Vec::new());
            }
            Ok(vec![insert_daemon_event(tx,now,"task.detector_steer","task",None,None,
                json!({"scope":steer.scope,"steer_id":steer.op_id,"state":outcome,"turn_id":turn_id}))?])
        })
    }
}

fn capture_boundary_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
    turn_id: &str,
) -> Result<Option<(String, PathBuf, String)>> {
    if task_source_runtime_on(conn, scope)?.as_ref() != Some(runtime) {
        return Ok(None);
    }
    conn.query_row(
        "SELECT c.turn_start_op_id,json_extract(c.workspace_json,'$.worktree_path'),t.project_id
         FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
         JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
         JOIN task_runtime_intents r ON r.op_id=?6 AND r.attempt_id=a.attempt_id
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND a.attempt_id=?4 AND a.authorized_rev=t.rev
           AND t.status IN ('claimed','running') AND a.role='executor'
           AND a.status IN ('starting','running') AND r.source_state='open'
           AND c.workspace_state='ready' AND c.workspace_ready=1
           AND (c.turn_id=?5 OR (c.turn_id IS NULL AND c.turn_start_state IN ('sending','unknown'))
              OR EXISTS(SELECT 1 FROM task_detector_steers s JOIN task_counter_observations o
                   ON o.source_seq=s.source_seq WHERE s.attempt_id=a.attempt_id
                   AND s.state IN ('sending','unknown') AND c.turn_id=o.native_turn_id AND c.turn_id<>?5
                   AND json_extract(s.scope,'$.op_id')=?7))
           AND c.turn_start_op_id IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM task_counter_observations o WHERE o.attempt_id=?4
                         AND o.runtime_id=?6 AND o.native_turn_id=?5)",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id, turn_id, runtime.op_id, scope.op_id],
        |row| Ok((row.get(0)?, PathBuf::from(row.get::<_, String>(1)?),row.get(2)?)),
    ).optional().map_err(sql_error!())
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
    let retained: Option<(i64, Vec<u8>, Option<String>)> = db!(tx
        .query_row(
            "SELECT source_seq,digest,snapshot FROM task_counter_observations
         WHERE attempt_id=?1 AND runtime_id=?2 AND native_turn_id=?3",
            params![scope.attempt_id, runtime.op_id, turn_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    if let Some((seq, expected_digest, snapshot)) = retained {
        let snapshot = snapshot.as_deref().map(decode_snapshot).transpose()?;
        if observation_digest(runtime, scope, event, turn_id, seq, snapshot.as_ref())?
            != expected_digest
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task counter observation key was reused",
            ));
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
            .is_some_and(|(op_id, _, _)| capture.turn_op_id == op_id)
    {
        task_check_key_on(
            tx,
            scope,
            &capture.fingerprint,
            capture.project_check_required,
        )?
        .map(|check_key| TaskTurnSnapshot {
            fingerprint: capture.fingerprint.clone(),
            check_key,
        })
    } else {
        None
    };
    let digest = observation_digest(runtime, scope, event, turn_id, event.seq, snapshot.as_ref())?;
    let mut counters = read_detector_counters(tx, &scope.task)?;
    let action = if eligible {
        let previous: Option<String> = db!(tx
            .query_row(
                "SELECT snapshot FROM task_counter_observations
             WHERE task_id=?1 AND gen=?2 AND source_seq<?3 AND applied=1 AND snapshot IS NOT NULL
             ORDER BY source_seq DESC LIMIT 1",
                params![scope.task, scope.r#gen, event.seq],
                |row| row.get(0),
            )
            .optional());
        let previous = previous.as_deref().map(decode_snapshot).transpose()?;
        counters.observe_turn(previous.as_ref(), snapshot.as_ref(), false)
    } else {
        None
    };
    db!(tx.execute(
        "INSERT INTO task_counter_observations(attempt_id,runtime_id,native_turn_id,task_id,rev,
             gen,source_seq,digest,snapshot,applied,outcome)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![
            scope.attempt_id,
            runtime.op_id,
            turn_id,
            scope.task,
            scope.rev,
            scope.r#gen,
            event.seq,
            digest,
            snapshot.as_ref().map(encode_json).transpose()?,
            eligible,
            encode_json(&action)?
        ],
    ));
    if eligible && snapshot.is_some() {
        super::super::tasks::set_task_detector_counters_tx(tx, scope, counters)?;
    }
    let Some(action) = action else {
        return Ok(Vec::new());
    };
    let stop = insert_daemon_event(
        tx,
        now,
        "task.stop",
        "task",
        None,
        None,
        json!({
            "scope":scope, "reason":"no_progress", "action":action, "source_seq":event.seq,
            "no_progress_turns":counters.no_progress_turns,
        }),
    )?;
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
            let analysis = super::analysis::enter_task_analysis_tx(tx, scope, &events[0], now)?;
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
    serde_json::from_str(encoded).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task snapshot is invalid",
        )
    })
}

fn task_check_key_on(
    conn: &Connection,
    scope: &CommandScope,
    fingerprint: &str,
    project_check_required: bool,
) -> Result<Option<String>> {
    let workflow: String = db!(conn.query_row(
        "SELECT w.definition FROM tasks t JOIN accepted_definitions w ON w.kind='workflow'
         AND w.revision=COALESCE(t.workflow_rev,t.creation_workflow_rev) WHERE t.id=?1 AND t.rev=?2",
        params![scope.task,scope.rev],
        |row| row.get(0),
    ));
    let workflow: core::api::WorkflowDefinition =
        serde_json::from_str(&workflow).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task workflow is invalid",
            )
        })?;
    let mut keys: std::collections::BTreeMap<String, (String, Option<i32>, Option<String>)> =
        workflow
            .checks
            .into_keys()
            .map(|id| (id, ("error".to_owned(), None, None)))
            .collect();
    if project_check_required {
        keys.insert(
            "project_policy".to_owned(),
            ("error".to_owned(), None, None),
        );
    }
    let mut rows = db!(conn.prepare_cached(
        "SELECT check_id,status,exit_code,output_digest FROM (
             SELECT check_id,status,exit_code,output_digest,
               ROW_NUMBER() OVER (PARTITION BY check_id ORDER BY finished_at DESC,started_at DESC,id DESC) AS latest
             FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 AND detector_fingerprint=?4
               AND status<>'superseded'
         ) WHERE latest=1 ORDER BY check_id",
    ));
    let mut rows = db!(rows.query(params![scope.task, scope.rev, scope.r#gen, fingerprint]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let status: String = db!(row.get(1));
        let exit_code: Option<i32> = db!(row.get(2));
        let output: Option<String> = db!(row.get(3));
        if status == "queued" {
            keys.insert(id, ("error".to_owned(), None, None));
            continue;
        }
        if output.is_none() {
            return Ok(None);
        }
        keys.insert(id, (status, exit_code, output));
    }
    let checks = keys
        .into_iter()
        .map(|(id, (status, exit_code, output))| (id, status, exit_code, output))
        .collect::<Vec<_>>();
    encode_json(&checks).map(Some)
}

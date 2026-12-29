//! Freezes detector evidence with the native completion and owns its outbox.

use super::{runtime::require_native_key, *};
use crate::tasks::{MISSING_REPORT_STOP, PENDING_TASK_DONE, TASK_DONE_DISPATCHABLE};
use eliot_core::{
    TaskBlocker, TaskDetectorAction, TaskDetectorCounters, TaskResultTransition, TaskTurnSnapshot,
};
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(super) const MISSING_SUBMISSION_STOP: &str = "missing-submission-stop-";
const REVIEW_TURN_UNKNOWN_STOP: &str = "review-unknown-stop-";
const REVIEW_REQUEST: &str = "review-report-";
const EXECUTOR_REQUEST: &str = "executor-report-";
pub(super) const ANALYST_REQUEST: &str = "analyst-report-";
pub(super) const MANAGER_REQUEST: &str = "manager-report-";
const OWNER_STEER: &str = "owner-steer-";
const STEER_RECHECK_MS: i64 = 30_000;

pub(super) fn task_detector_steer_dispatch_sql() -> String {
    // A deferred steer is due when its recorded wait says so. A send
    // interrupted before settlement has no wait yet: read back that same ID.
    format!(
        "SELECT s.*, COALESCE(
           json_extract(task.counters,'$.waits.\"task-steer:' || s.op_id || '\".value.next_at_ms'),
           CASE WHEN s.state='planned' THEN s.updated_at ELSE s.updated_at+{STEER_RECHECK_MS} END
         ) AS deadline
         FROM task_detector_steers s JOIN tasks task ON task.id=s.task_id
         WHERE s.state IN ('planned','sending','unknown')
           AND NOT EXISTS(SELECT 1 {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE}
                          AND t.id=s.task_id AND a.attempt_id=s.attempt_id)"
    )
}

fn pending_done(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} AND t.id=?1)"),
        [task],
        |row| row.get(0),
    )))
}

/// F is supplied by the daemon's Git port for an exact admitted turn.
pub struct TaskTurnCapture {
    pub turn_id: String,
    pub turn_op_id: String,
    pub fingerprint: String,
    pub project_check_required: bool,
}

/// A native invocation admitted by an adapter with qualified retry identity.
/// The transport supplies the Runtime and authorized scope, not hook input.
#[derive(Serialize)]
pub struct TaskStopCallback {
    pub runtime: CommandScope,
    pub scope: CommandScope,
    pub session: core::TaskNativeSession,
    pub turn_id: String,
    pub invocation_id: String,
    pub deadline_ms: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TaskStopDecision {
    Continue,
    Block {
        check_run_id: String,
        correction: String,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub struct TaskDetectorSteer {
    pub scope: CommandScope,
    pub op_id: String,
    pub previous_turn_id: String,
    pub state: TaskDispatchState,
    pub runtime: Option<CommandScope>,
}

impl TaskDetectorSteer {
    pub fn instruction(&self) -> &'static str {
        if self.op_id.starts_with(REVIEW_REQUEST) {
            "Your turn ended without a review verdict. Submit task.verdict now with kind=review, the exact assigned subject, verdict=accept or reject, and evidence."
        } else if self.op_id.starts_with(EXECUTOR_REQUEST) {
            "Your turn ended without a Task result. Submit task.done with your result, or task.blocked with the specific blocker. In either case, set rev to the Task revision you received and worked on."
        } else if self.op_id.starts_with(ANALYST_REQUEST) {
            "Your turn ended without an analysis verdict. Submit task.verdict now with kind=analysis, the exact assigned subject, verdict, and evidence. For split, include split_plan; for edit, include an edit object with source_request, goal and criteria."
        } else if self.op_id.starts_with(MANAGER_REQUEST) {
            "Your turn ended without a plan. Submit task.plan now with the assigned task_id, rev, gen, attempt_id, and full_next_child_set."
        } else if self.op_id.starts_with(OWNER_STEER) {
            "Continue the Task using the Owner's correction in this input."
        } else {
            "Swarm observed 15 finished turns with unchanged work and check evidence. Reassess your approach and take a concrete next step toward the Task criteria."
        }
    }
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

impl Store {
    /// Return the original native turn target for an in-flight detector steer
    /// only when its previous turn is still the committed custody turn and the
    /// exact Runtime family has exited.
    pub fn task_detector_readback_after_exit(
        &self,
        scope: &CommandScope,
        original: &CommandScope,
        exited: &ProcessIdentity,
    ) -> Result<Option<(TaskDetectorSteer, super::TaskTerminalReadback)>> {
        self.ensure_committed_reads()?;
        task_detector_readback_after_exit_on(&self.connection, scope, original, exited)
    }

    /// Commit a positive cold readback of a detector steer. The exact steer,
    /// Runtime process, and previous custody turn are revalidated in the same
    /// transaction that advances custody and clears its Owner wait.
    pub fn record_task_detector_after_exit(
        &mut self,
        scope: &CommandScope,
        original: &CommandScope,
        exited: &ProcessIdentity,
        steer: &TaskDetectorSteer,
        turn_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        require_native_key(turn_id, "turn_id")?;
        if turn_id == steer.previous_turn_id {
            return Err(invalid_detector_readback());
        }
        self.task_write(|tx| {
            let Some((current, target)) =
                task_detector_readback_after_exit_on(tx, scope, original, exited)?
            else {
                return Ok(Vec::new());
            };
            if current.op_id != steer.op_id
                || current.scope != steer.scope
                || current.runtime != steer.runtime
                || current.previous_turn_id != steer.previous_turn_id
                || target.turn_id != steer.previous_turn_id
            {
                return Err(invalid_detector_readback());
            }
            corrections::settle_task_input_correction_readback_tx(
                tx,
                original,
                &steer.scope,
                &steer.op_id,
                turn_id,
            )?;
            settle_task_detector_steer_tx(
                tx,
                &current,
                TaskDispatchState::Applied,
                Some(turn_id),
                now,
            )
        })
    }

    /// Only a qualified, live callback can request a decision. The adapter
    /// must still apply any returned block within the original native deadline.
    pub fn decide_task_stop_callback(
        &mut self,
        callback: &TaskStopCallback,
        live_until: Instant,
        capture: Option<&TaskTurnCapture>,
    ) -> Result<Change<TaskStopDecision>> {
        let digest = stop_callback_digest(callback)?;
        let continue_without_write = || Change::without_events(TaskStopDecision::Continue);
        let change = self.task_write(|tx| {
            if let Some(value) = live_stop_decision(tx, callback, &digest, live_until)? {
                return Ok(Change::without_events(value));
            }
            let scope = &callback.scope;
            let evidence = if let Some(capture) = capture
                && capture.turn_id == callback.turn_id
                && capture_boundary_on(tx, &callback.runtime, scope, &callback.turn_id)?
                    .is_some_and(|(op_id, _, _)| op_id == capture.turn_op_id)
            {
                task_check_evidence_on(
                    tx,
                    scope,
                    &capture.fingerprint,
                    capture.project_check_required,
                )?
                .map(|(check_key, correction)| {
                    (
                        TaskTurnSnapshot {
                            fingerprint: capture.fingerprint.clone(),
                            check_key,
                        },
                        correction,
                    )
                })
            } else {
                None
            };
            let mut counters = read_detector_counters(tx, &scope.task)?;
            let mut decision = TaskStopDecision::Continue;
            let mut snapshot = None;
            if let Some((current, correction)) = evidence {
                if counters.stop_blocks != 0 {
                    let previous = previous_stop_snapshot(tx, scope, i64::MAX)?;
                    counters.observe_stop_progress(previous.as_ref(), &current);
                }
                if let Some((check_run_id, correction)) = correction
                    && counters.commit_stop_block()
                {
                    decision = TaskStopDecision::Block {
                        check_run_id,
                        correction,
                    };
                }
                snapshot = Some(current);
            }
            if !stop_callback_live(callback, live_until) {
                return Ok(continue_without_write());
            }
            let blocked = matches!(decision, TaskStopDecision::Block { .. });
            let event = insert_task_event(
                tx,
                stop_now_ms(),
                "task.stop_callback",
                &scope.task,
                json!({
                    "scope":scope, "runtime_id":callback.runtime.op_id,
                    "turn_id":callback.turn_id, "invocation_id":callback.invocation_id,
                    "blocked":blocked, "stop_blocks":counters.stop_blocks,
                }),
            )?;
            db!(tx.execute(
                "INSERT INTO task_stop_callbacks(runtime_id,callback_id,task_id,attempt_id,
                     rev,gen,turn_id,deadline_ms,digest,snapshot,decision,event_seq)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![
                    callback.runtime.op_id,
                    callback.invocation_id,
                    scope.task,
                    scope.attempt_id,
                    scope.rev,
                    scope.r#gen,
                    callback.turn_id,
                    callback.deadline_ms,
                    digest,
                    snapshot.as_ref().map(encode_json).transpose()?,
                    encode_json(&decision)?,
                    event.seq
                ],
            ));
            if snapshot.is_some() {
                super::super::tasks::set_task_detector_counters_tx(tx, scope, counters)?;
            }
            if !stop_callback_live(callback, live_until) {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Task Stop callback deadline elapsed",
                ));
            }
            Ok(Change {
                value: decision,
                events: vec![event],
            })
        })?;
        // The committed decision stands even if the deadline elapsed during
        // COMMIT; the reply must match the persisted row and counters.
        Ok(change)
    }

    /// Complete a callback whose decision needs no worktree evidence. The
    /// caller holds the writer from this check through the decision, so a
    /// CheckRun or a prior block cannot appear between them.
    pub fn decide_task_stop_without_capture(
        &mut self,
        callback: &TaskStopCallback,
        live_until: Instant,
    ) -> Result<Option<Change<TaskStopDecision>>> {
        self.ensure_committed_reads()?;
        let digest = stop_callback_digest(callback)?;
        if let Some(value) = live_stop_decision(&self.connection, callback, &digest, live_until)? {
            return Ok(Some(Change::without_events(value)));
        }
        let scope = &callback.scope;
        let needs_capture: bool = db!(self.connection.query_row(
            "SELECT COALESCE(json_extract(t.counters,'$.stop_blocks'),0)<>0
                OR EXISTS(SELECT 1 FROM check_runs
                          WHERE task_id=t.id AND rev=?2 AND gen=?3
                            AND detector_fingerprint IS NOT NULL)
             FROM tasks t WHERE t.id=?1",
            params![scope.task, scope.rev, scope.r#gen],
            |row| row.get(0),
        ));
        if needs_capture {
            return Ok(None);
        }
        // There is no block to reset and no CheckRun that could produce one.
        // The first future block saves its own snapshot before progress can
        // be compared against that block.
        self.decide_task_stop_callback(callback, live_until, None)
            .map(Some)
    }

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
        accept: impl Fn(&str) -> bool,
    ) -> Result<Option<TaskDetectorSteer>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT s.scope,s.op_id,o.native_turn_id,s.state,i.scope_json
             FROM ({}) s JOIN task_counter_observations o ON o.source_seq=s.source_seq
             JOIN task_runtime_intents input ON input.op_id=json_extract(s.scope,'$.op_id')
             LEFT JOIN task_runtime_intents i ON i.op_id=COALESCE(input.source_runtime_id,input.op_id) AND i.kind='start'
               AND i.attempt_id=s.attempt_id
             WHERE s.task_id=?1 AND s.deadline<=?2
             ORDER BY s.source_seq",
            task_detector_steer_dispatch_sql()
        );
        let mut query = db!(self.connection.prepare_cached(&sql));
        let mut rows = db!(query.query_map(params![task, now], |row| Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get(2)?,
            read_task_enum(row, 3)?,
            row.get::<_, Option<String>>(4)?,
        ))));
        let steer = db!(rows
            .find(|row| row.as_ref().is_ok_and(|r| accept(&r.1)) || row.is_err())
            .transpose());
        let Some((raw, op_id, previous_turn_id, state, runtime)) = steer else {
            return Ok(None);
        };
        let scope = serde_json::from_str(&raw)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored steer scope is invalid"))?;
        let runtime = runtime
            .as_deref()
            .map(super::runtime::decode_runtime_json)
            .transpose()?;
        Ok(Some(TaskDetectorSteer {
            scope,
            op_id,
            previous_turn_id,
            state,
            runtime,
        }))
    }

    pub fn begin_task_detector_steer(
        &mut self,
        steer: &TaskDetectorSteer,
        text: Result<String>,
        disk_blocker: Option<String>,
        now: i64,
    ) -> Result<Change<Option<core::TaskAttemptInitialSendParams>>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &steer.scope.task)?;
            let current = running_attempt(&state, &steer.scope).filter(|attempt| {
                steer.op_id.starts_with(OWNER_STEER)
                    || match attempt.role {
                        AttemptRole::Executor | AttemptRole::Reviewer => true,
                        AttemptRole::Analyst => steer.op_id.starts_with(ANALYST_REQUEST),
                        AttemptRole::Manager => steer.op_id.starts_with(MANAGER_REQUEST),
                    }
            });
            let scope_json = encode_json(&steer.scope)?;
            let active: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_detector_steers s
                 JOIN task_counter_observations o ON o.source_seq=s.source_seq
                 JOIN task_attempt_custody c ON c.attempt_id=s.attempt_id
                 WHERE s.op_id=?1 AND s.scope=?2 AND s.state='planned' AND c.turn_id=o.native_turn_id
                   AND c.turn_id=?3 AND c.turn_start_state='applied'
                   AND c.stop_proof_json IS NULL AND EXISTS (
                     SELECT 1 FROM task_runtime_intents i WHERE i.scope_json=s.scope
                       AND i.op_id=json_extract(s.scope,'$.op_id')
                       AND COALESCE(i.source_runtime_id,i.op_id)=?4))",
                params![steer.op_id, scope_json, steer.previous_turn_id,
                    task_source_runtime_on(tx, &steer.scope)?.map(|runtime| runtime.op_id)],
                |row| row.get(0),
            ));
            let permitted = if let Some(attempt) = current.filter(|_| active) {
                task_account_blocker_on(tx, &attempt.route_binding, Some(&steer.scope))?.is_none()
            } else {
                false
            };
            if !permitted {
                return Ok(Change {
                    value: None,
                    events: settle_task_detector_steer_tx(
                        tx,
                        steer,
                        TaskDispatchState::Superseded,
                        None,
                        now,
                    )?,
                });
            }
            if pending_done(tx, &steer.scope.task)? {
                return Ok(Change::without_events(None));
            }
            let wait_thread = format!("task-steer:{}", steer.op_id);
            if let Some(detail) = disk_blocker {
                crate::tasks::sync_task_notice_tx(tx, &wait_thread, Some(&core::api::OwnerWait {
                    reason: "detector_steer_disk_reserve".into(),
                    next_step: format!("{detail} Swarm will recheck disk space before retrying this steer."),
                    next_at_ms: Some(now.saturating_add(STEER_RECHECK_MS)),
                    owner_action: None,
                }), now)?;
                return Ok(Change::without_events(None));
            }
            let config = super::super::config_overlay::task_send_config(tx, &steer.scope)?;
            let changed = db!(tx.execute(
                "UPDATE task_detector_steers SET state='sending',updated_at=?2,config_revision=?4
                 WHERE op_id=?1 AND scope=?3 AND state='planned'",
                params![steer.op_id, now, scope_json, config.config_revision]
            ));
            if changed != 1 {
                return Ok(Change::without_events(None));
            }
            crate::tasks::sync_task_notice_tx(tx, &wait_thread, None, now)?;
            let mut params = core::TaskAttemptInitialSendParams {
                scope: steer.scope.clone(),
                text: text?,
                next_turn_op_id: Some(steer.op_id.clone()),
                previous_turn_id: Some(steer.previous_turn_id.clone()),
                config,
                corrections: None,
                correction_texts: Vec::new(),
            };
            // A consumed submission leaves only the generic missing-result
            // prompt. Carry the stored refusal — paths and remedy included —
            // into the executor's next input. Reads existing events only.
            if steer.op_id.starts_with(EXECUTOR_REQUEST)
                && let Some(detail) = latest_task_result_rejection_tx(tx, &steer.scope)?
            {
                params.text.push_str("\n\nThe latest Task submission was rejected: ");
                params.text.push_str(&detail);
            }
            let input = corrections::freeze_task_corrections_tx(
                tx,
                &steer.scope,
                &steer.op_id,
                params,
                false,
            )?;
            Ok(Change::without_events(Some(input)))
        })
    }

    pub fn settle_task_detector_steer(
        &mut self,
        steer: &TaskDetectorSteer,
        outcome: TaskDispatchState,
        turn_id: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| settle_task_detector_steer_tx(tx, steer, outcome, turn_id, now))
    }
}

fn settle_detector_steer_receipt_tx(
    tx: &Transaction<'_>,
    steer: &TaskDetectorSteer,
    outcome: TaskDispatchState,
    turn_id: Option<&str>,
    now: i64,
) -> Result<usize> {
    // Custody tracks the latest turn, not the receipt of this particular
    // operation. Preserve the binding here even if its generic event expires.
    Ok(db!(tx.execute(
        "UPDATE task_detector_steers SET state=?2,updated_at=?3,
           applied_turn_id=CASE WHEN ?2='applied' AND EXISTS (
             SELECT 1 FROM tasks t JOIN task_attempts a
               ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?5 AND t.rev=?6 AND t.gen=?7 AND a.attempt_id=?8
               AND a.authorized_rev=t.rev
           ) THEN NULLIF(?9,'') ELSE NULL END
         WHERE op_id=?1 AND scope=?4 AND task_id=?5 AND attempt_id=?8 AND
           CASE WHEN ?2='superseded' THEN state='planned' ELSE state IN ('sending','unknown') END",
        params![
            steer.op_id,
            enum_text(outcome)?,
            now,
            encode_json(&steer.scope)?,
            steer.scope.task,
            steer.scope.rev,
            steer.scope.r#gen,
            steer.scope.attempt_id,
            turn_id,
        ],
    )))
}

fn settle_task_detector_steer_tx(
    tx: &Transaction<'_>,
    steer: &TaskDetectorSteer,
    outcome: TaskDispatchState,
    turn_id: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let changed = settle_detector_steer_receipt_tx(tx, steer, outcome, turn_id, now)?;
    if changed != 1 {
        return Ok(Vec::new());
    }
    let settled_turn = match outcome {
        TaskDispatchState::Applied => {
            if turn_id.is_some() {
                coordination::settle_task_mail_tx(tx, &steer.scope, &steer.op_id, Some(now))?;
            }
            turn_id
        }
        TaskDispatchState::Refused | TaskDispatchState::Superseded => {
            corrections::release_unsent_task_corrections_tx(tx, &steer.scope, &steer.op_id)?;
            Some(steer.previous_turn_id.as_str())
        }
        _ => None,
    };
    settle_task_detector_turn_tx(tx, steer, turn_id, now)?;
    let mut events = settled_turn
        .map(|id| settle_observed_report_tx(tx, &steer.scope, id, now))
        .transpose()?
        .unwrap_or_default();
    let wait = (events.is_empty()
        && matches!(
            outcome,
            TaskDispatchState::Unknown | TaskDispatchState::Refused
        ))
    .then(|| core::api::OwnerWait {
        reason: "detector_steer".into(),
        next_step: if outcome == TaskDispatchState::Unknown {
            "Read back the original steer before taking any further action.".into()
        } else {
            "Wait for the current Task Attempt to accept input again.".into()
        },
        next_at_ms: (outcome == TaskDispatchState::Unknown)
            .then(|| now.saturating_add(STEER_RECHECK_MS)),
        owner_action: None,
    });
    crate::tasks::sync_task_notice_tx(
        tx,
        &format!("task-steer:{}", steer.op_id),
        wait.as_ref(),
        now,
    )?;
    if steer.state == TaskDispatchState::Unknown && outcome == TaskDispatchState::Unknown {
        return Ok(Vec::new());
    }
    events.push(insert_task_event(
        tx,
        now,
        "task.detector_steer",
        &steer.scope.task,
        json!({"scope":steer.scope,"steer_id":steer.op_id,"state":outcome,"turn_id":turn_id}),
    )?);
    Ok(events)
}

fn task_detector_readback_after_exit_on(
    conn: &Connection,
    scope: &CommandScope,
    original: &CommandScope,
    exited: &ProcessIdentity,
) -> Result<Option<(TaskDetectorSteer, super::TaskTerminalReadback)>> {
    scope.validate()?;
    original.validate()?;
    if scope.execution_scope() != original.execution_scope() {
        return Ok(None);
    }
    let mut statement = db!(conn.prepare(
        "SELECT s.scope,s.op_id,o.native_turn_id,s.state,o.rev
         FROM task_detector_steers s
         JOIN task_counter_observations o ON o.source_seq=s.source_seq
              AND o.task_id=s.task_id AND o.attempt_id=s.attempt_id
         JOIN task_attempt_custody c ON c.task_id=s.task_id AND c.gen=?2
              AND c.attempt_id=s.attempt_id
         JOIN tasks t ON t.id=s.task_id
         JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
              AND a.attempt_id=t.current_attempt_id
         WHERE s.task_id=?1 AND s.attempt_id=?3
           AND o.gen=?2 AND o.rev=t.rev AND EXISTS (
             SELECT 1 FROM task_runtime_intents i WHERE i.op_id=json_extract(s.scope,'$.op_id')
               AND COALESCE(i.source_runtime_id,i.op_id)=?4)
           AND s.state IN ('sending','unknown')
           AND c.turn_id=o.native_turn_id AND c.turn_start_state='applied'
           AND t.gen=?2 AND t.current_attempt_id=?3
           AND a.authorized_rev=t.rev
         ORDER BY s.source_seq LIMIT 2"
    ));
    let rows = db!(statement.query_map(
        params![scope.task, scope.r#gen, scope.attempt_id, original.op_id],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                read_task_enum::<TaskDispatchState>(row, 3)?,
                row.get::<_, i64>(4)?,
            ))
        },
    ));
    let candidates = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if candidates.len() > 1 {
        return Err(invalid_detector_readback());
    }
    let Some((frozen_scope, op_id, previous_turn_id, state, revision)) =
        candidates.into_iter().next()
    else {
        return Ok(None);
    };
    let frozen_scope: CommandScope = super::runtime::decode_runtime_json(&frozen_scope)?;
    frozen_scope.validate()?;
    // A Runtime's custody readback retains its launch revision. The steer
    // belongs to the revision authorized when its previous turn completed.
    if frozen_scope.execution_scope() != scope.execution_scope() || frozen_scope.rev != revision {
        return Err(invalid_detector_readback());
    }
    let Some(target) = super::task_terminal_readback_for_turn_on(
        conn,
        scope,
        Some(original),
        exited,
        &original.op_id,
        &previous_turn_id,
    )?
    else {
        return Ok(None);
    };
    Ok(Some((
        TaskDetectorSteer {
            scope: frozen_scope,
            op_id,
            previous_turn_id,
            state,
            runtime: Some(original.clone()),
        },
        target,
    )))
}

fn invalid_detector_readback() -> Error {
    Error::new(
        ErrorCode::ProcessCustodyUnproven,
        "Task detector readback does not match its frozen Runtime and previous turn",
    )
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
         JOIN task_custody_with_workspace c ON c.attempt_id=a.attempt_id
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

fn stop_callback_digest(callback: &TaskStopCallback) -> Result<Vec<u8>> {
    callback.scope.validate()?;
    callback.runtime.validate()?;
    callback.session.validate()?;
    require_native_key(&callback.invocation_id, "stop invocation id")?;
    require_native_key(&callback.turn_id, "turn id")?;
    if callback.runtime.execution_scope() != callback.scope.execution_scope()
        || callback.deadline_ms <= 0
    {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Invalid Task Stop callback binding",
        ));
    }
    canonical::digest(&json!(callback))
}

fn stop_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

fn stop_callback_live(callback: &TaskStopCallback, until: Instant) -> bool {
    let remaining_ms = callback.deadline_ms.saturating_sub(stop_now_ms());
    (1..=2_000).contains(&remaining_ms) && Instant::now() < until
}

fn live_stop_decision(
    conn: &Connection,
    callback: &TaskStopCallback,
    digest: &[u8],
    live_until: Instant,
) -> Result<Option<TaskStopDecision>> {
    let previous = retained_stop_decision(conn, callback, digest)?;
    if !current_stop_turn(conn, callback)? || !stop_callback_live(callback, live_until) {
        return Ok(Some(TaskStopDecision::Continue));
    }
    Ok(previous)
}

fn current_stop_turn(conn: &Connection, callback: &TaskStopCallback) -> Result<bool> {
    let scope = &callback.scope;
    if task_source_runtime_on(conn, scope)?.as_ref() != Some(&callback.runtime) {
        return Ok(false);
    }
    let current: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t
           JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
           JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
           JOIN task_runtime_intents r ON r.attempt_id=a.attempt_id
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND a.attempt_id=?4 AND a.authorized_rev=t.rev
           AND t.status='running' AND a.role='executor' AND a.status='running'
           AND c.turn_id=?5 AND c.turn_start_state='applied'
           AND c.native_scope=?6 AND c.native_ref=?7
           AND r.scope_json=?8 AND r.kind IN ('start','revision_changed') AND r.state='applied')",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            callback.turn_id,
            callback.session.native_scope,
            callback.session.native_ref,
            encode_json(scope)?,
        ],
        |row| row.get(0),
    ));
    Ok(current
        && task_terminal_outcome(conn, scope, &callback.runtime.op_id, &callback.turn_id)?
            .is_none())
}

fn retained_stop_decision(
    conn: &Connection,
    callback: &TaskStopCallback,
    digest: &[u8],
) -> Result<Option<TaskStopDecision>> {
    let row: Option<(Vec<u8>, String)> = db!(conn.query_row(
        "SELECT digest,decision FROM task_stop_callbacks WHERE runtime_id=?1 AND callback_id=?2",
        params![callback.runtime.op_id, callback.invocation_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional());
    let Some((retained_digest, decision)) = row else {
        return Ok(None);
    };
    if retained_digest != digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task Stop callback binding changed",
        ));
    }
    serde_json::from_str(&decision).map(Some).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid retained Task Stop outcome",
        )
    })
}

fn previous_stop_snapshot(
    conn: &Connection,
    scope: &CommandScope,
    before: i64,
) -> Result<Option<TaskTurnSnapshot>> {
    let snapshot: Option<String> = db!(conn
        .query_row(
            "SELECT snapshot FROM (
             SELECT snapshot,source_seq AS seq FROM task_counter_observations
              WHERE task_id=?1 AND gen=?2 AND rev=?3 AND source_seq<?4
                AND applied=1 AND snapshot IS NOT NULL
             UNION ALL
             SELECT snapshot,event_seq AS seq FROM task_stop_callbacks
              WHERE task_id=?1 AND gen=?2 AND rev=?3 AND event_seq<?4
                AND snapshot IS NOT NULL
         ) ORDER BY seq DESC LIMIT 1",
            params![scope.task, scope.r#gen, scope.rev, before],
            |row| row.get(0),
        )
        .optional());
    snapshot.as_deref().map(decode_snapshot).transpose()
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
        task_check_evidence_on(
            tx,
            scope,
            &capture.fingerprint,
            capture.project_check_required,
        )?
        .map(|(check_key, _)| TaskTurnSnapshot {
            fingerprint: capture.fingerprint.clone(),
            check_key,
        })
    } else {
        None
    };
    let digest = observation_digest(runtime, scope, event, turn_id, event.seq, snapshot.as_ref())?;
    let report_terminal = event.data["current"] == true
        && matches!(event.data["outcome"].as_str(), Some("success" | "failure"));
    let decision = if let Some(snapshot) = snapshot.as_ref() {
        let mut counters = read_detector_counters(tx, &scope.task)?;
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
        if counters.stop_blocks != 0 {
            let last_stop_snapshot = previous_stop_snapshot(tx, scope, event.seq)?;
            counters.observe_stop_progress(last_stop_snapshot.as_ref(), snapshot);
        }
        // A terminal successful or failed turn has its own report decision.
        // Never race its submission or request with a no-progress steer.
        let action = if previous.as_ref() == Some(snapshot)
            && (report_terminal
                || turn_blocker_on(tx, scope, &runtime.op_id, turn_id, event.seq)?.is_some())
        {
            None
        } else {
            counters.observe_turn(previous.as_ref(), Some(snapshot), false)
        };
        crate::tasks::set_task_detector_counters_tx(tx, scope, counters)?;
        action.map(|action| (action, counters.no_progress_turns))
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
            encode_json(&decision.map(|(action, _)| action))?
        ],
    ));
    if report_terminal {
        return settle_observed_report_tx(tx, scope, turn_id, now);
    }
    let Some((action, turns)) = decision else {
        return Ok(Vec::new());
    };
    let stop = insert_task_event(
        tx,
        now,
        "task.stop",
        &scope.task,
        json!({
            "scope":scope, "reason":"no_progress", "action":action, "source_seq":event.seq,
            "no_progress_turns":turns,
        }),
    )?;
    let mut events = vec![stop];
    match action {
        TaskDetectorAction::Steer => {
            let op_id = format!("detector-steer-{}", event.seq);
            plan_steer_tx(tx, scope, &op_id, event.seq, now)?;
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

/// During a steer the custody row can still name the preceding turn.
fn acknowledged_turn(tx: &Connection, scope: &CommandScope) -> Result<Option<String>> {
    Ok(db!(tx
        .query_row(
            "SELECT turn_id FROM task_attempt_custody c WHERE attempt_id=?1
           AND turn_start_state='applied' AND turn_id IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM task_detector_steers s
               WHERE s.attempt_id=c.attempt_id AND s.state IN ('sending','unknown'))",
            [&scope.attempt_id],
            |row| row.get(0),
        )
        .optional()))
}

/// A terminal may have arrived while an older submission fenced its decision.
pub(crate) fn settle_unreported_turn_tx(
    tx: &Transaction<'_>,
    submission: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    if let Some(runtime) = task_source_runtime_on(tx, submission)?
        && let Some(scope) = current_input_scope_on(tx, &runtime)?
        && let Some(turn) = acknowledged_turn(tx, &scope)?
    {
        return settle_observed_report_tx(tx, &scope, &turn, now);
    }
    Ok(Vec::new())
}

/// Capture the acknowledged turn even when its native start event is delayed.
pub(super) fn bind_blocker_turn(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    data: &mut Value,
) -> Result<()> {
    if let Some(turn) = acknowledged_turn(tx, scope)?
        && let Some(runtime) = task_source_runtime_on(tx, scope)?
    {
        data["runtime_id"] = json!(runtime.op_id);
        data["turn_id"] = json!(turn);
    }
    Ok(())
}

/// Receipt scope.op_id is the submission ID. Older receipts and submissions
/// racing start acknowledgement need the native turn's journal interval.
fn turn_blocker_on(
    conn: &Connection,
    scope: &CommandScope,
    runtime: &str,
    turn_id: &str,
    terminal: i64,
) -> Result<Option<(i64, String)>> {
    Ok(db!(conn
        .query_row(
            "SELECT seq,json_extract(data,'$.request.text') FROM events
         WHERE kind='task.blocked_submitted' AND source='daemon' AND seq<?6
           AND CASE WHEN json_extract(data,'$.turn_id') IS NOT NULL THEN
               json_extract(data,'$.runtime_id')=?4 AND json_extract(data,'$.turn_id')=?5
           ELSE seq>(SELECT s.seq FROM events s WHERE s.task_id=?1 AND s.task_gen=?2
               AND s.attempt_id=?3 AND s.runtime_id=?4 AND s.source='runtime'
               AND s.family='turn' AND s.kind='turn.started' AND s.seq<?6
               AND json_extract(s.data,'$.turn_id')=?5 ORDER BY s.seq DESC LIMIT 1) END
           AND json_extract(data,'$.scope.task')=?1 AND json_extract(data,'$.scope.gen')=?2
           AND json_extract(data,'$.scope.attempt_id')=?3 AND json_extract(data,'$.scope.rev')=?7
         ORDER BY seq DESC LIMIT 1",
            params![
                scope.task,
                scope.r#gen,
                scope.attempt_id,
                runtime,
                turn_id,
                terminal,
                scope.rev
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()))
}

/// Latest refusal of this Attempt's own submissions, if any. The MissingChange
/// path stores the reason only in `task.result_rejected`; this reads it back
/// so the follow-up steer carries it. No new state: one read of stored events.
fn latest_task_result_rejection_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
) -> Result<Option<String>> {
    const BOUND: usize = 2048;
    let detail: Option<String> = db!(tx
        .query_row(
            "SELECT COALESCE(json_extract(data,'$.code') || ': ', '') ||
                    COALESCE(json_extract(data,'$.detail'),json_extract(data,'$.reason'))
             FROM events
             WHERE source='daemon' AND kind='task.result_rejected'
               AND json_extract(data,'$.scope.task')=?1
               AND json_extract(data,'$.scope.rev')=?2
               AND json_extract(data,'$.scope.gen')=?3
               AND json_extract(data,'$.scope.attempt_id')=?4
             ORDER BY seq DESC LIMIT 1",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional());
    Ok(detail
        .map(|detail| core::api::truncate_bytes(detail.trim(), BOUND).0)
        .filter(|detail| !detail.is_empty()))
}

fn plan_steer_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    op_id: &str,
    source_seq: i64,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,updated_at)
         VALUES (?1,?2,?3,?4,?5,'planned',?6)",
        params![op_id,scope.task,scope.attempt_id,source_seq,encode_json(scope)?,now],
    ));
    Ok(())
}

/// A promptless restart keeps the native turn, but the next input must use
/// the open start (or its acknowledged edit), never the retired process.
fn current_input_scope_on(
    conn: &Connection,
    runtime: &CommandScope,
) -> Result<Option<CommandScope>> {
    let encoded: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM task_runtime_intents i
         JOIN tasks t ON t.id=i.task_id AND t.current_attempt_id=i.attempt_id
           AND t.gen=i.gen AND t.rev=i.rev
         WHERE i.attempt_id=?1 AND i.state='applied'
           AND ((i.kind='start' AND i.op_id=?2 AND i.source_state='open')
             OR (i.kind='revision_changed' AND i.source_runtime_id=?2))
         ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
            params![runtime.attempt_id, runtime.op_id],
            |row| row.get(0),
        )
        .optional());
    encoded
        .as_deref()
        .map(runtime::decode_runtime_json)
        .transpose()
}

/// Freeze the correction together with the next input. A planned report
/// request for this terminal already provides that input and will carry it.
pub(super) fn plan_idle_steer_tx(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    turn: &str,
    now: i64,
) -> Result<()> {
    let unavailable = || Error::new(ErrorCode::StaleTurn, "No authorized next Task input");
    let scope = current_input_scope_on(tx, runtime)?.ok_or_else(unavailable)?;
    let (seq, state): (i64, Option<String>) = db!(tx
        .query_row(
            "SELECT o.source_seq,s.state FROM task_counter_observations o
         LEFT JOIN task_detector_steers s ON s.source_seq=o.source_seq
         WHERE o.attempt_id=?1 AND o.rev=?2 AND o.native_turn_id=?3
         ORDER BY o.source_seq DESC LIMIT 1",
            params![scope.attempt_id, scope.rev, turn],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional())
    .ok_or_else(unavailable)?;
    match state.as_deref() {
        Some("planned") => Ok(()),
        None => plan_steer_tx(tx, &scope, &format!("{OWNER_STEER}{seq}"), seq, now),
        _ => Err(unavailable()),
    }
}

pub(super) fn recover_report_tx(
    tx: &Transaction<'_>,
    start: &CommandScope,
    turn: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    if let Some(turn) = turn
        && task_source_runtime_on(tx, start)?.as_ref() == Some(start)
        && let Some(scope) = current_input_scope_on(tx, start)?
    {
        // A crash before dispatch can leave a planned steer on the old start.
        // Never move a dispatched operation away from its original journal.
        db!(tx.execute(
            "UPDATE task_detector_steers SET scope=?1 WHERE attempt_id=?2 AND state='planned'
             AND source_seq IN (SELECT source_seq FROM task_counter_observations
                 WHERE attempt_id=?2 AND native_turn_id=?3 AND rev=?4)",
            params![encode_json(&scope)?, scope.attempt_id, turn, scope.rev],
        ));
        return settle_observed_report_tx(tx, &scope, turn, now);
    }
    Ok(Vec::new())
}

fn observed_report_terminal_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
    turn_id: &str,
) -> Result<Option<(i64, String)>> {
    // A report request advances custody to another turn; its omission can
    // stop the Attempt. Let routing settle this failure first, under its
    // original turn binding, even when the terminal beats the SEND receipt.
    // Drive the event lookup from this Attempt's observations, not every
    // turn.completed in the journal.
    Ok(db!(conn
        .query_row(
            "SELECT o.source_seq,o.runtime_id FROM task_counter_observations o
         CROSS JOIN events e ON e.seq=o.source_seq
         JOIN task_attempt_custody c ON c.attempt_id=o.attempt_id
         WHERE o.attempt_id=?1 AND o.native_turn_id=?3
           AND (o.runtime_id=?2 OR (?5 AND c.native_ref IS NOT NULL AND c.native_scope IS NOT NULL))
           AND o.rev=?4 AND e.kind='turn.completed' AND e.source='runtime' AND e.family='turn'
           AND e.current=1 AND json_extract(e.data,'$.outcome') IN ('success','failure')
           AND (json_extract(e.data,'$.outcome')='success'
             OR e.seq <= (SELECT seq FROM task_provider_cursor WHERE id=1))
           AND COALESCE(json_type(e.data,'$.provider_restriction'),'null') != 'object'
           AND (json_extract(e.data,'$.outcome') != 'failure'
             OR COALESCE(json_extract(e.data,'$.origin'),'null') != 'provider'
             OR COALESCE(json_extract(e.data,'$.native_error.code'),'null')
               = 'codex_ambiguous_response_429')
           AND c.turn_id=?3 AND c.turn_start_state='applied' AND c.stop_proof_json IS NULL
           AND NOT EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.attempt_id=?1
             AND s.state IN ('planned','sending','unknown'))
           AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=?1
             AND i.kind IN ('revision_changed','stop') AND i.state IN ('planned','sending','unknown'))
         ORDER BY o.source_seq DESC LIMIT 1",
            params![scope.attempt_id, runtime.op_id, turn_id, scope.rev, scope == runtime],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()))
}

/// A deployment can find an auxiliary Attempt whose exact terminal was
/// recorded by the previous binary. Reuse the same report evidence instead
/// of treating any historical Manager completion as the current turn.
pub(super) fn pending_aux_report_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<(CommandScope, String)>> {
    let start: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM tasks t
             JOIN task_attempts a ON a.attempt_id=t.current_attempt_id AND a.task_id=t.id AND a.gen=t.gen
             JOIN task_runtime_intents i ON i.attempt_id=a.attempt_id AND i.task_id=t.id AND i.gen=t.gen
             WHERE t.id=?1 AND t.status='held' AND t.plan_pending_id IS NULL
                AND a.status='running' AND a.authorized_rev=t.rev
                AND ((a.role='manager' AND t.held_reason='children')
                   OR (a.role='analyst' AND t.held_reason='analysis'))
                AND i.kind='start' AND i.source_state='open'
             ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1",
            [task],
            |row| row.get(0),
        )
        .optional());
    let Some(start) = start else { return Ok(None) };
    let runtime = runtime::decode_runtime_json(&start)?;
    if task_source_runtime_on(conn, &runtime)?.as_ref() != Some(&runtime) {
        return Ok(None);
    }
    let Some(scope) = current_input_scope_on(conn, &runtime)? else {
        return Ok(None);
    };
    let Some(turn) = acknowledged_turn(conn, &scope)? else {
        return Ok(None);
    };
    if observed_report_terminal_on(conn, &runtime, &scope, &turn)?.is_none() {
        return Ok(None);
    }
    Ok(Some((scope, turn)))
}

impl Store {
    pub fn settle_pending_aux_report(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some((scope, turn)) = pending_aux_report_on(tx, task)? else {
                return Ok(Vec::new());
            };
            settle_observed_report_tx(tx, &scope, &turn, now)
        })
    }
}

/// The last required fact (terminal, input receipt or routing decision) settles the report.
/// The same outbox row fences replay and identifies a refused report request.
pub(super) fn settle_observed_report_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let Some(runtime) = task_source_runtime_on(tx, scope)? else {
        return Ok(Vec::new());
    };
    let terminal = observed_report_terminal_on(tx, &runtime, scope, turn_id)?;
    let Some((source_seq, observed_runtime)) = terminal else {
        return Ok(Vec::new());
    };
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = running_attempt(&state, scope) else {
        return Ok(Vec::new());
    };
    let (prefix, blocker) = match attempt.role {
        AttemptRole::Reviewer => (REVIEW_REQUEST, None),
        AttemptRole::Analyst => (ANALYST_REQUEST, None),
        AttemptRole::Manager => {
            if super::claim_admission::pending_task_plan_on(tx, &scope.task)?.is_some() {
                return Ok(Vec::new());
            }
            (MANAGER_REQUEST, None)
        }
        AttemptRole::Executor => {
            if state.status != TaskStatus::Running || pending_done(tx, &scope.task)? {
                return Ok(Vec::new());
            }
            (
                EXECUTOR_REQUEST,
                turn_blocker_on(tx, scope, &observed_runtime, turn_id, source_seq)?,
            )
        }
    };
    let mut stop_data = json!({"scope": scope, "source_seq": source_seq, "role":attempt.role});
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
        // An explicit idle steer can occupy this terminal's unique outbox
        // slot. A proven refusal must settle it, not insert a second row.
        let prior: Option<bool> = db!(tx
            .query_row(
                "SELECT s.state='applied' AND s.op_id=?3 || o.source_seq
                    AND s.applied_turn_id IS ?5 AND o.runtime_id=?6
                    AND o.native_turn_id<>?5 AND o.source_seq<?4
                 FROM task_counter_observations o
                 JOIN task_detector_steers s ON s.source_seq=o.source_seq
                 WHERE o.attempt_id=?1 AND o.rev=?2
                   AND (s.op_id=(?3 || o.source_seq) OR o.source_seq=?4)
                 ORDER BY o.source_seq DESC LIMIT 1",
                params![
                    scope.attempt_id,
                    scope.rev,
                    prefix,
                    source_seq,
                    turn_id,
                    observed_runtime
                ],
                |row| row.get(0),
            )
            .optional());
        stop_data["reason"] = json!("missing_report");
        let Some(repeated) = prior else {
            let op_id = format!("{prefix}{source_seq}");
            plan_steer_tx(tx, scope, &op_id, source_seq, now)?;
            stop_data["action"] = json!("steer");
            stop_data["detail"] =
                json!("Turn completed without a report. Requesting it once in the same session.");
            return Ok(vec![insert_task_event(
                tx,
                now,
                "task.stop",
                &scope.task,
                stop_data,
            )?]);
        };
        stop_data["action"] = json!("reassign");
        stop_data["detail"] = json!(if repeated {
            "The follow-up turn also ended without a report. Stopping the Attempt."
        } else {
            "The report request could not be dispatched. Stopping the Attempt."
        });
        TaskExecutionEvent::ReportMissing {
            repeated,
            scope: scope.clone(),
            stop_op_id: format!("{MISSING_REPORT_STOP}{source_seq}"),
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

/// A reviewer's live turn ended unknown: the harness answered with an
/// internal error that proves neither success nor failure. Returns the
/// stop scope and the native turn id when the current reviewer assignment
/// in `state` is running, has no stop in flight, and its own turn is
/// unsettled: either the initial send never receipted, or the committed
/// turn.unknown with an unconfirmed native terminal names the current turn
/// and no terminal was read back for it. Anything else — executors
/// included, whose unknown turns stay on the readback path — yields nothing.
pub(super) fn reviewer_unknown_turn_on(
    conn: &Connection,
    state: &TaskExecutionState,
) -> Result<Option<(CommandScope, String)>> {
    if state.status != TaskStatus::Review {
        return Ok(None);
    }
    let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
        attempt.role == AttemptRole::Reviewer && attempt.status == AttemptStatus::Running
    }) else {
        return Ok(None);
    };
    // A stop already requested settles this unknown end on the ordinary
    // path; a settled stop already opened the slot for reassignment.
    let stop_open: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_runtime_intents WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND kind='stop')",
        params![state.task_id, attempt.r#gen, attempt.id],
        |row| row.get(0),
    ));
    if stop_open {
        return Ok(None);
    }
    let (custody_turn, busy): (Option<String>, bool) = db!(conn
        .query_row(
            "SELECT c.turn_id,
               (EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.task_id=c.task_id
                  AND s.attempt_id=c.attempt_id AND s.state IN ('sending','unknown'))
                OR EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=c.task_id
                  AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='revision_changed'
                  AND i.state IN ('sending','unknown')))
             FROM task_attempt_custody c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
            params![state.task_id, attempt.r#gen, attempt.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional())
    .unwrap_or((None, false));
    // An in-flight steer or revision input settles first.
    if busy {
        return Ok(None);
    }
    // Only the attempt's own concluded unknown end: the adapter commits
    // turn.unknown exactly when it gives up waiting for a terminal, so a
    // healthy in-flight send — which has no such row — never matches.
    let journal_turn: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(e.data,'$.turn_id') FROM events e
              WHERE e.task_id=?1 AND e.task_gen=?2 AND e.attempt_id=?3 AND e.kind='turn.unknown'
                AND json_extract(e.data,'$.reason')='native_terminal_unconfirmed'
              ORDER BY e.seq DESC LIMIT 1",
            params![state.task_id, state.r#gen, attempt.id],
            |row| row.get(0),
        )
        .optional());
    let Some(journal_turn) = journal_turn.filter(|turn| !turn.trim().is_empty()) else {
        return Ok(None);
    };
    // The current turn must name the committed unknown and have no
    // terminal. A send with no receipt never opened a turn here, so it
    // stays on the existing readback; only a receipted turn is stopped.
    let Some(current) = custody_turn.filter(|current| current == &journal_turn) else {
        return Ok(None);
    };
    let runtime_id: Option<String> = db!(conn
        .query_row(
            "SELECT i.op_id FROM task_runtime_intents i WHERE i.task_id=?1 AND i.gen=?2
               AND i.attempt_id=?3 AND i.kind='start'
             ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1",
            params![state.task_id, attempt.r#gen, attempt.id],
            |row| row.get(0),
        )
        .optional());
    // The probe scope carries no new input; only the terminal read below
    // uses it. The settled stop carries the op id.
    let probe = CommandScope {
        op_id: format!("{REVIEW_TURN_UNKNOWN_STOP}probe-{}", attempt.id),
        task: state.task_id.clone(),
        rev: attempt.authorized_rev,
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    let terminal = match runtime_id {
        Some(runtime_id) => source::task_terminal_outcome(conn, &probe, &runtime_id, &current)?,
        None => None,
    };
    if terminal.is_some() {
        return Ok(None);
    }
    let turn_id = current;
    // The attempt id scopes the deterministic op id: op_id is the intent
    // primary key, and a native turn id alone could repeat across attempts.
    let stop_op_id = format!(
        "{REVIEW_TURN_UNKNOWN_STOP}{attempt}-{turn}",
        attempt = attempt.id,
        turn = turn_id
    );
    let scope = CommandScope {
        op_id: stop_op_id,
        task: state.task_id.clone(),
        rev: attempt.authorized_rev,
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    scope.validate()?;
    Ok(Some((scope, turn_id)))
}

/// Stop a reviewer whose live turn ended unknown, through the ordinary Stop
/// with its proof. After proof the existing independent-route rule assigns
/// the next reviewer for the same subject; a verdict that arrived before
/// the stop counts, one after it does not. Executors are untouched.
pub(super) fn settle_reviewer_turn_unknown_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    now: i64,
) -> Result<Vec<Event>> {
    let Some((scope, turn_id)) = reviewer_unknown_turn_on(tx, state)? else {
        return Ok(Vec::new());
    };
    let stop_op_id = scope.op_id.clone();
    let stop_data = json!({
        "scope": scope, "role": AttemptRole::Reviewer, "reason": "review_turn_unknown",
        "action": "reassign", "turn_id": turn_id,
        "detail": "Review turn ended unknown after a harness error that proves neither success nor failure. Stopping the reviewer; a verdict that arrived before the stop counts.",
    });
    let event = TaskExecutionEvent::ReviewTurnUnknown {
        scope,
        stop_op_id: stop_op_id.clone(),
    };
    let transition = reduce_task_execution(state, &event)?;
    let mut events = vec![insert_task_event(
        tx,
        now,
        "task.stop",
        &state.task_id,
        stop_data,
    )?];
    events.extend(persist_task_result_transition_tx(tx, &transition, now)?);
    Ok(events)
}

// Both auxiliary roles need two exact, adjacent unanswered reminders.
// The assignment and the evidence which consumes a failure are role-specific.
const PROVED_OMISSION: &str = "
           SELECT p.attempt_id,i.op_id FROM pair p
           JOIN task_attempt_custody c ON c.attempt_id=p.attempt_id AND c.task_id=?1 AND c.gen=?3
           JOIN task_detector_steers s ON s.attempt_id=p.attempt_id AND s.task_id=?1
           JOIN task_counter_observations reminder ON reminder.source_seq=s.source_seq
           JOIN task_counter_observations terminal ON terminal.attempt_id=p.attempt_id
             AND terminal.task_id=?1 AND terminal.rev=?2 AND terminal.gen=?3
             AND terminal.runtime_id=reminder.runtime_id AND terminal.native_turn_id=s.applied_turn_id
             AND terminal.native_turn_id<>reminder.native_turn_id AND terminal.source_seq>reminder.source_seq
           JOIN task_runtime_intents i ON i.op_id=?7 || terminal.source_seq
             AND i.task_id=?1 AND i.rev=?2 AND i.gen=?3 AND i.attempt_id=p.attempt_id
           WHERE s.state='applied' AND s.op_id=?6 || reminder.source_seq
             AND reminder.task_id=?1 AND reminder.attempt_id=p.attempt_id
             AND reminder.rev=?2 AND reminder.gen=?3
             AND i.kind='stop' AND i.state='confirmed_absent' AND i.source_state='closed'
             AND CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason') ELSE i.reason END
               ='missing_report'
             AND c.stop_proof_json IS NOT NULL";

/// The caller has just closed the current Stop in this transaction. Only
/// the preceding Manager assignment can establish recurrence; an older
/// failure may belong to an already diagnosed series.
pub(super) fn previous_manager_omission_on(
    conn: &Connection,
    current: &CommandScope,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            &format!(
                "WITH assignment AS (
           SELECT a.* FROM task_attempts a JOIN tasks t
             ON t.id=a.task_id AND t.rev=a.authorized_rev AND t.gen=a.gen
            AND t.current_attempt_id=a.attempt_id
           WHERE a.task_id=?1 AND a.authorized_rev=?2 AND a.gen=?3 AND a.attempt_id=?4
             AND a.role='manager' AND a.status='stopped' AND t.status='held'
             AND t.held_reason='children' AND t.plan_ready=0 AND t.plan_pending_id IS NULL
         ), pair AS (
           SELECT attempt_id FROM assignment
           UNION ALL SELECT p.attempt_id FROM task_attempts p
             WHERE p.attempt_id=(SELECT a.attempt_id FROM task_attempts a, assignment c
               WHERE a.task_id=c.task_id AND a.gen=c.gen AND a.authorized_rev=c.authorized_rev
                 AND a.role='manager' AND a.n<c.n ORDER BY a.n DESC LIMIT 1)
               AND p.status='stopped'
         ), proved AS (
           {PROVED_OMISSION}
             AND NOT EXISTS (
               SELECT 1 FROM task_analysis_subjects seen
               WHERE seen.task_id=?1 AND seen.rev=?2 AND seen.gen=?3
                 AND seen.executor_attempt_id=p.attempt_id
             )
         )
         SELECT prior.op_id FROM proved prior
         WHERE prior.attempt_id<>?4 AND EXISTS (
           SELECT 1 FROM proved latest WHERE latest.attempt_id=?4 AND latest.op_id=?5
         )"
            ),
            params![
                current.task,
                current.rev,
                current.r#gen,
                current.attempt_id,
                current.op_id,
                MANAGER_REQUEST,
                MISSING_REPORT_STOP,
            ],
            |row| row.get(0),
        )
        .optional()))
}

/// Retain only adjacent omissions of the current immutable analysis packet.
pub(super) fn repeated_analyst_omission_on(
    conn: &Connection,
    task: &str,
    rev: i64,
    generation: i64,
    attempt: &str,
    packet: &str,
) -> Result<Option<String>> {
    Ok(db!(conn.query_row(
        &format!("WITH assigned AS (
           SELECT a.attempt_id,a.n,a.status FROM task_attempts a
           WHERE a.task_id=?1 AND a.authorized_rev=?2 AND a.gen=?3 AND a.role='analyst'
             AND EXISTS (SELECT 1 FROM task_runtime_intents start
               WHERE start.task_id=?1 AND start.rev=?2 AND start.gen=?3
                 AND start.attempt_id=a.attempt_id AND start.kind='start'
                 AND json_valid(start.reason) AND json_extract(start.reason,'$.analysis_packet_digest')=?5)
         ), pair AS (
           SELECT attempt_id FROM assigned WHERE attempt_id=?4 AND status='stopped'
           UNION ALL SELECT p.attempt_id FROM assigned p
             WHERE p.attempt_id=(SELECT a.attempt_id FROM assigned a,assigned current
               WHERE current.attempt_id=?4 AND a.n<current.n ORDER BY a.n DESC LIMIT 1)
               AND p.status='stopped'
         ), proved AS (
           {PROVED_OMISSION}
             AND CASE WHEN json_valid(i.reason) THEN json_type(i.reason,'$.analysis_repair_pending') IS NULL ELSE 1 END
         )
         SELECT latest.op_id FROM proved latest WHERE latest.attempt_id=?4
         AND EXISTS (SELECT 1 FROM proved prior WHERE prior.attempt_id<>?4)"),
        params![task,rev,generation,attempt,packet,ANALYST_REQUEST,MISSING_REPORT_STOP],
        |row| row.get(0),
    ).optional()))
}

pub(super) struct ReviewFailure {
    pub binding: AcceptedRouteBinding,
    pub outcome: String,
    pub stop: CommandScope,
}

/// Only a settled Stop on the frozen assignment is evidence. For a missing
/// report also prove refusal on the original turn or an unanswered follow-up.
/// A resolved diagnosis consumes only the exact Attempts in its packet.
pub(super) fn review_failures_on(
    conn: &Connection,
    subject: &core::api::TaskVerdictSubject,
) -> Result<Vec<ReviewFailure>> {
    let (task, rev, generation) = subject.coordinates();
    // The assignment is admitted under its Start ID. Probe those receipts
    // instead of scanning all admissions once per settled Stop.
    let mut statement = db!(conn.prepare_cached(
        "SELECT a.route_binding_json,i.reason,i.scope_json,
           (SELECT s.state FROM task_counter_observations o
            JOIN task_detector_steers s ON s.source_seq=o.source_seq AND s.attempt_id=o.attempt_id
              AND s.op_id=?5 || o.source_seq
            JOIN task_counter_observations terminal ON terminal.attempt_id=o.attempt_id
              AND terminal.runtime_id=o.runtime_id AND terminal.rev=o.rev
            WHERE o.task_id=a.task_id AND o.gen=a.gen AND o.attempt_id=a.attempt_id
              AND o.rev=i.rev AND o.runtime_id=r.id AND i.op_id=?6 || terminal.source_seq
              AND ((s.state='refused' AND terminal.source_seq=o.source_seq)
                OR (s.state='applied' AND terminal.source_seq>o.source_seq)))
         FROM task_attempts a
         JOIN task_attempt_custody c USING(task_id,gen,attempt_id)
         JOIN task_runtime_intents i USING(task_id,gen,attempt_id)
         JOIN task_runtime_intents start USING(task_id,gen,attempt_id)
         JOIN task_admissions r ON r.id=start.op_id AND r.task_id=a.task_id
           AND r.principal='attempt:' || a.attempt_id || ':' || i.rev
         WHERE a.task_id=?1 AND a.authorized_rev=?2 AND i.rev=?2 AND a.gen=?3
           AND start.kind='start' AND i.kind='stop' AND i.state='confirmed_absent'
           AND a.role='reviewer' AND a.status='stopped' AND r.digest=?4 AND r.method=?7
           AND c.stop_proof_json IS NOT NULL
           AND a.attempt_id NOT IN (
             SELECT attempt.value FROM task_analysis_subjects d,
               json_each(d.evidence,'$.stop.failures') failure,
               json_each(failure.value,'$.attempts') attempt
             WHERE d.task_id=?1 AND d.rev=?2 AND d.gen=?3 AND d.closed_at IS NOT NULL
               AND d.verdict IS NOT NULL AND json_extract(d.evidence,'$.stop.reason')='missing_report'
               AND attempt.type='text')
         ORDER BY a.n DESC"
    ));
    let mut rows = db!(statement.query(params![
        task,
        rev,
        generation,
        canonical::digest_serializable(subject)?,
        REVIEW_REQUEST,
        MISSING_REPORT_STOP,
        analysis::REVIEW_ASSIGNMENT,
    ]));
    let mut failures = Vec::new();
    while let Some(row) = db!(rows.next()) {
        let reason = TaskIntentReason::read(db!(row.get(1)))?.reason;
        // A settled reviewer Stop with proof is evidence for route
        // selection. An unknown turn end counts under its exact reason;
        // owner pauses, provider holds and launch refusals are not
        // reviewer failures and stay out of the repeat comparison.
        let outcome = match reason.as_deref() {
            Some(
                "review_runtime_exited"
                | "review_ttl"
                | "review_launch_failed"
                | "review_turn_unknown",
            ) => reason,
            Some("missing_report") => db!(row.get(3)),
            _ => None,
        };
        let Some(outcome) = outcome else { continue };
        failures.push(ReviewFailure {
            binding: decode_runtime_json(&db!(row.get::<_, String>(0)))?,
            outcome,
            stop: decode_runtime_json(&db!(row.get::<_, String>(2)))?,
        });
    }
    Ok(failures)
}

fn decode_snapshot(encoded: &str) -> Result<TaskTurnSnapshot> {
    serde_json::from_str(encoded).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task snapshot is invalid",
        )
    })
}

type CheckEvidence = (String, Option<(String, String)>);

fn task_check_evidence_on(
    conn: &Connection,
    scope: &CommandScope,
    fingerprint: &str,
    project_check_required: bool,
) -> Result<Option<CheckEvidence>> {
    let workflow_rev: i64 = db!(conn.query_row(
        "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1 AND rev=?2",
        params![scope.task, scope.rev],
        |row| row.get(0),
    ));
    let workflow = definitions::workflow_at_revision(conn, workflow_rev)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task workflow is missing",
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
        "SELECT check_id,status,exit_code,output_digest,id,
                CASE WHEN attempt_id=?5 AND status='failed' AND exit_code IS NOT NULL
                      AND length(CAST(findings AS BLOB))<=?6 THEN findings END
         FROM (
             SELECT id,attempt_id,check_id,status,exit_code,output_digest,findings,
               ROW_NUMBER() OVER (PARTITION BY check_id ORDER BY finished_at DESC,started_at DESC,id DESC) AS latest
             FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 AND detector_fingerprint=?4
               AND status<>'superseded'
         ) WHERE latest=1 ORDER BY check_id",
    ));
    let mut rows = db!(rows.query(params![
        scope.task,
        scope.rev,
        scope.r#gen,
        fingerprint,
        scope.attempt_id,
        core::limits::MAX_TEXT_BYTES as i64,
    ]));
    let mut correction = None;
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
        if correction.is_none()
            && let Some(findings) = db!(row.get::<_, Option<String>>(5))
            && !findings.trim().is_empty()
        {
            correction = Some((db!(row.get(4)), findings));
        }
        keys.insert(id, (status, exit_code, output));
    }
    let checks = keys
        .into_iter()
        .map(|(id, (status, exit_code, output))| (id, status, exit_code, output))
        .collect::<Vec<_>>();
    encode_json(&checks).map(|check_key| Some((check_key, correction)))
}

#[cfg(test)]
#[test]
fn detector_steer_keeps_exact_applied_turn_and_rejects_stale_binding() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let mut store = Store::open(&path).unwrap();
    let scope = CommandScope {
        op_id: "manager-runtime".into(),
        task: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
        rev: 1,
        r#gen: 1,
        attempt_id: "manager".into(),
    };
    let mut steer = TaskDetectorSteer {
        scope,
        op_id: "manager-report-101".into(),
        previous_turn_id: "original".into(),
        state: TaskDispatchState::Sending,
        runtime: None,
    };
    let tx = store.connection.transaction().unwrap();
    tx.execute_batch(
        "INSERT INTO tasks(id,rev,status,gen,request,scope,kind,mode,review,depends,
            budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,
            created_at,updated_at,current_attempt_id)
         VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,'held',1,'{}','[]','report','aggregate',0,'[]',
            '01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,0,'{}',1,1,'manager');
         INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
            budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,'manager',1,'manager',1,'running','spent','observed',0,'{}',1,1);
         INSERT INTO task_counter_observations (attempt_id,runtime_id,native_turn_id,
            task_id,rev,gen,source_seq,digest,applied,outcome)
         VALUES ('manager','manager-runtime','original','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,101,x'00',0,'null'),
                ('manager','manager-runtime','follow-up','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,102,x'00',0,'null');
         INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,updated_at)
         VALUES ('legacy','01ARZ3NDEKTSV4RRFFQ69G5FAV','manager',102,'{}','applied',1);",
    ).unwrap();
    tx.execute(
        "INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,updated_at)
         VALUES (?1,'01ARZ3NDEKTSV4RRFFQ69G5FAV','manager',101,?2,'sending',1)",
        params![steer.op_id, encode_json(&steer.scope).unwrap()],
    ).unwrap();
    let mut wrong = steer.scope.clone();
    wrong.rev = 2;
    std::mem::swap(&mut steer.scope, &mut wrong);
    assert_eq!(settle_detector_steer_receipt_tx(
        &tx, &steer, TaskDispatchState::Applied, Some("wrong"), 2,
    ).unwrap(), 0);
    std::mem::swap(&mut steer.scope, &mut wrong);
    // The native completion (102) may be committed before the receipt.
    assert_eq!(
        settle_detector_steer_receipt_tx(
            &tx,
            &steer,
            TaskDispatchState::Applied,
            Some("follow-up"),
            3,
        )
        .unwrap(),
        1
    );
    assert_eq!(settle_detector_steer_receipt_tx(
        &tx, &steer, TaskDispatchState::Applied, Some("wrong"), 4,
    ).unwrap(), 0);
    tx.execute_batch(
        "UPDATE tasks SET held_reason='children' WHERE id='01ARZ3NDEKTSV4RRFFQ69G5FAV';
         UPDATE task_attempts SET n=2,status='stopped' WHERE attempt_id='manager';
         INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
            budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,'prior',1,'manager',1,'stopped','spent','observed',0,'{}',1,1);
         INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,
            stop_proof_json,updated_at)
         VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,'manager','task','{}',1),
                ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,'prior','task','{}',1);
         INSERT INTO task_counter_observations (attempt_id,runtime_id,native_turn_id,
            task_id,rev,gen,source_seq,digest,applied,outcome)
         VALUES ('prior','prior-runtime','first','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,99,x'00',0,'null'),
                ('prior','prior-runtime','expected','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,100,x'00',0,'null');
         INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,
            updated_at,applied_turn_id)
         VALUES ('manager-report-99','01ARZ3NDEKTSV4RRFFQ69G5FAV','prior',99,'{}','applied',1,'wrong');
         INSERT INTO task_runtime_intents (op_id,task_id,rev,gen,attempt_id,kind,reason,
            state,source_state,scope_json,created_at,updated_at)
         VALUES ('missing-report-stop-100','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,'prior','stop','missing_report',
                 'confirmed_absent','closed','{}',1,1),
                ('missing-report-stop-102','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,'manager','stop','missing_report',
                 'confirmed_absent','closed','{}',1,1);"
    ).unwrap();
    let stop = CommandScope {
        op_id: "missing-report-stop-102".into(),
        ..steer.scope.clone()
    };
    assert_eq!(previous_manager_omission_on(&tx, &stop).unwrap(), None);
    tx.execute(
        "UPDATE task_detector_steers SET applied_turn_id='expected' WHERE op_id='manager-report-99'",
        [],
    ).unwrap();
    assert_eq!(
        previous_manager_omission_on(&tx, &stop).unwrap(),
        Some("missing-report-stop-100".into())
    );
    let stale = CommandScope {
        rev: 2,
        ..stop.clone()
    };
    assert_eq!(previous_manager_omission_on(&tx, &stale).unwrap(), None);
    tx.execute(
        "UPDATE tasks SET counters=?1 WHERE id='01ARZ3NDEKTSV4RRFFQ69G5FAV'",
        [crate::tasks::initial_task_counters().unwrap()],
    )
    .unwrap();
    let binding = serde_json::json!({
        "route_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","routes_rev":1,"harness":core::api::SUPPORTED_HARNESSES[0],"verified_version":"1",
        "model":"01ARZ3NDEKTSV4RRFFQ69G5FAV","account_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","process_profile_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "process_profile_rev":"01ARZ3NDEKTSV4RRFFQ69G5FAV"
    });
    tx.execute(
        "UPDATE task_attempts SET route_binding_json=?1 WHERE task_id='01ARZ3NDEKTSV4RRFFQ69G5FAV'",
        [binding.to_string()],
    )
    .unwrap();
    let proof = insert_task_event(
        &tx,
        6,
        "task.stop_confirmed",
        &stop.task,
        serde_json::to_value(TaskExecutionFact::StopConfirmed {
            scope: stop.clone(),
        })
        .unwrap(),
    )
    .unwrap();
    let previous = previous_manager_omission_on(&tx, &stop).unwrap().unwrap();
    let events =
        super::analysis::enter_manager_omission_analysis_tx(&tx, &stop, &proof, &previous, 6)
            .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "task.analysis_requested")
            .count(),
        1
    );
    assert_eq!(previous_manager_omission_on(&tx, &stop).unwrap(), None);
    tx.commit().unwrap();
    assert!(
        store
            .ready_task_manager(&stop.task, None)
            .unwrap()
            .is_none()
    );
    let subject = store.task_analysis_subject(&stop.task).unwrap().unwrap();
    assert!(store.task_analysis_admission(&subject).unwrap().is_none());
    let wait = crate::tasks::task_owner_wait_on(&store.connection, &stop.task, "analysis").unwrap();
    assert!(wait.next_step.contains("retained Manager Workspace"));
    assert_eq!(wait.next_at_ms, None);

    let root_path = root.to_string_lossy();
    store
        .connection
        .execute(
            "INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
          requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at)
         VALUES ('task:manager',1,'01ARZ3NDEKTSV4RRFFQ69G5FAV',?1,?1,'01ARZ3NDEKTSV4RRFFQ69G5FAV',
            '0123456789012345678901234567890123456789',?1,'[]','ready',7)",
            [root_path.as_ref()],
        )
        .unwrap();
    store.connection.execute(
        "UPDATE task_attempt_custody SET workspace_id='task:manager' WHERE attempt_id='manager'", [],
    ).unwrap();
    let admission = store.task_analysis_admission(&subject).unwrap().unwrap();
    assert_eq!(admission.source_role, AttemptRole::Manager);
    assert_eq!(admission.source_scope.attempt_id, stop.attempt_id);
    assert!(
        store
            .ready_task_manager(&stop.task, None)
            .unwrap()
            .is_none()
    );
    drop(store);

    let mut store = Store::open(&path).unwrap();
    let bindings: (Option<String>, Option<String>) = store
        .connection
        .query_row(
            "SELECT
           (SELECT applied_turn_id FROM task_detector_steers WHERE op_id='manager-report-101'),
           (SELECT applied_turn_id FROM task_detector_steers WHERE op_id='legacy')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(bindings, (Some("follow-up".into()), None));
    // The original analysis packet stays immutable across two failed Analysts
    // and the Owner's acknowledgement of the exact closed Stop.
    for (id, n, first, second, packet) in [
        ("analyst-a", 1, 201, 202, subject.packet_digest.as_str()),
        ("analyst-b", 2, 203, 204, subject.packet_digest.as_str()),
    ] {
        store.connection.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
               budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
             VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,?1,1,'analyst',?2,'stopped','spent','observed',0,?3,10,10)",
            params![id,n,binding.to_string()],
        ).unwrap();
        store
            .connection
            .execute(
                "INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,
               stop_proof_json,updated_at)
             VALUES ('01ARZ3NDEKTSV4RRFFQ69G5FAV',1,?1,'task','{}',10)",
                [id],
            )
            .unwrap();
        store.connection.execute(
            "INSERT INTO task_counter_observations(attempt_id,runtime_id,native_turn_id,task_id,
               rev,gen,source_seq,digest,applied,outcome)
             VALUES (?1,?1,'first','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,?2,x'00',0,'null'),
                    (?1,?1,'second','01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,?3,x'00',0,'null')",
            params![id,first,second],
        ).unwrap();
        store.connection.execute(
            "INSERT INTO task_detector_steers(op_id,task_id,attempt_id,source_seq,scope,state,
               updated_at,applied_turn_id) VALUES (?1,'01ARZ3NDEKTSV4RRFFQ69G5FAV',?2,?3,'{}','applied',10,'second')",
            params![format!("analyst-report-{first}"),id,first],
        ).unwrap();
        let start = serde_json::json!({"analysis_packet_digest":packet}).to_string();
        store.connection.execute(
            "INSERT INTO task_runtime_intents (op_id,task_id,rev,gen,attempt_id,kind,reason,
              state,source_state,scope_json,created_at,updated_at)
             VALUES (?1,'01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,?1,'start',?3,'applied','closed','{}',9,10),
                    (?2,'01ARZ3NDEKTSV4RRFFQ69G5FAV',1,1,?1,'stop','missing_report','confirmed_absent','closed','{}',9,10)",
            params![id,format!("missing-report-stop-{second}"),start],
        ).unwrap();
    }
    store.connection.execute_batch(
        "UPDATE tasks SET current_attempt_id='analyst-b' WHERE id='01ARZ3NDEKTSV4RRFFQ69G5FAV';
         UPDATE task_analysis_subjects SET analyst_attempt_id='analyst-b' WHERE task_id='01ARZ3NDEKTSV4RRFFQ69G5FAV';
         UPDATE task_runtime_intents SET reason='{}' WHERE op_id='analyst-a';"
    ).unwrap();
    assert_eq!(
        repeated_analyst_omission_on(
            &store.connection,
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1,
            1,
            "analyst-b",
            &subject.packet_digest,
        )
        .unwrap(),
        None
    );
    store
        .connection
        .execute(
            "UPDATE task_runtime_intents SET reason=?1 WHERE op_id='analyst-a'",
            [serde_json::json!({"analysis_packet_digest":subject.packet_digest}).to_string()],
        )
        .unwrap();
    let tx = store.connection.transaction().unwrap();
    let state = load_task_execution_state_on(&tx, "01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
    let event = super::analysis::record_analyst_exit_tx(&tx, &state, 11)
        .unwrap()
        .unwrap();
    assert_eq!(event.kind, "task.analyst_repair_required");
    tx.commit().unwrap();
    assert!(
        store
            .task_analysis_subject("01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .unwrap()
            .is_none()
    );
    assert!(store.task_analysis_admission(&subject).unwrap().is_none());
    let wait = crate::tasks::task_owner_wait_on(
        &store.connection,
        "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "analysis",
    )
    .unwrap();
    assert_eq!(wait.next_at_ms, None);
    assert!(wait.owner_action.is_some());
    for (current, analyst, http) in [
        (true, "analyst-b", 403),
        (false, "analyst-b", 403),
        (true, "analyst-a", 403),
        (true, "analyst-b", 999),
    ] {
        let tx = store.connection.transaction().unwrap();
        let task = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let terminal = json!({
            "origin":"provider", "outcome":"failure",
            "provider_restriction":{"kind":"auth", "http_status":http, "code":"private_code"}
        });
        tx.execute(
            "INSERT INTO events(seq,ts,kind,family,source,native_id,task_id,task_rev,task_gen,
                 attempt_id,runtime_id,current,data)
             VALUES (204,10,'turn.completed','turn','runtime','second',?1,1,1,?2,?2,?3,?4)",
            params![task, analyst, current, terminal.to_string()],
        )
        .unwrap();
        let diagnostic = crate::tasks::task_owner_wait_on(&tx, task, "analysis").unwrap();
        if current && analyst == "analyst-b" && http == 403 {
            assert!(diagnostic.next_step.contains("auth (HTTP 403)"));
            assert!(!diagnostic.next_step.contains("private_code"));
            assert_eq!(diagnostic.owner_action, wait.owner_action);
        } else {
            assert_eq!(diagnostic, wait);
        }
    }
    let repair = core::api::TaskInfraFixedRequest {
        id: ulid::Ulid::from_parts(12, 1).to_string(),
        task_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
        expected_rev: 1,
    };
    let secrets = core::SecretPolicy::default();
    let stale_repair = core::api::TaskInfraFixedRequest {
        id: ulid::Ulid::from_parts(12, 2).to_string(),
        expected_rev: 2,
        ..repair.clone()
    };
    assert_eq!(
        store
            .mark_task_infra_fixed("owner", &stale_repair, &secrets, 12)
            .unwrap_err()
            .code,
        ErrorCode::StaleRevision,
    );
    assert_eq!(
        store
            .mark_task_infra_fixed("analyst", &repair, &secrets, 12)
            .unwrap_err()
            .code,
        ErrorCode::NotAllowed,
    );
    assert!(store.task_analysis_admission(&subject).unwrap().is_none());
    let (busy, _, _): (i64, i64, i64) = store
        .connection
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap();
    assert_eq!(busy, 0);
    drop(store);
    let copy = |name: &str| {
        let sub = root.join(name);
        std::fs::create_dir(&sub).unwrap();
        let db = sub.join("eliot.db");
        std::fs::copy(&path, &db).unwrap();
        db
    };
    let exact_path = copy("exact-replay");
    let mismatch_path = copy("wrong-replay");
    let legacy_path = copy("legacy-source");
    let legacy_replay_path = copy("legacy-replay");
    let mut store = Store::open(&path).unwrap();
    let applied = store
        .mark_task_infra_fixed("owner", &repair, &secrets, 13)
        .unwrap();
    assert!(
        applied
            .events
            .iter()
            .any(|event| event.kind == "task.infra_fixed")
    );
    assert!(
        applied
            .events
            .iter()
            .any(|event| event.kind == "task.analyst_repair_acknowledged"
                && event.data["stop_id"] == "missing-report-stop-204")
    );
    let seq = store
        .pending_task_control(Some(&repair.id))
        .unwrap()
        .unwrap();
    let (_, _, raw) = store.next_task_control(seq - 1).unwrap().unwrap();
    let mut exact = Store::open(&exact_path).unwrap();
    exact.replay_task_control(&raw, &secrets).unwrap();
    assert!(exact.task_analysis_admission(&subject).unwrap().is_some());
    drop(exact);

    let mut mismatch = Store::open(&mismatch_path).unwrap();
    mismatch.connection.execute_batch(
        "UPDATE task_runtime_intents SET reason=json_set(reason,'$.analysis_repair_pending',json('false'))
           WHERE op_id='missing-report-stop-204';
         UPDATE task_runtime_intents SET reason=(SELECT json_set(reason,'$.analysis_repair_pending',json('true'))
                  FROM task_runtime_intents WHERE op_id='missing-report-stop-204')
           WHERE op_id='missing-report-stop-202';"
    ).unwrap();
    assert!(mismatch.replay_task_control(&raw, &secrets).is_err());
    assert!(
        mismatch
            .task_analysis_admission(&subject)
            .unwrap()
            .is_none()
    );
    drop(mismatch);

    let legacy_store = |path: &std::path::Path| {
        let store = Store::open(path).unwrap();
        store.connection.execute_batch(
            "UPDATE task_runtime_intents SET reason='missing_report' WHERE op_id='missing-report-stop-204';
             UPDATE tasks SET counters=json_set(counters,'$.aux_restarts',3)
              WHERE id='01ARZ3NDEKTSV4RRFFQ69G5FAV';"
        ).unwrap();
        store
    };
    let mut legacy = legacy_store(&legacy_path);
    let accepted = legacy
        .mark_task_infra_fixed("owner", &repair, &secrets, 13)
        .unwrap();
    assert!(
        !accepted
            .events
            .iter()
            .any(|event| event.kind == "task.analyst_repair_acknowledged")
    );
    let seq = legacy
        .pending_task_control(Some(&repair.id))
        .unwrap()
        .unwrap();
    let (_, _, old_raw) = legacy.next_task_control(seq - 1).unwrap().unwrap();
    drop(legacy);
    let mut restored_legacy = legacy_store(&legacy_replay_path);
    restored_legacy
        .replay_task_control(&old_raw, &secrets)
        .unwrap();
    assert!(
        restored_legacy
            .task_analysis_admission(&subject)
            .unwrap()
            .is_some()
    );
    drop(restored_legacy);

    let replay = store
        .mark_task_infra_fixed("owner", &repair, &secrets, 14)
        .unwrap();
    assert_eq!(replay.value, applied.value);
    assert!(replay.events.is_empty());
    assert_eq!(
        store
            .task_analysis_subject("01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .unwrap()
            .unwrap(),
        subject
    );
    assert!(store.task_analysis_admission(&subject).unwrap().is_some());
    assert_eq!(
        repeated_analyst_omission_on(
            &store.connection,
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1,
            1,
            "analyst-b",
            &subject.packet_digest,
        )
        .unwrap(),
        None
    );
    drop(store);
    temp.close().unwrap();
}

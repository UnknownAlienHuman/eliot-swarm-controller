//! Durable Task check intents and their fenced settlement.

use super::task_attempts::{
    enter_task_analysis_tx, load_task_execution_state_on, persist_task_execution_transition_tx,
};
use super::tasks::{record_task_queue_ticket_tx, settle_task_submission_tx, task_summary};
use super::*;
use eliot_core::api::{ProjectPolicyCheck, TaskKind, TaskResult, TaskStatus};
use eliot_core::{
    AttemptStatus, CommandScope, TaskCheckContinuation, TaskCheckTransition, TaskExecutionEvent,
    TaskFactRequest, TaskResultTransition, WorkspacePreparationInput, reduce_task_execution,
};

const CURRENT_DONE: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN events e ON json_extract(e.data,'$.task_id')=t.id AND e.seq>t.done_seq
    WHERE e.kind='task.done_submitted' AND e.source='daemon'
      AND t.status='running' AND a.status='running' AND a.role='executor'
      AND json_extract(e.data,'$.scope.rev')=t.rev
      AND json_extract(e.data,'$.scope.gen')=t.gen
      AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id";

const READY_CHECK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    WHERE t.status='checking' AND a.status IN ('parked','stopped')";

const STALE_CHECK: &str = "
    FROM check_runs r JOIN tasks t ON t.id=r.task_id
    WHERE r.status IN ('queued','running') AND
       (t.rev<>r.rev OR t.gen<>r.gen OR t.current_attempt_id IS NOT r.attempt_id
        OR t.status='cancelled' OR json_extract(t.result,'$.check_run_id') IS NOT r.id)";

pub struct TaskDoneSubmission {
    pub scope: CommandScope,
    pub seq: i64,
    pub request: TaskFactRequest,
}

pub enum TaskDoneObservation {
    Change {
        base: String,
        tree: String,
        commit: String,
        detector_fingerprint: String,
        command: Option<ProjectPolicyCheck>,
    },
    MissingChange,
    Report,
    Unavailable(String),
}

pub struct TaskCheckRun {
    pub id: String,
    pub subject_key: String,
    pub command: ProjectPolicyCheck,
    pub running: bool,
}

pub struct TaskCheckWork {
    pub result: TaskResult,
    pub run: Option<TaskCheckRun>,
}

pub enum TaskCheckOutcome {
    Passed {
        output_digest: Option<String>,
    },
    Failed {
        exit_code: i32,
        findings: String,
        output_digest: Option<String>,
    },
    Error(String),
}

impl Store {
    pub fn task_result_work_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT t.id {CURRENT_DONE}
             UNION SELECT t.id {READY_CHECK}
             UNION SELECT t.id {STALE_CHECK}"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error)
    }

    pub fn has_task_result_work(&self, task: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT EXISTS(SELECT 1 {CURRENT_DONE} AND t.id=?1
             UNION ALL SELECT 1 {READY_CHECK} AND t.id=?1
             UNION ALL SELECT 1 {STALE_CHECK} AND t.id=?1)"
        );
        Ok(db!(self
            .connection
            .query_row(&sql, [task], |row| row.get(0))))
    }

    pub fn next_task_done_submission(&self, task: &str) -> Result<Option<TaskDoneSubmission>> {
        self.ensure_committed_reads()?;
        read_submission(&self.connection, task)
    }

    pub fn task_result(&self, task: &str) -> Result<Option<TaskResult>> {
        self.ensure_committed_reads()?;
        read_result(&self.connection, task)
    }

    pub fn task_result_workspace(&self, scope: &CommandScope) -> Result<WorkspacePreparationInput> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if !scope_is_current(&state, scope) {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task result scope is no longer current",
            ));
        }
        let raw: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT workspace_json FROM task_attempt_custody
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            )
            .optional())
        .flatten();
        decode(
            &raw.ok_or_else(|| {
                Error::new(ErrorCode::Unavailable, "Task Workspace is unavailable")
            })?,
        )
    }

    pub fn record_task_done_observation(
        &mut self,
        submission: &TaskDoneSubmission,
        observation: TaskDoneObservation,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let scope = &submission.scope;
            let Some(current) = read_submission(tx, &scope.task)? else {
                return Ok(Vec::new());
            };
            if current.scope != *scope || current.seq != submission.seq || current.request != submission.request {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let task = task_summary(tx, &scope.task)?;
            let mut result = None;
            let (disposition, event_kind, detail) = match observation {
                TaskDoneObservation::Change { base, tree, commit, command, detector_fingerprint } if task.kind == TaskKind::Change => {
                    let explanation = if submission.request.no_change {
                        if base != commit {
                            return Err(Error::new(ErrorCode::SourceIntegrity, "No-change observation is outside the frozen base"));
                        }
                        Some(submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "No-change submission has no explanation"))?)
                    } else {
                        None
                    };
                    let payload_digest = explanation.map(|text| core::task_revision_digest(text.as_bytes()));
                    let workflow_rev = db!(tx.query_row(
                        "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
                        [&scope.task], |row| row.get::<_, i64>(0),
                    ));
                    let check_run_id = if let Some(command) = command {
                        let key = core::task_revision_digest(encode_json(&json!({
                            "task": scope.task, "rev": scope.rev, "gen": scope.r#gen, "attempt_id": scope.attempt_id,
                            "kind": if explanation.is_some() { "no_change" } else { "change" },
                            "base": base, "tree": tree, "commit": commit, "payload_digest": payload_digest,
                            "workflow_rev": workflow_rev, "command": command,
                        }))?.as_bytes());
                        insert_check_run(tx, scope, &key, &command, &detector_fingerprint)?;
                        Some(scope.op_id.clone())
                    } else {
                        None
                    };
                    if let Some((explanation, payload_digest)) = explanation.zip(payload_digest) {
                        result = Some(TaskResult::NoChange {
                            scope: scope.clone(), base_oid: base, tree, explanation: explanation.clone(),
                            payload_digest, workflow_rev, check_run_id,
                        });
                        (TaskResultTransition::NoChange, "task.result_no_change", None)
                    } else {
                        result = Some(TaskResult::Change {
                            scope: scope.clone(), base, tree, commit, workflow_rev, check_run_id,
                        });
                        (TaskResultTransition::Change, "task.result_change", None)
                    }
                }
                TaskDoneObservation::MissingChange if task.kind == TaskKind::Change => {
                    (TaskResultTransition::MissingChange, "task.false_done", Some("No committed diff against the Workspace base.".to_owned()))
                }
                TaskDoneObservation::Report if task.kind == TaskKind::Report => {
                    let artifact = submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task report has no stored artifact"))?;
                    result = Some(TaskResult::Report {
                        scope: scope.clone(), artifact: artifact.clone(), payload_digest: core::task_revision_digest(artifact.as_bytes()),
                    });
                    (TaskResultTransition::Report { review: task.review }, "task.result_report", None)
                }
                TaskDoneObservation::Unavailable(detail) => {
                    (TaskResultTransition::Unavailable, "task.result_unavailable", Some(detail))
                }
                _ => return Err(Error::new(ErrorCode::SourceIntegrity, "Observed Task result does not match its kind")),
            };
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ResultSubmitted {
                scope: scope.clone(),
                result: disposition,
                park_op_id: format!("result-park-{}", scope.op_id),
            })?;
            settle_task_submission_tx(tx, scope, submission.seq, result.as_ref())?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            let fact = insert_daemon_event(tx, now, event_kind, "task", None, None, json!({
                "scope":scope,"submission_seq":submission.seq,"detail":detail,"false_done":transition.state.false_done,
            }))?;
            if event_kind == "task.false_done" && transition.state.false_done >= 2 {
                events.extend(enter_task_analysis_tx(tx,scope,&fact,now)?);
            }
            events.push(fact);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }

    pub fn supersede_stale_task_checks(&mut self, task: &str, now: i64) -> Result<()> {
        let sql = format!("SELECT EXISTS(SELECT 1 {STALE_CHECK} AND t.id=?1)");
        if db!(self
            .connection
            .query_row(&sql, [task], |row| row.get::<_, bool>(0)))
        {
            self.task_write(|tx| {
                let sql = format!(
                    "UPDATE check_runs SET status='superseded',finished_at=?2
                                   WHERE id IN (SELECT r.id {STALE_CHECK} AND t.id=?1)"
                );
                db!(tx.execute(&sql, params![task, now]));
                Ok(())
            })?;
        }
        Ok(())
    }

    pub fn task_check_work(&self, task: &str) -> Result<Option<TaskCheckWork>> {
        self.ensure_committed_reads()?;
        read_check_work(&self.connection, task)
    }

    pub fn begin_task_check(&mut self, task: &str, run: &TaskCheckRun, now: i64) -> Result<bool> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            if !check_matches(tx, task, Some(run))? {
                return Ok(false);
            }
            let changed = db!(tx.execute(
                "UPDATE check_runs SET status='running',started_at=?3
                 WHERE id=?1 AND subject_key=?2 AND status='queued'",
                params![run.id, run.subject_key, now],
            ));
            Ok(changed == 1)
        })
    }

    pub fn settle_task_check(
        &mut self,
        task: &str,
        run: Option<&TaskCheckRun>,
        outcome: TaskCheckOutcome,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            if !check_matches(tx, task, run)? {
                return Ok(Vec::new());
            }
            let result = read_result(tx, task)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "Checking Task has no frozen result")
            })?;
            let (scope, force_review) = match &result {
                TaskResult::Change { scope, .. } => (scope, false),
                TaskResult::NoChange { scope, .. } => (scope, true),
                TaskResult::Report { .. } => return Err(Error::new(ErrorCode::SourceIntegrity, "A report has no CheckRun")),
            };
            let state = load_task_execution_state_on(tx, task)?;
            let task_summary = task_summary(tx, task)?;
            let (status, exit_code, findings, reason, output_digest, disposition, event_kind) = match outcome {
                TaskCheckOutcome::Passed { output_digest } => (
                    "passed", Some(0), None, None, output_digest,
                    if run.is_some() && !task_summary.review && !force_review { TaskCheckTransition::GreenQueue } else { TaskCheckTransition::GreenReview },
                    "task.checks_green",
                ),
                TaskCheckOutcome::Failed { exit_code, findings, output_digest } => (
                    "failed", Some(exit_code), Some(findings), None, output_digest,
                    TaskCheckTransition::Red, "task.checks_red",
                ),
                TaskCheckOutcome::Error(reason) => (
                    "error", None, None, Some(reason), None, TaskCheckTransition::Error, "task.check_infra",
                ),
            };
            if let Some(run) = run {
                let changed = db!(tx.execute(
                    "UPDATE check_runs SET status=?3,exit_code=?4,output_digest=?5,findings=?6,reason=?7,finished_at=?8
                     WHERE id=?1 AND subject_key=?2 AND status='running'",
                    params![run.id,run.subject_key,status,exit_code,output_digest,findings,reason,now],
                ));
                if changed != 1 {
                    return Ok(Vec::new());
                }
            }
            let continuation = findings.as_ref().filter(|_| state.current_attempt.as_ref().is_some_and(
                |attempt| attempt.status == AttemptStatus::Parked
            )).map(|findings| TaskCheckContinuation {
                op_id: format!("result-resume-{}",scope.op_id),
                text: format!("Swarm's project check failed with exit code {}. Address the findings in this workspace, then submit done again.\n\n{findings}", exit_code.unwrap_or_default()),
            });
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ChecksSettled {
                scope: scope.clone(), outcome: disposition, continuation,
            })?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            let event = insert_daemon_event(tx, now, event_kind, "task", None, None, json!({
                "scope":scope,"check_run_id":run.map(|run| &run.id),"exit_code":exit_code,"reason":reason,"false_done":transition.state.false_done,
            }))?;
            if transition.state.status == TaskStatus::Queued {
                record_task_queue_ticket_tx(tx, task, event.seq)?;
            }
            if event_kind == "task.checks_red" && transition.state.false_done >= 2 {
                events.extend(enter_task_analysis_tx(tx,&scope,&event,now)?);
            }
            events.push(event);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }
}

fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task result evidence is invalid",
        )
    })
}

fn read_submission(conn: &Connection, task: &str) -> Result<Option<TaskDoneSubmission>> {
    let sql = format!("SELECT e.seq,e.data {CURRENT_DONE} AND t.id=?1 ORDER BY e.seq LIMIT 1");
    let row: Option<(i64, String)> = db!(conn
        .query_row(&sql, [task], |row| Ok((row.get(0)?, row.get(1)?)),)
        .optional());
    row.map(|(seq, raw)| {
        #[derive(serde::Deserialize)]
        struct Submission {
            scope: CommandScope,
            request: TaskFactRequest,
        }
        let Submission { scope, request } = decode(&raw)?;
        if scope.task != task || scope.op_id != request.id {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task submission identity is inconsistent",
            ));
        }
        Ok(TaskDoneSubmission {
            seq,
            scope,
            request,
        })
    })
    .transpose()
}

pub(super) fn read_result(conn: &Connection, task: &str) -> Result<Option<TaskResult>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT result FROM tasks WHERE id=?1 AND json_extract(result,'$.scope.rev')=rev
           AND json_extract(result,'$.scope.gen')=gen",
            [task],
            |row| row.get(0),
        )
        .optional());
    raw.as_deref().map(decode).transpose()
}

fn insert_check_run(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject_key: &str,
    command: &ProjectPolicyCheck,
    detector_fingerprint: &str,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,detector_fingerprint)
         SELECT ?1,?2,?3,?4,?5,?6,'project_policy',COALESCE(MAX(attempt_n),0)+1,'queued',?7,?8
         FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='project_policy'",
        params![scope.op_id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key,encode_json(command)?,detector_fingerprint],
    ));
    Ok(())
}

fn read_check_work(conn: &Connection, task: &str) -> Result<Option<TaskCheckWork>> {
    let sql = format!("SELECT t.result {READY_CHECK} AND t.id=?1");
    let raw: Option<String> = db!(conn.query_row(&sql, [task], |row| row.get(0)).optional());
    let Some(raw) = raw else { return Ok(None) };
    let result: TaskResult = decode(&raw)?;
    let (scope, check_run_id) = match &result {
        TaskResult::Change {
            scope,
            check_run_id,
            ..
        }
        | TaskResult::NoChange {
            scope,
            check_run_id,
            ..
        } => (scope, check_run_id),
        TaskResult::Report { .. } => {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "A report has no CheckRun",
            ));
        }
    };
    let run = check_run_id
        .as_ref()
        .map(|id| {
            let row: (String, String, String) = db!(conn.query_row(
                "SELECT subject_key,command,status FROM check_runs
             WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5",
                params![id, scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ));
            if !matches!(row.2.as_str(), "queued" | "running") {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Checking Task has a terminal CheckRun",
                ));
            }
            Ok(TaskCheckRun {
                id: id.clone(),
                subject_key: row.0,
                command: decode(&row.1)?,
                running: row.2 == "running",
            })
        })
        .transpose()?;
    Ok(Some(TaskCheckWork { result, run }))
}

fn check_matches(conn: &Connection, task: &str, run: Option<&TaskCheckRun>) -> Result<bool> {
    let Some(work) = read_check_work(conn, task)? else {
        return Ok(false);
    };
    Ok(match (work.run.as_ref(), run) {
        (None, None) => true,
        (Some(current), Some(run)) => {
            current.id == run.id && current.subject_key == run.subject_key
        }
        _ => false,
    })
}

fn scope_is_current(state: &core::TaskExecutionState, scope: &CommandScope) -> bool {
    state.rev == scope.rev
        && state
            .current_attempt
            .as_ref()
            .is_some_and(|attempt| scope.validate_for(attempt).is_ok())
}

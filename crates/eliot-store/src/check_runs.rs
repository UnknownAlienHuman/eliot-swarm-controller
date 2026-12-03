//! Durable Task check intents and their fenced settlement.

use super::task_attempts::{
    enter_task_analysis_tx, load_task_execution_state_on, persist_task_execution_transition_tx,
    persist_task_result_transition_tx, task_check_continuation_on,
};
use super::tasks::{
    PENDING_TASK_DONE, budget_workflow, record_report_gate_tx, record_task_queue_ticket_tx,
    settle_task_submission_tx, task_result_on, task_summary,
};
use super::*;
use eliot_core::api::{ProjectPolicyCheck, SecretScanKey, TaskKind, TaskResult, TaskStatus};
use eliot_core::{
    AttemptStatus, CommandScope, TaskCheckTransition, TaskExecutionEvent, TaskFactRequest,
    TaskResultTransition, WorkspacePreparationInput, reduce_task_execution,
};

const CURRENT_DONE: &str = "AND t.status='running' AND a.status='running'";

const READY_CHECK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    WHERE t.status='checking' AND a.status IN ('parked','stopped')";

const STALE_CHECK: &str = "
    FROM check_runs r JOIN tasks t ON t.id=r.task_id
    WHERE r.status IN ('queued','running') AND
       (t.rev<>r.rev OR t.gen<>r.gen OR t.current_attempt_id IS NOT r.attempt_id
        OR t.status='cancelled'
        OR (r.check_id='project_policy' AND json_extract(t.result,'$.check_run_id') IS NOT r.id))";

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

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SecretScanOutcome {
    Passed,
    Finding,
    Unavailable,
}

pub enum SecretScanWork {
    Settled(SecretScanOutcome),
    Run(String),
    Interrupted(String),
}

impl Store {
    pub fn task_result_work_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT t.id {PENDING_TASK_DONE} {CURRENT_DONE}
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
            "SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} {CURRENT_DONE} AND t.id=?1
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
                            scope: scope.clone(), base, tree, commit, workflow_rev, check_run_id, secret_scan: None,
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
                    let payload_digest = core::task_revision_digest(artifact.as_bytes());
                    let (workflow_rev, workflow) = budget_workflow(tx)?;
                    let disposition = if !task.review && workflow.gate.accept_review == "owner" {
                        record_report_gate_tx(tx, scope, &payload_digest, workflow_rev)?;
                        TaskResultTransition::ReportOwnerGate
                    } else {
                        TaskResultTransition::Report { review: task.review }
                    };
                    result = Some(TaskResult::Report { scope: scope.clone(), artifact: artifact.clone(), payload_digest });
                    (disposition, "task.result_report", None)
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
            if transition.state.status == TaskStatus::Done {
                events.push(insert_daemon_event(tx, now, "task.done", "task", None, None, json!({
                    "scope":scope,"submission_seq":submission.seq,"kind":"report",
                }))?);
            }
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

    pub fn begin_task_check(
        &mut self,
        task: &str,
        run: &mut TaskCheckRun,
        environment_digest: &str,
        now: i64,
    ) -> Result<Option<bool>> {
        self.ensure_task_control_durable()?;
        let binding = self.task_write(|tx| {
            if !check_matches(tx, task, Some(run))? {
                return Ok(None);
            }
            let frozen = task_result_on(tx, task)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Project check has no frozen result",
                )
            })?;
            let mut subject = match &frozen {
                TaskResult::Change {
                    base,
                    tree,
                    commit,
                    workflow_rev,
                    ..
                } => json!({
                    "base":base,"tree":tree,"commit":commit,"workflow_rev":workflow_rev,
                }),
                TaskResult::NoChange {
                    scope,
                    base_oid,
                    tree,
                    workflow_rev,
                    payload_digest,
                    ..
                } => json!({
                    "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"kind":"no_change",
                    "base":base_oid,"tree":tree,"commit":base_oid,"workflow_rev":workflow_rev,
                    "payload_digest":payload_digest,
                }),
                TaskResult::Report { .. } => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Report has no project check",
                    ));
                }
            };
            subject["command"] = json!(run.command);
            subject["environment_digest"] = json!(environment_digest);
            let key = core::task_revision_digest(encode_json(&subject)?.as_bytes());
            let reused = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM check_runs WHERE check_id='project_policy'
                 AND subject_key=?1 AND status='passed')",
                [&key],
                |row| row.get::<_, bool>(0),
            ));
            let changed = db!(tx.execute(
                "UPDATE check_runs AS run SET status='running',started_at=?3,subject_key=?4,
                      attempt_n=(SELECT COALESCE(MAX(prior.attempt_n),0)+1 FROM check_runs prior
                         WHERE prior.task_id=run.task_id AND prior.rev=run.rev AND prior.gen=run.gen
                           AND prior.subject_key=?4 AND prior.check_id=run.check_id)
                 WHERE id=?1 AND subject_key=?2 AND status='queued'",
                params![run.id, run.subject_key, now, key],
            ));
            Ok((changed == 1).then_some((key, reused)))
        })?;
        Ok(binding.map(|(key, reused)| {
            run.subject_key = key;
            reused
        }))
    }

    pub fn settle_task_check(
        &mut self,
        task: &str,
        run: Option<&TaskCheckRun>,
        outcome: TaskCheckOutcome,
        scan: Option<&SecretScanKey>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            if !check_matches(tx, task, run)? {
                return Ok(Vec::new());
            }
            let result = task_result_on(tx, task)?.ok_or_else(|| {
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
                TaskCheckOutcome::Passed { output_digest } => {
                    if let TaskResult::Change { base, tree, commit, .. } = &result {
                        let scan = scan.filter(|scan| &scan.base == base && &scan.tree == tree && &scan.tip == commit)
                            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task result has no exact secret scan key"))?;
                        if clean_secret_scan_receipt_on(tx, scan)?.is_none() {
                            return Err(Error::new(ErrorCode::SourceIntegrity, "Task result has no clean secret scan receipt"));
                        }
                        db!(tx.execute(
                            "UPDATE tasks SET result=json_set(result,'$.secret_scan',json(?2)) WHERE id=?1",
                            params![task, encode_json(scan)?],
                        ));
                    }
                    (
                        "passed", Some(0), None, None, output_digest,
                        if run.is_some() && !task_summary.review && !force_review { TaskCheckTransition::GreenQueue } else { TaskCheckTransition::GreenReview },
                        "task.checks_green",
                    )
                }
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
            )).map(|findings| task_check_continuation_on(
                tx,
                task,
                format!("result-resume-{}",scope.op_id),
                format!("Swarm's project check failed with exit code {}. Address the findings in this workspace, then submit done again.\n\n{findings}", exit_code.unwrap_or_default()),
            )).transpose()?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ChecksSettled {
                scope: scope.clone(), outcome: disposition, continuation,
            })?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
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

    /// Read a passing receipt for the exact range and scanner inputs.
    pub fn clean_secret_scan_receipt(&self, key: &SecretScanKey) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        clean_secret_scan_receipt_on(&self.connection, key)
    }

    pub fn begin_secret_scan(
        &mut self,
        scope: &CommandScope,
        key: &SecretScanKey,
        id: &str,
        now: i64,
    ) -> Result<Option<SecretScanWork>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scope_is_current(&state, scope) || !scan_scope_is_ready(&state) {
                return Ok(None);
            }
            if clean_secret_scan_receipt_on(tx, key)?.is_some() {
                return Ok(Some(SecretScanWork::Settled(SecretScanOutcome::Passed)));
            }
            let subject_key = secret_scan_subject_key(key)?;
            let previous: Option<(String, String)> = db!(tx.query_row(
                "SELECT id,status FROM check_runs
                 WHERE check_id='secret_scan' AND task_id=?1 AND rev=?2 AND gen=?3 AND attempt_id=?4
                   AND subject_key=?5 AND status IN ('running','failed','error')
                 ORDER BY attempt_n DESC LIMIT 1",
                params![scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key],
                |row| Ok((row.get(0)?,row.get(1)?)),
            ).optional());
            if let Some((id, status)) = previous {
                return Ok(Some(match status.as_str() {
                    "running" => SecretScanWork::Interrupted(id),
                    "failed" => SecretScanWork::Settled(SecretScanOutcome::Finding),
                    _ => SecretScanWork::Settled(SecretScanOutcome::Unavailable),
                }));
            }
            db!(tx.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,started_at)
                 SELECT ?1,?2,?3,?4,?5,?6,'secret_scan',COALESCE(MAX(attempt_n),0)+1,'running',?7,?8
                 FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='secret_scan'",
                params![id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key,encode_json(key)?,now],
            ));
            Ok(Some(SecretScanWork::Run(id.to_owned())))
        })
    }

    pub fn settle_secret_scan(
        &mut self,
        scope: &CommandScope,
        key: &SecretScanKey,
        id: &str,
        outcome: SecretScanOutcome,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scope_is_current(&state, scope) || !scan_scope_is_ready(&state) {
                return Ok(false);
            }
            let (status, exit, reason) = match outcome {
                SecretScanOutcome::Passed => ("passed", Some(0), None),
                SecretScanOutcome::Finding => ("failed", Some(42), Some("secret_found")),
                SecretScanOutcome::Unavailable => {
                    ("error", None, Some("scanner_unavailable_or_unknown"))
                }
            };
            let changed = db!(tx.execute(
                "UPDATE check_runs SET status=?7,exit_code=?8,reason=?9,finished_at=?10
                 WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5
                   AND subject_key=?6 AND check_id='secret_scan' AND status='running'",
                params![
                    id,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id,
                    secret_scan_subject_key(key)?,
                    status,
                    exit,
                    reason,
                    now
                ],
            ));
            Ok(changed == 1)
        })
    }

    pub fn hold_task_secret_scan(
        &mut self,
        scope: &CommandScope,
        outcome: SecretScanOutcome,
        now: i64,
    ) -> Result<Vec<Event>> {
        let (disposition, event_kind) = match outcome {
            SecretScanOutcome::Passed => return Ok(Vec::new()),
            SecretScanOutcome::Finding => {
                (TaskCheckTransition::SecretFound, "task.secret_scan_finding")
            }
            SecretScanOutcome::Unavailable => (
                TaskCheckTransition::SecretScannerUnavailable,
                "task.secret_scan_unavailable",
            ),
        };
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scope_is_current(&state, scope)
                || !scan_scope_is_ready(&state)
                || !matches!(state.status, TaskStatus::Checking | TaskStatus::Held)
            {
                return Ok(Vec::new());
            }
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ChecksSettled {
                    scope: scope.clone(),
                    outcome: disposition,
                    continuation: None,
                },
            )?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
            db!(tx.execute(
                "UPDATE check_runs SET status='superseded',finished_at=?2
                 WHERE id=(SELECT json_extract(result,'$.check_run_id') FROM tasks WHERE id=?1)
                   AND check_id='project_policy' AND status IN ('queued','running')",
                params![scope.task, now],
            ));
            events.push(insert_daemon_event(
                tx,
                now,
                event_kind,
                "task",
                None,
                None,
                json!({"scope":scope}),
            )?);
            Ok(events)
        })
    }
}

fn scan_scope_is_ready(state: &core::TaskExecutionState) -> bool {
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
}

fn secret_scan_subject_key(key: &SecretScanKey) -> Result<String> {
    Ok(core::task_revision_digest(encode_json(key)?.as_bytes()))
}

pub(crate) fn clean_secret_scan_receipt_on(
    conn: &Connection,
    key: &SecretScanKey,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT id FROM check_runs WHERE check_id='secret_scan' AND subject_key=?1
           AND command=?2 AND status='passed' ORDER BY finished_at DESC,id DESC LIMIT 1",
            params![secret_scan_subject_key(key)?, encode_json(key)?],
            |row| row.get(0),
        )
        .optional()))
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
    let sql = format!(
        "SELECT e.seq,e.data {PENDING_TASK_DONE} {CURRENT_DONE} AND t.id=?1 ORDER BY e.seq LIMIT 1"
    );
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

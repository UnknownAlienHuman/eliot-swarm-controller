//! Durable Task check intents and their fenced settlement.

use super::definitions::workflow_at_revision;
use super::task_attempts::{
    TaskIntegrationRework, enter_task_analysis_tx, load_task_execution_state_on,
    persist_task_execution_transition_tx, persist_task_result_transition_tx,
    task_check_continuation_on, task_integration_rework_on,
};
use super::tasks::{
    PENDING_TASK_DONE, TASK_DONE_DISPATCHABLE, TASK_DONE_DUE, record_report_gate_tx,
    record_task_queue_ticket_tx, settle_task_submission_tx, task_summary,
};
use super::*;
use eliot_core::api::{
    CheckEvidence, ProjectPolicyCheck, TaskKind, TaskReportScope, TaskResult, TaskStatus,
    WorkflowDefinition,
};
use eliot_core::{
    AttemptStatus, CommandScope, TaskCheckTransition, TaskExecutionEvent, TaskFactRequest,
    TaskResultTransition, WorkspacePreparationInput, reduce_task_execution,
};
use std::num::NonZeroU32;

pub(super) const MISSING_REPORT_DETAIL: &str = "Swarm found no report content in this submission. Submit the complete report that addresses the Task criteria in task.done text. Include the findings themselves so Swarm can retain them as the report artifact.";

const READY_CHECK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    WHERE t.status='checking' AND a.status IN ('parked','stopped')
      AND json_extract(t.result,'$.scope.rev')=t.rev
      AND json_extract(t.result,'$.scope.gen')=t.gen
      AND json_extract(t.result,'$.scope.attempt_id')=a.attempt_id";

const SUPERSEDED_CHECK_WRITER: &str =
    "FROM check_runs r WHERE r.status='superseded' AND r.job_id IS NOT NULL";

const STALE_CHECK: &str = "
    FROM check_runs r JOIN tasks t ON t.id=r.task_id
    WHERE r.status IN ('queued','running') AND
       (t.rev<>r.rev OR t.gen<>r.gen OR t.status='cancelled' OR
        CASE WHEN r.ci_receipt IS NOT NULL THEN NOT EXISTS (
            SELECT 1 FROM integration_steps s
            WHERE s.id=json_extract(r.ci_receipt,'$.subject.step_id') AND s.task_id=r.task_id
              AND s.kind='push_main' AND s.state='planned')
        ELSE NOT (
            (t.status='checking' AND t.current_attempt_id IS r.attempt_id
             AND r.id IN (SELECT value FROM json_each(t.result,'$.check_run_ids')))
            OR EXISTS (SELECT 1 FROM integration_steps s
                WHERE s.task_id=t.id AND s.rev=r.rev AND s.gen=r.gen
                  AND s.kind='merge_test' AND s.state='sending'
                  AND r.id IN (SELECT value FROM json_each(s.admissions,'$.check_runs')))
        ) END)";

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
        verification_rejection: Option<String>,
    },
    MissingChange(String),
    MissingReport,
    Report,
    Rejected {
        code: ErrorCode,
        detail: String,
    },
}

#[derive(Clone)]
pub struct TaskCheckRun {
    pub id: String,
    pub check_id: String,
    pub subject_key: String,
    pub command: ProjectPolicyCheck,
    pub job: Option<Box<CheckJob>>,
    pub output_limit: u64,
    pub shared_cargo: bool,
    pub evidence: Option<CheckEvidence>,
    last: bool,
}

#[derive(Clone)]
pub struct CheckJob {
    pub id: String,
    pub cargo_target: Option<String>,
    pub process: Option<ProcessIdentity>,
}

pub enum TaskCheckStep {
    Run(TaskCheckRun),
    Empty,
    Rejected(String),
    Missing(String),
}

pub struct TaskCheckWork {
    pub result: TaskResult,
    pub step: TaskCheckStep,
}

#[derive(Clone)]
pub enum TaskCheckOutcome {
    Passed(Option<NonZeroU32>),
    Failed { exit_code: i32, findings: String },
    Rejected(String),
    Error(String),
}

impl Store {
    /// Resolve the same required check set used by Task result admission.
    pub fn required_task_checks_for_workflow(
        &self,
        revision: i64,
    ) -> Result<Vec<(String, ProjectPolicyCheck)>> {
        self.ensure_committed_reads()?;
        required_task_checks(&self.connection, revision)
    }

    pub fn task_result_work_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT t.id {READY_CHECK}
             UNION SELECT t.id {STALE_CHECK}
             UNION SELECT r.task_id {SUPERSEDED_CHECK_WRITER}"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn has_task_result_work(&self, task: &str, now: i64) -> Result<bool> {
        Ok(self.task_result_dispatch(task, now)?.is_some())
    }

    pub fn task_result_dispatch(&self, task: &str, now: i64) -> Result<Option<(String, String)>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT op_id,phase FROM (
               SELECT r.id AS op_id,'stale_check' AS phase,0 AS priority,r.started_at AS sort
                 {STALE_CHECK} AND t.id=?1
               UNION ALL SELECT r.id,'superseded_check_writer',1,r.started_at {SUPERSEDED_CHECK_WRITER} AND r.task_id=?1
               UNION ALL SELECT json_extract(e.data,'$.scope.op_id'),'done_submission:'||e.seq,2,-e.seq
                 {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} AND t.id=?1 AND {TASK_DONE_DUE}<=?2
               UNION ALL SELECT coalesce(c.id,json_extract(t.result,'$.scope.op_id')),coalesce(c.status,'ready_check'),3,ids.key
                 FROM (SELECT t.result {READY_CHECK} AND t.id=?1) t
                 LEFT JOIN json_each(t.result,'$.check_run_ids') ids
                 LEFT JOIN check_runs c ON c.id=ids.value
                 WHERE c.status IS NOT 'passed'
             ) ORDER BY priority,sort,op_id LIMIT 1"
        );
        Ok(db!(self
            .connection
            .query_row(&sql, params![task, now], |row| Ok((
                row.get(0)?,
                row.get(1)?
            )))
            .optional()))
    }

    pub fn superseded_check_writer(&self, task: &str) -> Result<Option<(String, CheckJob)>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT r.id,r.job_id,r.cargo_target,r.process {SUPERSEDED_CHECK_WRITER} AND r.task_id=?1 LIMIT 1"
        );
        let mut stmt = db!(self.connection.prepare_cached(&sql));
        let mut rows = db!(stmt.query([task]));
        db!(rows.next())
            .map(|row| Ok((db!(row.get(0)), check_job(row)?)))
            .transpose()
    }

    pub fn next_task_done_submission(
        &self,
        task: &str,
        now: i64,
    ) -> Result<Option<TaskDoneSubmission>> {
        self.ensure_committed_reads()?;
        read_submission(&self.connection, task, now)
    }

    /// The retained executor checkout. Checks use the base stored in TaskResult.
    pub fn task_result_workspace(&self, scope: &CommandScope) -> Result<WorkspacePreparationInput> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if !scope_is_current(&state, scope) {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task result scope is no longer current",
            ));
        }
        task_scope_workspace_on(&self.connection, scope)
    }

    /// Use the main OID from a rejected merge test when observing a fresh submission.
    pub fn task_submission_workspace(
        &self,
        scope: &CommandScope,
    ) -> Result<(WorkspacePreparationInput, Option<TaskIntegrationRework>)> {
        let mut input = self.task_result_workspace(scope)?;
        let rework = task_integration_rework_on(&self.connection, scope)?;
        if let Some(rework) = &rework {
            input.base_oid.clone_from(&rework.required_base);
        }
        Ok((input, rework))
    }

    pub fn record_task_done_observation(
        &mut self,
        submission: &TaskDoneSubmission,
        observation: TaskDoneObservation,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let scope = &submission.scope;
            let Some(current) = read_submission(tx, &scope.task, now)? else {
                return Ok(Vec::new());
            };
            if current.scope != *scope || current.seq != submission.seq || current.request != submission.request {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let task = task_summary(tx, &scope.task)?;
            let mut result = None;
            let mut rejected = false;
            let mut failure_code = None;
            let (disposition, event_kind, detail) = match observation {
                TaskDoneObservation::Change { base, tree, commit, verification_rejection } if task.kind == TaskKind::Change => {
                    if let Some(rework) = task_integration_rework_on(tx, scope)?
                        && commit == rework.rejected_commit
                    {
                        return Err(Error::new(ErrorCode::SourceIntegrity,
                            "Task result does not match the rejected merge test's continuation"));
                    }
                    let explanation = if submission.request.no_change && verification_rejection.is_none() {
                        if base != commit {
                            return Err(Error::new(ErrorCode::SourceIntegrity, "No-change observation differs from the frozen base"));
                        }
                        Some(submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "No-change submission has no explanation"))?)
                    } else {
                        None
                    };
                    let payload_digest = explanation.map(|text| core::task_revision_digest(text.as_bytes()));
                    let (transition, event_kind) = if explanation.is_some() {
                        (TaskResultTransition::NoChange, "task.result_no_change")
                    } else {
                        (TaskResultTransition::Change, "task.result_change")
                    };
                    let workflow_rev = db!(tx.query_row(
                        "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
                        [&scope.task], |row| row.get::<_, i64>(0),
                    ));
                    let (check_run_ids, detail) = if let Some(finding) = verification_rejection {
                        rejected = true;
                        (None, Some(finding))
                    } else {
                        match initial_checks(tx, &scope.task, workflow_rev, task.review && explanation.is_none(), None) {
                            Ok(checks) => {
                                let mut ids = Vec::with_capacity(checks.len());
                                for (check_id, command) in checks {
                                    ids.push(insert_check_run(tx, scope, &commit, &check_id, &command)?);
                                }
                                (Some(ids), None)
                            }
                            Err(error) if matches!(error.code, ErrorCode::Unsupported | ErrorCode::SourceIntegrity) => {
                                (None, Some(*error.message))
                            }
                            Err(error) => return Err(error),
                        }
                    };
                    result = Some(if let Some((explanation, payload_digest)) = explanation.zip(payload_digest) {
                        TaskResult::NoChange {
                            scope: scope.clone(), base_oid: base, tree, explanation: explanation.clone(),
                            payload_digest, workflow_rev, check_run_ids,
                        }
                    } else {
                        TaskResult::Change {
                            scope: scope.clone(), base, tree, commit, workflow_rev,
                            check_run_ids, check_run_id: None,
                        }
                    });
                    (transition, event_kind, detail)
                }
                TaskDoneObservation::MissingChange(detail) if task.kind == TaskKind::Change => {
                    // A legacy submission or a checkout moved after admission.
                    // Consume only this submission. The executor keeps its turn.
                    settle_task_submission_tx(tx, scope, submission.seq, None)?;
                    let events = vec![insert_task_event(tx, now, "task.result_rejected", &scope.task,
                        json!({"scope":scope,"submission_seq":submission.seq,"detail":detail,
                            "code":ErrorCode::Invalid.as_str()}))?];
                    super::task_attempts::request_input_tx(tx,&scope.attempt_id,&detail)?;
                    return Ok(events);
                }
                TaskDoneObservation::MissingReport if task.kind == TaskKind::Report => {
                    let repeated = repeated_result_issue(tx, scope, "task.false_done", MISSING_REPORT_DETAIL)?;
                    (TaskResultTransition::MissingReport { repeated }, "task.false_done", Some(MISSING_REPORT_DETAIL.to_owned()))
                }
                TaskDoneObservation::Report if task.kind == TaskKind::Report => {
                    let artifact = submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task report has no stored artifact"))?;
                    let payload_digest = core::task_revision_digest(artifact.as_bytes());
                    let disposition = if task.review {
                        TaskResultTransition::Report
                    } else {
                        record_report_gate_tx(tx, scope, &payload_digest)?;
                        TaskResultTransition::ReportOwnerGate
                    };
                    result = Some(TaskResult::Report { scope: TaskReportScope::Attempt(scope.clone()), artifact: artifact.clone(), payload_digest });
                    (disposition, "task.result_report", None)
                }
                TaskDoneObservation::Rejected { code, detail } => {
                    failure_code = Some(code);
                    (TaskResultTransition::Rejected, "task.result_rejected", Some(detail))
                }
                _ => return Err(Error::new(ErrorCode::SourceIntegrity, "Observed Task result does not match its kind")),
            };
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ResultSubmitted {
                scope: scope.clone(),
                result: disposition,
                park_op_id: format!("result-park-{}", scope.op_id),
            })?;
            settle_task_submission_tx(tx, scope, submission.seq, result.as_ref())?;
            let mut data = json!({
                "scope":scope,"submission_seq":submission.seq,"detail":detail,"verification_rejected":rejected,
            });
            if let Some(code) = failure_code {
                data["code"] = json!(code.as_str());
            }
            let event = insert_task_event(tx, now, event_kind, &scope.task, data)?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, now)?;
            if transition.state.held_reason.as_deref() == Some("analysis") {
                events.extend(enter_task_analysis_tx(tx, scope, &event, now)?);
            }
            events.push(event);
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
            self.task_write(|tx| supersede_stale_task_checks_tx(tx, task, now))?;
        }
        Ok(())
    }

    pub fn task_check_work(&self, task: &str) -> Result<Option<TaskCheckWork>> {
        self.ensure_committed_reads()?;
        read_check_work(&self.connection, task)
    }

    pub fn begin_task_check(
        &mut self,
        run: &TaskCheckRun,
        job: &CheckJob,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| begin_frozen_check_tx(tx, run, job, now))
    }

    pub fn task_check_is_current(&self, run: &TaskCheckRun) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(db!(self.connection.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM check_runs r JOIN tasks t ON r.task_id=t.id
             WHERE r.id=?1 AND r.status='running' AND NOT EXISTS(SELECT 1 {STALE_CHECK} AND r.id=?1)
             AND (t.status='checking' OR (t.status='integrating' AND t.pending_edit_id IS NULL
               AND NOT EXISTS(SELECT 1 FROM json_each(t.pending)
                  WHERE CASE WHEN type='object' THEN json_extract(value,'$.kind') ELSE value END
                    IN ('cancel','owner_stop')))))"
            ),
            [&run.id],
            |row| row.get(0),
        )))
    }

    #[cfg(target_os = "linux")]
    pub fn record_check_process(
        &mut self,
        run: &TaskCheckRun,
        process: &ProcessIdentity,
    ) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute("UPDATE check_runs SET process=?2 WHERE id=?1 AND status IN ('running','superseded')",
                params![run.id,encode_json(process)?]));
            Ok(())
        })
    }

    pub fn cargo_check_target_has_writer(&self, cache_key: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM check_runs WHERE cargo_target=?1 AND status IN ('running','superseded'))",
            [cache_key], |row| row.get(0),
        )))
    }

    pub fn interrupt_task_check(&mut self, id: &str, now: i64) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE check_runs SET job_id=NULL,cargo_target=NULL,process=NULL,
                   status=CASE WHEN status='running' THEN 'queued' ELSE status END
                 WHERE id=?1 AND status IN ('running','superseded')",
                [id],
            ));
            sync_check_stall_wait_tx(tx, id, None, now)
        })
    }

    pub fn record_task_check_stall(&mut self, id: &str, message: String, now: i64) -> Result<()> {
        let wait = core::api::OwnerWait {
            reason: core::limits::NATIVE_PROGRESS_STALLED_REASON.to_owned(),
            next_step: message,
            next_at_ms: None,
            owner_action: None,
        };
        self.task_write(|tx| sync_check_stall_wait_tx(tx, id, Some(&wait), now))
    }

    pub fn settle_task_check(
        &mut self,
        task: &str,
        completed: Option<(&TaskCheckRun, TaskCheckOutcome)>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(work) = read_check_work(tx, task)? else {
                return Ok(Vec::new());
            };
            let (scope, check_run_ids, force_review) = match &work.result {
                TaskResult::Change { scope, check_run_ids, .. } => (scope, check_run_ids, false),
                TaskResult::NoChange { scope, check_run_ids, .. } => (scope, check_run_ids, true),
                TaskResult::Report { .. } => return Err(Error::new(ErrorCode::SourceIntegrity, "A report has no CheckRun")),
            };
            let (run, outcome) = match (work.step, completed) {
                (TaskCheckStep::Run(current), Some((run, outcome))) if current.id==run.id && current.subject_key==run.subject_key => {
                    if current.job.is_none() { return Ok(Vec::new()); }
                    (Some(current), outcome)
                }
                (TaskCheckStep::Empty, None) => (None, TaskCheckOutcome::Passed(None)),
                (TaskCheckStep::Rejected(detail), None) => (None, TaskCheckOutcome::Rejected(detail)),
                (TaskCheckStep::Missing(reason), None) => (None, TaskCheckOutcome::Error(reason)),
                _ => return Ok(Vec::new()),
            };
            let state = load_task_execution_state_on(tx, task)?;
            let task_summary = task_summary(tx, task)?;
            let (mut disposition,event_kind) = match &outcome {
                TaskCheckOutcome::Passed(_) => (
                    if run.is_some() && !task_summary.review && !force_review { TaskCheckTransition::GreenQueue } else { TaskCheckTransition::GreenReview },
                    "task.checks_green",
                ),
                TaskCheckOutcome::Failed { .. } | TaskCheckOutcome::Rejected(_) => (TaskCheckTransition::Red,"task.checks_red"),
                TaskCheckOutcome::Error(_) => (TaskCheckTransition::Error,"task.check_infra"),
            };
            let (status,exit_code,findings,reason) = outcome.fields();
            if let Some(run) = &run {
                outcome.save(tx,run,now)?;
                if disposition == TaskCheckTransition::Error {
                    super::task_attempts::retain_infra_failure_tx(
                        tx, task, scope.rev, super::tasks::InfraRetryKind::Checking, now,
                    )?;
                }
                if status == "passed" && !run.last {
                    return Ok(Vec::new());
                }
            }
            if disposition == TaskCheckTransition::GreenReview
                && let TaskResult::Change { workflow_rev, .. } = &work.result
                && super::tasks::recheck_review_on(tx, scope, *workflow_rev)?.is_some()
            {
                disposition = TaskCheckTransition::GreenQueue;
            }
            if status != "passed" && let Some(ids) = check_run_ids {
                supersede_integration_checks_tx(tx,ids,now)?;
            }
            let prior_check = match (&run,findings) {
                (Some(run), Some(_)) => prior_matching_check_failure_on(tx,&run.id)?,
                _ => None,
            };
            let repeated = match (&run, findings) {
                (None, Some(detail)) => repeated_result_issue(tx, scope, event_kind, detail)?,
                _ => prior_check.is_some(),
            };
            if repeated {
                disposition = TaskCheckTransition::RepeatedRed;
            }
            let continuation = findings.filter(|_| !repeated && state.current_attempt.as_ref().is_some_and(
                |attempt| attempt.status == AttemptStatus::Parked
            )).map(|findings| task_check_continuation_on(
                tx,
                task,
                format!("result-resume-{}",scope.op_id),
                super::task_attempts::rework_instructions_on(tx, scope)?.unwrap_or_else(||
                    format!("Swarm could not accept the Task result. Address the findings in this workspace, then submit done again.\n\n{findings}")),
            )).transpose()?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ChecksSettled {
                scope: scope.clone(), outcome: disposition, continuation,
            })?;
            let mut data = json!({
                "scope":scope,"check_run_id":run.as_ref().map(|run| &run.id),"check_run_ids":check_run_ids,
                "exit_code":exit_code,"reason":reason,"detail":findings,
            });
            if let Some(prior) = prior_check {
                data["prior_check_run_id"] = json!(prior);
            }
            if disposition != TaskCheckTransition::Error
                && super::tasks::task_infra_retry_on(tx, task)?.is_some_and(|r| r.kind == super::tasks::InfraRetryKind::Checking)
            {
                super::tasks::write_task_infra_retry_tx(tx, task, None)?;
            }
            let event = insert_task_event(tx, now, event_kind, &scope.task, data)?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
            if transition.state.status == TaskStatus::Queued {
                record_task_queue_ticket_tx(tx, task, event.seq)?;
            }
            if transition.state.held_reason.as_deref() == Some("analysis") {
                events.extend(enter_task_analysis_tx(tx, scope, &event, now)?);
            }
            events.push(event);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }
}

fn sync_check_stall_wait_tx(
    tx: &Transaction<'_>,
    id: &str,
    wait: Option<&core::api::OwnerWait>,
    now: i64,
) -> Result<()> {
    super::coordination::sync_owner_wait_tx(tx, &format!("task-check-stall:{id}"), wait, now)
}

pub(super) fn supersede_stale_task_checks_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    let sql = format!(
        "UPDATE check_runs SET status='superseded',finished_at=?2
         WHERE id IN (SELECT r.id {STALE_CHECK} AND t.id=?1)"
    );
    db!(tx.execute(&sql, params![task, now]));
    Ok(())
}

fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task result evidence is invalid",
        )
    })
}

pub(crate) fn task_scope_workspace_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<WorkspacePreparationInput> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT workspace_json FROM task_custody_with_workspace
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    let stored: super::task_attempts::TaskWorkspaceReadback = decode(
        &raw.ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task Workspace is unavailable"))?,
    )?;
    let mut preparation = stored.preparation;
    if let Some(base) = super::task_attempts::accepted_base_on(conn, scope)? {
        preparation.base_oid = base;
    } else if let Some(handoff) = stored.handoff {
        preparation.base_oid = handoff.comparison_base;
    }
    if let Some(rework) = task_integration_rework_on(conn, scope)? {
        if core::workspace_path_key(&preparation.repo_common_dir)
            != core::workspace_path_key(&rework.common_dir)
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Task Workspace is outside the rejected merge test repository",
            ));
        }
        if preparation.base_oid == rework.rejected_commit {
            preparation.base_oid = rework.original_base;
        }
    }
    Ok(preparation)
}

fn read_submission(conn: &Connection, task: &str, now: i64) -> Result<Option<TaskDoneSubmission>> {
    let sql = format!(
        "SELECT e.seq,e.data {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} AND t.id=?1 AND {TASK_DONE_DUE}<=?2 ORDER BY e.seq DESC LIMIT 1"
    );
    let row: Option<(i64, String)> = db!(conn
        .query_row(&sql, params![task, now], |row| Ok((
            row.get(0)?,
            row.get(1)?
        )),)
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

fn required_task_checks(conn: &Connection, rev: i64) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    let workflow = workflow_at_revision(conn, rev)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!("Accepted workflow revision {rev} is missing. Restore it or submit the Task with an available revision."),
        )
    })?;
    workflow.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!("Accepted workflow revision {rev} is invalid."),
        )
    })?;
    workflow.checks.into_iter().map(|(id, check)| {
        let argv = core::split_windows_command_line(&check.run);
        // Stage 3 runs direct argv. Shell constructs could turn an incomplete
        // invocation into a successful exit without executing the whole check.
        if !matches!(check.gate.as_str(), "merge" | "accept_review")
            || check.exclusive.as_deref().is_some_and(|resource| resource != "cargo")
            || check.run.contains(['\'', '&', '|', '<', '>', ';', '$', '`', '%', '\r', '\n', '\0'])
            || check.run.contains(r#"\""#)
            || !check.run.matches('"').count().is_multiple_of(2)
            || argv.first().is_none_or(|program| program.trim().is_empty())
        {
            return Err(Error::new(ErrorCode::Unsupported, format!(
                "Required check {id} in workflow revision {rev} needs a supported verification gate, a direct command, and a supported exclusive resource if one is specified."
            )));
        }
        Ok((id, ProjectPolicyCheck {
            argv,
            at_turn_end: None,
        }))
    }).collect()
}

pub(super) fn required_result_checks(
    conn: &Connection,
    task: &str,
    workflow_rev: i64,
) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    // The caller supplies the result's frozen workflow, including on rebuild.
    let current = required_task_checks(conn, workflow_rev)?;
    // A session launch has no Goal command to pin; it uses the workflow above.
    let intake_check: Option<(i64, Option<String>)> = conn
        .query_row(
            "SELECT t.creation_workflow_rev,json_extract(p.definition,'$.checks[0]')
         FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=1
         WHERE t.id=?1 AND (
             EXISTS (SELECT 1 FROM assignment_admissions source WHERE source.task_id=t.id)
             OR EXISTS (SELECT 1 FROM task_admissions source
                 WHERE source.id=t.id AND source.method IN (?2,?3)
                   AND json_extract(source.receipt,'$.binding.resume_from') IS NULL)
         )",
            params![
                task,
                super::tasks::LAUNCH_TASK_CREATE_METHOD,
                super::tasks::BOUND_LAUNCH_TASK_CREATE_METHOD,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some((original_revision, check)) = intake_check {
        let required = required_task_checks(conn, original_revision)?;
        if !required.iter().any(|entry| {
            check.as_ref() == Some(&entry.0)
                && current
                    .iter()
                    .any(|(id, command)| id == &entry.0 && command.argv == entry.1.argv)
        }) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Restore the original required Goal check command before accepting this Task result.",
            ));
        }
    }
    Ok(current)
}

// Only reviewed changes have a later mandatory integration check. No-change
// and unreviewed submissions still need their full original evidence.
pub(super) fn initial_checks(
    conn: &Connection,
    task: &str,
    revision: i64,
    reviewed_change: bool,
    frozen: Option<&[String]>,
) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    let mut checks = required_result_checks(conn, task, revision)?;
    // Retain the full set for pre-upgrade submissions and completed rebases.
    if reviewed_change && frozen.is_none_or(|ids| ids.len() != checks.len()) {
        let workflow = workflow_at_revision(conn, revision)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing frozen workflow"))?;
        checks.retain(|(name, _)| workflow.checks[name].gate == "accept_review");
    }
    Ok(checks)
}

pub(crate) fn publication_check_receipts_on(
    conn: &Connection,
    scope: &CommandScope,
    workflow_rev: i64,
    commit: &str,
    ids: &[String],
) -> Result<Vec<(String, String)>> {
    check_receipts_on(
        conn,
        scope,
        commit,
        ids,
        required_result_checks(conn, &scope.task, workflow_rev)?,
    )
}

pub(super) fn check_receipts_on(
    conn: &Connection,
    scope: &CommandScope,
    commit: &str,
    ids: &[String],
    required: Vec<(String, ProjectPolicyCheck)>,
) -> Result<Vec<(String, String)>> {
    let refuse = || {
        Error::new(
            ErrorCode::StaleSubject,
            "Publication requires every exact frozen CheckRun to pass",
        )
        .with_where("publication.admission.checks")
    };
    if required.len() != ids.len() {
        return Err(refuse());
    }
    let mut receipts = Vec::with_capacity(required.len());
    for (check, command) in required {
        receipts.push((
            passed_result_check_on(conn, scope, commit, ids, &check, &command)?
                .ok_or_else(refuse)?,
            commit.to_owned(),
        ));
    }
    Ok(receipts)
}

pub(super) fn stale_frozen_check_on(
    conn: &Connection,
    scope: &CommandScope,
    commit: &str,
    ids: &[String],
    required: Vec<(String, ProjectPolicyCheck)>,
) -> Result<Option<(String, ProjectPolicyCheck)>> {
    for (check, command) in required {
        if passed_result_check_on(conn, scope, commit, ids, &check, &command)?.is_none() {
            // Only the original run gets an automatic publication retry.
            let original = format!("{}-{check}", scope.op_id);
            if ids.contains(&original) && db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM check_runs WHERE id=?1 AND status IN ('passed','error'))",
                [original], |row| row.get::<_,bool>(0)
            )) {
                return Ok(Some((check,command)));
            }
        }
    }
    Ok(None)
}

fn passed_result_check_on(
    conn: &Connection,
    scope: &CommandScope,
    commit: &str,
    ids: &[String],
    check: &str,
    command: &ProjectPolicyCheck,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT id FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 AND attempt_id=?4
          AND subject_key=?5 AND check_id=?6 AND json_extract(command,'$.argv')=json(?7)
          AND status='passed' AND exit_code=0 AND id IN (SELECT value FROM json_each(?8))",
            params![
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                commit,
                check,
                encode_json(&command.argv)?,
                encode_json(&ids)?
            ],
            |row| row.get(0),
        )
        .optional()))
}

// No CheckRun exists for a rejected result. Compare the last settled
// submission, not the number of callbacks or attempts at observing it.
fn repeated_result_issue(
    conn: &Connection,
    scope: &CommandScope,
    kind: &str,
    detail: &str,
) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE((SELECT kind=?3 AND json_extract(data,'$.detail')=?4
              AND json_extract(data,'$.scope.op_id')<>?5 AND json_extract(data,'$.check_run_id') IS NULL
           FROM events WHERE source='daemon' AND kind IN ('task.false_done','task.result_report',
              'task.checks_red','task.checks_green','task.remote_result_rejected','task.analysis_requested')
             AND json_extract(data,'$.scope.task')=?1 AND json_extract(data,'$.scope.rev')=?2
           ORDER BY seq DESC LIMIT 1),0)",
        params![scope.task, scope.rev, kind, detail, scope.op_id],
        |row| row.get(0),
    )))
}

pub(super) fn recheck_change_tx(
    tx: &Transaction<'_>,
    task: &str,
    revision: i64,
    previous: Option<&WorkflowDefinition>,
    workflow: &WorkflowDefinition,
) -> Result<(TaskResult, bool)> {
    let mut result = super::tasks::task_result_on(tx, task)?
        .ok_or_else(|| Error::new(ErrorCode::StaleSubject, "Missing queued result"))?;
    let TaskResult::Change {
        scope,
        workflow_rev,
        check_run_ids,
        check_run_id,
        commit,
        ..
    } = &mut result
    else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Expected a queued change",
        ));
    };
    let required = initial_checks(tx, task, revision, task_summary(tx, task)?.review, None)?;
    *workflow_rev = revision;
    let retry = CommandScope {
        op_id: format!("{}-restart-{}", scope.op_id, ulid::Ulid::generate()),
        ..scope.clone()
    };
    let previous = previous
        .filter(|old| old.limits.check_output_max_mib == workflow.limits.check_output_max_mib);
    let mut ids = Vec::with_capacity(required.len());
    let mut complete = true;
    for (check, command) in required {
        if let Some(before) = previous.and_then(|old| old.checks.get(&check))
            && let Some(after) = workflow.checks.get(&check)
            && before.exclusive == after.exclusive
            && before.evidence == after.evidence
            && before.gate == after.gate
            && let Some(id) = passed_result_check_on(
                tx,
                scope,
                commit,
                check_run_ids.as_deref().unwrap_or_default(),
                &check,
                &command,
            )?
        {
            ids.push(id);
        } else {
            ids.push(insert_check_run(tx, &retry, commit, &check, &command)?);
            complete = false;
        }
    }
    *check_run_ids = Some(ids);
    *check_run_id = None;
    Ok((result, complete))
}

pub(super) fn retry_task_checks_tx(
    tx: &Transaction<'_>,
    task: &str,
    operation: &str,
    now: i64,
) -> Result<()> {
    let mut result = super::tasks::task_result_on(tx, task)?
        .ok_or_else(|| Error::new(ErrorCode::StaleSubject, "Missing check result"))?;
    let ids = match &mut result {
        TaskResult::Change {
            check_run_ids: Some(ids),
            ..
        }
        | TaskResult::NoChange {
            check_run_ids: Some(ids),
            ..
        } => ids,
        _ => {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Missing required checks",
            ));
        }
    };
    supersede_integration_checks_tx(tx, ids, now)?;
    for id in ids {
        let replacement=db!(tx.query_row(
            "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,status,command)
             SELECT ?1||'-'||check_id,task_id,rev,gen,attempt_id,subject_key,check_id,'queued',command
             FROM check_runs WHERE id=?2 AND task_id=?3 AND status IN ('superseded','error')
             RETURNING id",
            params![operation,*id,task],|row|row.get(0)
        ).optional());
        if let Some(new) = replacement {
            *id = new;
        }
    }
    super::tasks::replace_task_check_result_tx(tx, task, &result)
}

pub(super) fn enqueue_integration_checks(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    commit: &str,
    workflow_rev: i64,
) -> Result<Vec<String>> {
    required_result_checks(tx, &scope.task, workflow_rev)?
        .into_iter()
        .map(|(id, command)| insert_check_run(tx, scope, commit, &id, &command))
        .collect()
}

pub(super) fn retry_frozen_check_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    commit: &str,
    ids: &[String],
    revision: i64,
) -> Result<Option<(usize, String)>> {
    let required = required_result_checks(tx, &scope.task, revision)?;
    let Some((check, command)) = stale_frozen_check_on(tx, scope, commit, ids, required)? else {
        return Ok(None);
    };
    let Some(index) = ids
        .iter()
        .position(|id| *id == format!("{}-{check}", scope.op_id))
    else {
        return Ok(None);
    };
    let retry = CommandScope {
        op_id: format!("{}-restart-{}", scope.op_id, Ulid::generate()),
        ..scope.clone()
    };
    Ok(Some((
        index,
        insert_check_run(tx, &retry, commit, &check, &command)?,
    )))
}

pub(super) fn prior_matching_check_failure_on(
    conn: &Connection,
    id: &str,
) -> Result<Option<String>> {
    // A split belongs to the whole train. Its head has not been sent back for rework.
    Ok(db!(conn.query_row(
        "SELECT CASE WHEN p.status='failed' AND p.exit_code IS c.exit_code AND p.findings=c.findings
                         AND p.subject_key<>c.subject_key THEN p.id END
         FROM check_runs c JOIN check_runs p ON p.task_id=c.task_id AND p.rev=c.rev
           AND p.check_id=c.check_id AND p.command=c.command AND p.id<>c.id
         WHERE c.id=?1 AND c.status='failed' AND p.finished_at<=c.started_at AND p.status IN ('passed','failed','error')
           AND NOT EXISTS (SELECT 1 FROM integration_steps s
             WHERE s.task_id=p.task_id AND s.rev=p.rev AND s.gen=p.gen AND s.outcome='train_split'
               AND p.id IN (SELECT value FROM json_each(s.admissions,'$.check_runs')))
         ORDER BY p.finished_at DESC,p.rowid DESC LIMIT 1",
        [id], |row| row.get::<_,Option<String>>(0),
    ).optional())
    .flatten())
}

pub(super) fn begin_frozen_check_tx(
    tx: &Transaction<'_>,
    run: &TaskCheckRun,
    job: &CheckJob,
    now: i64,
) -> Result<bool> {
    Ok(db!(tx.execute(
        &format!("UPDATE check_runs SET status='running',started_at=?3,job_id=?4,cargo_target=?5
            WHERE id=?1 AND subject_key=?2 AND status='queued' AND NOT EXISTS(SELECT 1 {STALE_CHECK} AND r.id=?1)"),
        params![run.id,run.subject_key,now,job.id,job.cargo_target],
    ))==1)
}

impl TaskCheckOutcome {
    fn fields(&self) -> (&'static str, Option<i32>, Option<&str>, Option<&str>) {
        match self {
            Self::Passed(_) => ("passed", Some(0), None, None),
            Self::Failed {
                exit_code,
                findings,
            } => ("failed", Some(*exit_code), Some(findings), None),
            Self::Rejected(detail) => ("failed", None, Some(detail), None),
            Self::Error(reason) => ("error", None, None, Some(reason)),
        }
    }

    pub(super) fn save(&self, tx: &Transaction<'_>, run: &TaskCheckRun, now: i64) -> Result<()> {
        let (status, exit, findings, reason) = self.fields();
        let tests = match self {
            Self::Passed(Some(n)) => Some(i64::from(n.get())),
            _ => None,
        };
        db!(tx.execute(
            "UPDATE check_runs SET status=?2,exit_code=?3,findings=?4,reason=?5,finished_at=?6,
                tests_passed=?7,process=NULL,cargo_target=NULL,
                job_id=CASE WHEN ?3 IS NOT NULL THEN job_id END WHERE id=?1",
            params![run.id, status, exit, findings, reason, now, tests],
        ));
        sync_check_stall_wait_tx(tx, &run.id, None, now)
    }
}

pub(super) fn supersede_integration_checks_tx(
    tx: &Transaction<'_>,
    ids: &[String],
    now: i64,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    db!(tx.execute(
        "UPDATE check_runs SET status='superseded',finished_at=?1
         WHERE status IN ('queued','running')
           AND id IN (SELECT value FROM json_each(?2))",
        params![now, encode_json(&ids)?],
    ));
    Ok(())
}

fn insert_check_run(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    commit: &str,
    check_id: &str,
    command: &ProjectPolicyCheck,
) -> Result<String> {
    let id = format!("{}-{check_id}", scope.op_id);
    db!(tx.execute(
        "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,status,command)
         VALUES(?1,?2,?3,?4,?5,?6,?7,'queued',?8)",
        params![
            id,
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            commit,
            check_id,
            encode_json(command)?
        ],
    ));
    Ok(id)
}

fn read_check_work(conn: &Connection, task: &str) -> Result<Option<TaskCheckWork>> {
    let sql = format!("SELECT t.result {READY_CHECK} AND t.id=?1");
    let raw: Option<String> = db!(conn.query_row(&sql, [task], |row| row.get(0)).optional());
    let Some(raw) = raw else { return Ok(None) };
    let result: TaskResult = decode(&raw)?;
    let (scope, check_run_ids, workflow_rev, commit) = match &result {
        TaskResult::Change {
            scope,
            check_run_ids,
            workflow_rev,
            commit,
            ..
        }
        | TaskResult::NoChange {
            scope,
            check_run_ids,
            workflow_rev,
            base_oid: commit,
            ..
        } => (scope, check_run_ids, *workflow_rev, commit),
        TaskResult::Report { .. } => {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "A report has no CheckRun",
            ));
        }
    };
    let step = match check_run_ids {
        None => match captured_result_issue(conn, scope)? {
            Some((true, detail)) => TaskCheckStep::Rejected(detail),
            Some((false, detail)) => TaskCheckStep::Missing(detail),
            None => TaskCheckStep::Missing(
                "The frozen Task result has no required check set.".to_owned(),
            ),
        },
        Some(ids) if ids.is_empty() => TaskCheckStep::Empty,
        Some(ids) => read_required_run(conn, scope, commit, ids, workflow_rev)?,
    };
    Ok(Some(TaskCheckWork { result, step }))
}

pub(super) fn captured_result_issue(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<(bool, String)>> {
    Ok(db!(conn
        .query_row(
            "SELECT COALESCE(json_extract(e.data,'$.verification_rejected'),0),json_extract(e.data,'$.detail')
         FROM tasks t JOIN events e ON e.seq>t.done_seq
         WHERE t.id=?1 AND e.source='daemon' AND e.kind IN ('task.result_change','task.result_no_change')
           AND json_extract(e.data,'$.submission_seq')=t.done_seq
           AND json_extract(e.data,'$.scope.op_id')=?2
           AND json_extract(e.data,'$.scope.attempt_id')=?3
           AND json_extract(e.data,'$.scope.rev')=?4 AND json_extract(e.data,'$.scope.gen')=?5
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.detail') IS NOT NULL",
            params![
                scope.task,
                scope.op_id,
                scope.attempt_id,
                scope.rev,
                scope.r#gen
            ],
            |row| Ok((row.get(0)?,row.get(1)?)),
        )
        .optional()))
}

fn check_job(row: &rusqlite::Row<'_>) -> Result<CheckJob> {
    let process: Option<String> = db!(row.get("process"));
    Ok(CheckJob {
        id: db!(row.get("job_id")),
        cargo_target: db!(row.get("cargo_target")),
        process: process.as_deref().map(decode).transpose()?,
    })
}

pub(super) fn read_required_run(
    conn: &Connection,
    scope: &CommandScope,
    commit: &str,
    ids: &[String],
    workflow_rev: i64,
) -> Result<TaskCheckStep> {
    let mut stmt=db!(conn.prepare_cached(
        "SELECT ids.value,c.check_id,c.command,c.status,c.job_id,c.cargo_target,c.process,c.reason,COUNT(*) OVER()
         FROM json_each(?1) ids LEFT JOIN check_runs c ON c.id=ids.value AND c.task_id=?2 AND c.rev=?3
            AND c.gen=?4 AND c.attempt_id=?5 AND c.subject_key=?6
         WHERE c.status IS NOT 'passed' OR c.exit_code IS NOT 0 ORDER BY ids.key LIMIT 1"
    ));
    let mut rows = db!(stmt.query(params![
        encode_json(&ids)?,
        scope.task,
        scope.rev,
        scope.r#gen,
        scope.attempt_id,
        commit
    ]));
    let Some(row) = db!(rows.next()) else {
        return Ok(TaskCheckStep::Empty);
    };
    let id: String = db!(row.get(0));
    match db!(row.get::<_, Option<String>>(3)).as_deref() {
        Some(status @ ("queued" | "running")) => {
            let workflow = workflow_at_revision(conn, workflow_rev)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "Missing CheckRun workflow")
            })?;
            let check_id: String = db!(row.get(1));
            let Some(check) = workflow.checks.get(&check_id) else {
                return Ok(TaskCheckStep::Missing(format!(
                    "Required check {check_id} is missing."
                )));
            };
            let job = if status == "running" {
                Some(Box::new(check_job(row)?))
            } else {
                None
            };
            Ok(TaskCheckStep::Run(TaskCheckRun {
                id,
                check_id,
                subject_key: commit.to_owned(),
                job,
                command: decode(&db!(row.get::<_, String>(2)))?,
                shared_cargo: check.exclusive.as_deref() == Some("cargo"),
                evidence: check.evidence,
                output_limit: workflow.limits.check_output_max_mib * 1024 * 1024,
                last: db!(row.get::<_, i64>(8)) == 1,
            }))
        }
        Some("failed") => Ok(TaskCheckStep::Rejected(format!(
            "Required CheckRun {id} failed."
        ))),
        _ => Ok(TaskCheckStep::Missing(format!(
            "Required CheckRun {id}: {}",
            db!(row.get::<_, Option<String>>(7))
                .as_deref()
                .unwrap_or("no passing result on this commit")
        ))),
    }
}

fn scope_is_current(state: &core::TaskExecutionState, scope: &CommandScope) -> bool {
    state.rev == scope.rev
        && state
            .current_attempt
            .as_ref()
            .is_some_and(|attempt| scope.validate_for(attempt).is_ok())
}
/// Normalized evidence returned by the read-only forge adapter. Raw forge
/// output and credential-bearing URLs are outside this receipt.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCiState {
    // The worst observation determines the next action for the whole set.
    Passed,
    Pending,
    Missing,
    Unreadable,
    WrongProducer,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExternalCiObservation {
    pub state: ExternalCiState,
    pub native_id: Option<u64>,
    pub producer_id: Option<u64>,
    pub result: Option<String>,
    pub link: Option<String>,
}

impl ExternalCiObservation {
    pub fn unreadable() -> Self {
        Self {
            state: ExternalCiState::Unreadable,
            native_id: None,
            producer_id: None,
            result: None,
            link: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct ExternalCiScope {
    pub step_id: String,
    pub workflow_rev: i64,
    pub transport_digest: String,
    pub github_repository: String,
    pub expected_repository_id: Option<u64>,
    pub base: String,
    pub tree: String,
    pub outgoing_oid: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ExternalCiReceipt {
    subject: ExternalCiScope,
    check: eliot_core::api::ExternalCiCheck,
    next_probe_at: i64,
    observed_at: Option<i64>,
    repository_id: Option<u64>,
    observation: Option<ExternalCiObservation>,
}

pub(super) struct ExternalCiProgress {
    pub next_probe_at: i64,
    pub state: ExternalCiState,
    pub finding: Option<String>,
}

type ExternalCiRequirements = std::collections::BTreeMap<String, eliot_core::api::ExternalCiCheck>;
type ExternalCiObservations = std::collections::BTreeMap<String, ExternalCiObservation>;

pub(super) fn close_external_ci_tx(
    tx: &Transaction<'_>,
    task: &str,
    step: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE check_runs SET status=CASE
            WHEN json_extract(ci_receipt,'$.observation.state') IN ('missing','wrong_producer') THEN 'failed'
            ELSE 'superseded' END,
         reason=NULL, finished_at=?3
         WHERE task_id=?1 AND status='queued' AND json_extract(ci_receipt,'$.subject.step_id')=?2",
        params![task, step, now],
    ));
    Ok(())
}

pub(super) fn prepare_external_ci_tx(
    tx: &Transaction<'_>,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    now: i64,
) -> Result<ExternalCiProgress> {
    db!(tx.execute(
        "UPDATE check_runs SET status='superseded',finished_at=?4
         WHERE task_id=?1 AND status='queued' AND json_extract(ci_receipt,'$.subject.step_id')=?2
           AND json_extract(ci_receipt,'$.subject.workflow_rev')<>?3",
        params![author.task, scope.step_id, scope.workflow_rev, now],
    ));
    let mut rows = Vec::new();
    for (key, check) in requirements {
        if let Some((_, _, receipt)) = external_ci_on(tx, author, scope, key, check)? {
            rows.push(receipt);
        } else {
            let receipt = ExternalCiReceipt {
                subject: scope.clone(),
                check: check.clone(),
                next_probe_at: now,
                observed_at: None,
                repository_id: None,
                observation: None,
            };
            db!(tx.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,status,command,ci_receipt)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,'queued','{\"source\":\"ci\"}',?8)",
                params![Ulid::generate().to_string(),author.task,author.rev,author.r#gen,author.attempt_id,
                    ci_subject_key(scope,check)?,key,encode_json(&receipt)?],
            ));
            rows.push(receipt);
        }
    }
    external_ci_progress(&rows)
}

pub(super) fn settle_external_ci_tx(
    tx: &Transaction<'_>,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    repo_and_results: (Option<u64>, &ExternalCiObservations),
    recovery_ms: i64,
    now: i64,
) -> Result<ExternalCiProgress> {
    let mut rows = Vec::with_capacity(requirements.len());
    let repository = repo_and_results.0.filter(|id| {
        *id > 0
            && scope
                .expected_repository_id
                .is_none_or(|expected| *id == expected)
    });
    for (key, check) in requirements {
        let (id, _, mut receipt) = external_ci_on(tx, author, scope, key, check)?
            .ok_or_else(|| ci_stale("The CI observation has no committed CheckRun intent"))?;
        let observation = repo_and_results
            .1
            .get(key)
            .filter(|_| repository.is_some())
            .cloned()
            .unwrap_or_else(ExternalCiObservation::unreadable);
        if observation.state == ExternalCiState::Passed && !ci_positive(&observation, check) {
            return Err(ci_stale(
                "Passing CI result differs from the required identity or producer",
            ));
        }
        let status = match observation.state {
            ExternalCiState::Passed => "passed",
            ExternalCiState::Failed => "failed",
            _ => "queued",
        };
        let finding = ci_finding(check, &observation, &scope.outgoing_oid);
        receipt.repository_id = repository;
        receipt.observed_at = Some(now);
        receipt.next_probe_at = now.saturating_add(recovery_ms);
        receipt.observation = Some(observation);
        db!(tx.execute(
            "UPDATE check_runs SET status=?2,ci_receipt=?3,findings=?4,reason=NULL,
               finished_at=CASE WHEN ?2='queued' THEN NULL ELSE ?5 END
             WHERE id=?1",
            params![id, status, encode_json(&receipt)?, finding, now],
        ));
        rows.push(receipt);
    }
    external_ci_progress(&rows)
}

#[derive(serde::Serialize)]
pub(super) struct ExternalCiAdmission {
    pub id: String,
    repository_id: Option<u64>,
    native_id: Option<u64>,
    producer_id: Option<u64>,
}

pub(super) fn passing_external_ci_on(
    conn: &Connection,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    observed_at: Option<i64>,
) -> Result<Vec<ExternalCiAdmission>> {
    let stale = || ci_stale("Required external CI is not passing for the prepared OID");
    let mut checks = Vec::new();
    for (key, check) in requirements {
        let (id, status, row) =
            external_ci_on(conn, author, scope, key, check)?.ok_or_else(stale)?;
        let result = row.observation.ok_or_else(stale)?;
        if status != "passed"
            || row.observed_at != observed_at
            || !ci_positive(&result, check)
            || !row.repository_id.is_some_and(|id| {
                id > 0
                    && scope
                        .expected_repository_id
                        .is_none_or(|expected| id == expected)
            })
        {
            return Err(stale());
        }
        checks.push(ExternalCiAdmission {
            id,
            repository_id: row.repository_id,
            native_id: result.native_id,
            producer_id: result.producer_id,
        });
    }
    Ok(checks)
}

fn external_ci_on(
    conn: &Connection,
    author: &CommandScope,
    scope: &ExternalCiScope,
    key: &str,
    check: &eliot_core::api::ExternalCiCheck,
) -> Result<Option<(String, String, ExternalCiReceipt)>> {
    let row: Option<(String, String, String)> = db!(conn.query_row(
        "SELECT id,status,ci_receipt FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3
         AND attempt_id=?4 AND subject_key=?5 AND check_id=?6 AND status<>'superseded' AND ci_receipt IS NOT NULL
         ORDER BY rowid DESC LIMIT 1",
        params![author.task,author.rev,author.r#gen,author.attempt_id,ci_subject_key(scope,check)?,key],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional());
    row.map(|(id, status, raw)| {
        let receipt: ExternalCiReceipt = serde_json::from_str(&raw)
            .map_err(|_| ci_stale("Malformed CheckRun external CI receipt"))?;
        if receipt.subject != *scope || receipt.check != *check {
            return Err(ci_stale(
                "CheckRun external CI receipt differs from its subject",
            ));
        }
        Ok((id, status, receipt))
    })
    .transpose()
}

fn ci_subject_key(
    scope: &ExternalCiScope,
    check: &eliot_core::api::ExternalCiCheck,
) -> Result<String> {
    let value = encode_json(&(scope, check))?;
    Ok(eliot_core::task_revision_digest(value.as_bytes()))
}

fn ci_positive(
    observation: &ExternalCiObservation,
    check: &eliot_core::api::ExternalCiCheck,
) -> bool {
    observation.state == ExternalCiState::Passed
        && observation.result.as_deref() == Some("success")
        && observation.native_id.is_some_and(|id| id > 0)
        && check
            .producer_id
            .is_none_or(|expected| observation.producer_id == Some(expected))
}

fn external_ci_progress(rows: &[ExternalCiReceipt]) -> Result<ExternalCiProgress> {
    let state = |r: &ExternalCiReceipt| {
        r.observation
            .as_ref()
            .map_or(ExternalCiState::Pending, |obs| obs.state)
    };
    let worst = rows
        .iter()
        .max_by_key(|r| state(r))
        .ok_or_else(|| ci_stale("CI policy has no requirements"))?;
    Ok(ExternalCiProgress {
        next_probe_at: rows
            .iter()
            .map(|r| r.next_probe_at)
            .max()
            .unwrap_or_default(),
        state: state(worst),
        finding: worst
            .observation
            .as_ref()
            .and_then(|obs| ci_finding(&worst.check, obs, &worst.subject.outgoing_oid)),
    })
}

fn ci_finding(
    check: &eliot_core::api::ExternalCiCheck,
    observation: &ExternalCiObservation,
    oid: &str,
) -> Option<String> {
    match observation.state {
        ExternalCiState::Failed => Some(format!(
            "Inspect and rerun external CI '{}' for {oid}. GitHub reported {} (result {}).",
            check.name,
            observation.result.as_deref().unwrap_or("failure"),
            observation.native_id.unwrap_or_default()
        )),
        ExternalCiState::Missing => Some(format!(
            "Required external CI '{}' is missing for {oid}.",
            check.name
        )),
        ExternalCiState::WrongProducer => Some(format!(
            "Check the external CI producer configured for '{}' and rerun it for {oid}.",
            check.name
        )),
        _ => None,
    }
}

pub(super) fn ci_stale(message: &str) -> Error {
    Error::new(ErrorCode::BadState, message).with_where("publication.admission.external_ci")
}

#[cfg(test)]
#[test]
fn repeated_check_diagnosis_uses_distinct_candidates_and_exact_failure_evidence() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open(&temp.path().join("eliot.db")).unwrap();
    let workflow = serde_json::from_value(json!({"gate":{"claim":"owner"},"checks":{
        "verify":{"run":"check","gate":"merge","artifact":"subject.commit"}
    }}))
    .unwrap();
    store
        .bootstrap_definitions(Some(&workflow), None, None)
        .unwrap();
    let tx = store.connection.transaction().unwrap();
    let binding = serde_json::json!({
        "route_id":"fixture","routes_rev":1,"harness":core::api::SUPPORTED_HARNESSES[0],
        "model":"fixture","account_id":"fixture",
        "process_profile_id":"fixture","process_profile_rev":"fixture",
    });
    tx.execute_batch(
        "INSERT INTO tasks(id,rev,status,gen,request,scope,kind,mode,review,depends,
             budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,
             created_at,updated_at,current_attempt_id)
         VALUES ('fixture',1,'checking',1,'{}','[]','change','direct',0,'[]',
             'fixture',1,1,0,'{}',1,1,'executor');",
    )
    .unwrap();
    tx.execute(
        "UPDATE tasks SET counters=?1 WHERE id='fixture'",
        [super::tasks::initial_task_counters().unwrap()],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
             budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES ('fixture',1,'executor',1,'executor',1,'parked','spent','observed',0,?1,1,1)",
        [binding.to_string()],
    )
    .unwrap();
    tx.commit().unwrap();
    let command = ProjectPolicyCheck {
        argv: vec!["check".into()],
        at_turn_end: None,
    };
    for (n, submission, commit, findings) in [
        (1, "done-a", "a", "first error"),
        (2, "done-b", "b", "same error"),
        (3, "done-c", "c", "same error"),
    ] {
        // Native continuation and the next submission are fixtures. Each
        // check still freezes and settles through the production Store paths.
        let tx = store.connection.transaction().unwrap();
        tx.execute_batch(
            "UPDATE tasks SET status='checking',held_reason=NULL WHERE id='fixture';
             UPDATE task_attempts SET status='parked' WHERE attempt_id='executor';
             UPDATE task_attempts SET stop_proof_json='{}' WHERE attempt_id='executor';",
        )
        .unwrap();
        let scope = CommandScope {
            task: "fixture".into(),
            rev: 1,
            r#gen: 1,
            attempt_id: "executor".into(),
            op_id: submission.into(),
        };
        let id = format!("{submission}-verify");
        let result = TaskResult::Change {
            scope: scope.clone(),
            base: "0".repeat(40),
            tree: commit.repeat(40),
            commit: commit.repeat(40),
            workflow_rev: 1,
            check_run_ids: Some(vec![id.clone()]),
            check_run_id: None,
        };
        tx.execute(
            "UPDATE tasks SET result=?1 WHERE id='fixture'",
            [encode_json(&result).unwrap()],
        )
        .unwrap();
        insert_check_run(&tx, &scope, &commit.repeat(40), "verify", &command).unwrap();
        tx.commit().unwrap();
        let TaskCheckStep::Run(run) = store.task_check_work("fixture").unwrap().unwrap().step
        else {
            panic!()
        };
        let job = CheckJob {
            id: submission.into(),
            cargo_target: None,
            process: None,
        };
        assert!(store.begin_task_check(&run, &job, n * 10).unwrap());
        let outcome = TaskCheckOutcome::Failed {
            exit_code: 7,
            findings: findings.into(),
        };
        let events = store
            .settle_task_check("fixture", Some((&run, outcome.clone())), n * 10 + 1)
            .unwrap();
        let red = events.iter().find(|e| e.kind == "task.checks_red").unwrap();
        assert_eq!(
            red.data["prior_check_run_id"].as_str(),
            (n == 3).then_some("done-b-verify")
        );
        assert_eq!(
            store.task_analysis_subject("fixture").unwrap().is_some(),
            n == 3
        );
        let state = load_task_execution_state_on(&store.connection, "fixture").unwrap();
        let expected = if n == 3 {
            TaskStatus::Held
        } else {
            TaskStatus::Running
        };
        assert_eq!(state.status, expected);
        assert_eq!(state.current_attempt.unwrap().id, "executor");
        assert!(
            store
                .settle_task_check("fixture", Some((&run, outcome)), n * 10 + 2)
                .unwrap()
                .is_empty()
        );
    }
}

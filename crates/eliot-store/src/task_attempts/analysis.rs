//! Atomic admission of an independent analyst Attempt.

use super::*;
use eliot_core::{
    AnalysisSubject, AttemptRole, AttemptStatus, BudgetCharge, CommandScope, NativeWorkEvidence,
    RouteIndependence, TaskAttempt, TaskExecutionEvent,
    api::{RouteQualificationBinding, RouteQualificationStatus, TaskStatus, WorkflowDefinition},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisAdmission {
    pub subject: AnalysisSubject,
    pub project_id: String,
    pub executor: AcceptedRouteBinding,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisRoute {
    pub binding: AcceptedRouteBinding,
    pub qualification: RouteQualificationBinding,
    pub independence: RouteIndependence,
}

impl Store {
    /// Read the currently active analysis subject and its parked executor.
    pub fn task_analysis_admission(
        &self,
        subject: &AnalysisSubject,
    ) -> Result<Option<TaskAnalysisAdmission>> {
        self.ensure_committed_reads()?;
        let state = super::load_task_execution_state_on(&self.connection, &subject.task_id)?;
        if state.status != TaskStatus::Held
            || state.held_reason.as_deref() != Some("analysis")
            || state.rev != subject.rev
            || state.r#gen != subject.r#gen
        {
            return Ok(None);
        }
        let Some(attempt) = state.current_attempt.as_ref() else {
            return Ok(None);
        };
        if attempt.role != AttemptRole::Executor
            || !matches!(
                attempt.status,
                AttemptStatus::Parked | AttemptStatus::Stopped
            )
        {
            return Ok(None);
        }
        if attempt.status == AttemptStatus::Stopped {
            let proven: bool = self
                .connection
                .query_row(
                    "SELECT stop_proof_json IS NOT NULL FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![subject.task_id, subject.r#gen, attempt.id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error)?
                .unwrap_or(false);
            if !proven {
                return Ok(None);
            }
        }
        let active: Option<String> = self
            .connection
            .query_row(
                "SELECT executor_attempt_id FROM task_analysis_subjects
                 WHERE task_id=?1 AND packet_digest=?2 AND rev=?3 AND gen=?4
                   AND analyst_attempt_id IS NULL AND closed_at IS NULL",
                params![
                    subject.task_id,
                    subject.packet_digest,
                    subject.rev,
                    subject.r#gen
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)?;
        if active.as_deref() != Some(attempt.id.as_str()) {
            return Ok(None);
        }
        let project_id: String = self
            .connection
            .query_row(
                "SELECT project_id FROM tasks WHERE id=?1",
                [&subject.task_id],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        Ok(Some(TaskAnalysisAdmission {
            subject: subject.clone(),
            project_id,
            executor: attempt.route_binding.clone(),
        }))
    }

    /// Admit the first currently usable analyst route under one Store write.
    pub fn admit_task_analyst(
        &mut self,
        subject: &AnalysisSubject,
        choices: &[TaskAnalysisRoute],
        attempt_id: &str,
        start_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        let subject = subject.clone();
        let choices = choices.to_vec();
        self.task_write(|tx| {
            let state = super::load_task_execution_state_on(tx, &subject.task_id)?;
            if state.status != TaskStatus::Held
                || state.held_reason.as_deref() != Some("analysis")
                || state.rev != subject.rev
                || state.r#gen != subject.r#gen
                || state.attempts_left <= 0
            {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let (wall_left_min, usd_left): (i64, Option<f64>) = tx
                .query_row(
                    "SELECT wall_left_min,usd_left FROM tasks WHERE id=?1",
                    [&subject.task_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(sql_error)?;
            if wall_left_min <= 0 || usd_left.is_some_and(|left| left <= 0.0) {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let executor = state.current_attempt.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::Conflict, "analysis executor is missing")
            })?;
            if executor.role != AttemptRole::Executor
                || !matches!(executor.status, AttemptStatus::Parked | AttemptStatus::Stopped)
            {
                return Ok(Change { value: false, events: Vec::new() });
            }
            if executor.status == AttemptStatus::Stopped {
                let proven: bool = tx
                    .query_row(
                        "SELECT stop_proof_json IS NOT NULL FROM task_attempt_custody
                         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                        params![subject.task_id, subject.r#gen, executor.id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_error)?
                    .unwrap_or(false);
                if !proven {
                    return Ok(Change { value: false, events: Vec::new() });
                }
            }
            let active_executor: String = tx
                .query_row(
                    "SELECT executor_attempt_id FROM task_analysis_subjects
                     WHERE task_id=?1 AND packet_digest=?2 AND rev=?3 AND gen=?4
                       AND analyst_attempt_id IS NULL AND closed_at IS NULL",
                    params![subject.task_id, subject.packet_digest, subject.rev, subject.r#gen],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error)?
                .ok_or_else(|| Error::new(ErrorCode::Conflict, "analysis subject is not active"))?;
            if active_executor != executor.id {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let project_id: String = tx
                .query_row("SELECT project_id FROM tasks WHERE id=?1", [&subject.task_id], |row| {
                    row.get(0)
                })
                .map_err(sql_error)?;
            let project = crate::projects::project_registration_tx(tx, &project_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
            let routes = definitions::routes(tx)?;
            let workflow_raw: String = tx
                .query_row(
                    "SELECT definition FROM accepted_definitions WHERE kind='workflow'
                     ORDER BY revision DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            let workflow: WorkflowDefinition = serde_json::from_str(&workflow_raw).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "stored workflow definition is invalid")
            })?;
            let mut selected = None;
            for choice in choices {
                if workflow.review.independence == "require"
                    && choice.independence == RouteIndependence::SameModel
                {
                    continue;
                }
                let Some(route) = routes
                    .definition
                    .as_ref()
                    .and_then(|definition| definition.route.iter().find(|route| route.id == choice.binding.route_id))
                else {
                    continue;
                };
                if choice.binding.routes_rev != routes.routes_rev
                    || route.harness != choice.binding.harness
                    || route.model != choice.binding.model
                    || route.account != choice.binding.account_id
                    || (!project.profiles.is_empty()
                        && !project
                            .profiles
                            .iter()
                            .any(|profile| profile == route.qualification_profile()))
                    || !choice.qualification.target.matches_route(route)
                    || definitions::check_route_qualification(tx, &choice.qualification)?
                        != RouteQualificationStatus::Qualified
                {
                    continue;
                }
                let scope = CommandScope {
                    op_id: start_op_id.to_owned(),
                    task: subject.task_id.clone(),
                    rev: subject.rev,
                    r#gen: subject.r#gen,
                    attempt_id: attempt_id.to_owned(),
                };
                scope.validate()?;
                if super::task_account_blocker_on(tx, &choice.binding, Some(&scope))?.is_some() {
                    continue;
                }
                selected = Some(choice);
                break;
            }
            let Some(choice) = selected else {
                return Ok(Change { value: false, events: Vec::new() });
            };
            let attempt = TaskAttempt {
                id: attempt_id.to_owned(),
                task: subject.task_id.clone(),
                role: AttemptRole::Analyst,
                n: subject.r#gen,
                r#gen: subject.r#gen,
                authorized_rev: subject.rev,
                budget_charge: BudgetCharge::Reserved,
                route_binding: choice.binding,
                deadline_ms: now.saturating_add(3_600_000),
                status: AttemptStatus::Starting,
                native_work: NativeWorkEvidence::NotObserved,
                independence: Some(choice.independence),
            };
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::AssignAnalyst {
                    attempt,
                    start_op_id: start_op_id.to_owned(),
                },
            )?;
            let mut events = super::persist_task_execution_transition_tx(
                tx,
                &transition,
                Some(&choice.qualification),
                now,
            )?;
            let changed = db!(tx.execute(
                "UPDATE task_analysis_subjects SET analyst_attempt_id=?1
                 WHERE task_id=?2 AND packet_digest=?3 AND analyst_attempt_id IS NULL AND closed_at IS NULL",
                params![attempt_id, subject.task_id, subject.packet_digest],
            ));
            if changed != 1 {
                return Err(Error::new(ErrorCode::Conflict, "analysis subject changed during admission"));
            }
            events.push(super::super::insert_daemon_event(
                tx,
                now,
                "task.analysis_admitted",
                "task",
                None,
                None,
                json!({"task_id": subject.task_id, "packet_digest": subject.packet_digest,
                       "attempt_id": attempt_id, "independence": choice.independence}),
            )?);
            Ok(Change { value: true, events })
        })
    }
}

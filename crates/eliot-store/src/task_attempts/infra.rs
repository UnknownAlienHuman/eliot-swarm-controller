//! Recovery of one retained Task infrastructure hold.

use super::super::tasks::{
    TASK_INFRA_FIXED_METHOD, TASK_INFRA_PROBES, reset_task_infra_recovery_tx, task_result_on,
};
use super::runtime::decode_runtime_json;
use super::*;
use eliot_core::api::{ProjectRegistrationView, TaskInfraFixedRequest, TaskResult};

pub struct TaskInfraProbe {
    pub scope: CommandScope,
    pub registration: Option<ProjectRegistrationView>,
    deadline: i64,
    reason: String,
}

pub(super) fn arm_probe_tx(tx: &Transaction<'_>, scope: &CommandScope, now: i64) -> Result<()> {
    let raw: Option<String> = db!(tx.query_row(
        "SELECT reason FROM task_runtime_intents WHERE op_id=?1 AND kind='start' AND state='planned'",
        [&scope.op_id], |row| row.get(0),
    ).optional()).flatten();
    let mut reason = TaskIntentReason::read(raw)?;
    if let Some(wait) = &mut reason.wait
        && wait.workspace_base
    {
        wait.infra_probe_failures = Some(0);
        wait.retry_at_ms =
            provider_holds::task_probe_at(now, 0, &provider_holds::task_probe_policy(tx)?);
        write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
    }
    Ok(())
}

fn due_probe(conn: &Connection, task: &str, now: i64) -> Result<Option<TaskInfraProbe>> {
    let row = db!(conn
        .query_row(
            &format!(
                "SELECT scope_json,project_id,deadline,reason FROM ({TASK_INFRA_PROBES})
            WHERE task_id=?1 AND closed AND deadline<=?2"
            ),
            params![task, now],
            |row| Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get(2)?,
                row.get(3)?
            )),
        )
        .optional());
    row.map(|(scope, project, deadline, reason)| {
        Ok(TaskInfraProbe {
            scope: decode_runtime_json(&scope)?,
            registration: super::super::projects::project_registration_tx(conn, &project)?,
            deadline,
            reason,
        })
    })
    .transpose()
}

impl Store {
    pub fn mark_task_infra_fixed(
        &mut self,
        principal: &str,
        request: &TaskInfraFixedRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Infrastructure recovery requires the Owner",
            ));
        }
        self.admit_task(
            principal,
            &request.id,
            TASK_INFRA_FIXED_METHOD,
            request,
            secrets,
            now,
            |tx| recover_task_infra_tx(tx, request, now),
        )
    }

    pub fn due_task_infra_probe(&self, task: &str, now: i64) -> Result<Option<TaskInfraProbe>> {
        self.ensure_task_control_durable()?;
        due_probe(&self.connection, task, now)
    }

    pub fn settle_task_infra_probe(
        &mut self,
        probe: &TaskInfraProbe,
        failure: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(current) = due_probe(tx, &probe.scope.task, now)? else { return Ok(Vec::new()) };
            if current.scope != probe.scope || current.deadline != probe.deadline || current.reason != probe.reason
                || current.registration.as_ref().map(|p| p.revision) != probe.registration.as_ref().map(|p| p.revision)
            {
                return Ok(Vec::new());
            }
            if let Some(detail) = failure {
                let mut reason = TaskIntentReason::read(Some(current.reason))?;
                let wait = reason.wait.as_mut().ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task infrastructure probe lost its recorded cause"))?;
                let failures = wait.infra_probe_failures.unwrap_or_default().saturating_add(1);
                wait.workspace_base = true;
                wait.infra_probe_failures = Some(failures);
                wait.retry_at_ms = provider_holds::task_probe_at(now, failures, &provider_holds::task_probe_policy(tx)?);
                wait.detail = detail.to_owned();
                write_task_intent_reason_tx(tx, &probe.scope.op_id, &reason)?;
                return Ok(Vec::new());
            }

            let request = TaskInfraFixedRequest {
                id: Ulid::generate().to_string(), task_id: probe.scope.task.clone(), expected_rev: probe.scope.rev,
            };
            let response = recover_task_infra_tx(tx, &request, now)?;
            let event = insert_daemon_event(tx, now, TASK_INFRA_FIXED_METHOD, "task", None, None,
                json!({"task_id":response.task_id,"rev":response.rev,"status":response.status,"probe":probe.scope.op_id}))?;
            Ok(vec![event])
        })
    }
}

fn recover_task_infra_tx(
    tx: &Transaction<'_>,
    request: &TaskInfraFixedRequest,
    now: i64,
) -> Result<TaskMutationResponse> {
    let task = &request.task_id;
    let state = load_task_execution_state_on(tx, task)?;
    if state.rev != request.expected_rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task revision changed before infrastructure recovery",
        ));
    }
    if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("infra") {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "Task has no infrastructure hold",
        ));
    }
    if !budget_stop_settled(tx, task)? || db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_attempt_custody c ON c.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND (c.workspace_state NOT IN ('not_reserved','ready','removed')
           OR (c.stop_proof_json IS NULL AND EXISTS(SELECT 1 FROM task_attempts a
                  WHERE a.attempt_id=c.attempt_id AND a.status='parked'))
           OR EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=t.current_attempt_id
             AND (i.state IN ('sending','unknown') OR (i.kind='stop' AND i.state='planned')))))",
        [task], |row| row.get::<_, bool>(0),
    )) {
        return Err(Error::new(ErrorCode::Busy, "Prior Task custody must settle before infrastructure recovery"));
    }

    let saved: Option<String> = db!(tx.query_row(
        "SELECT prev_status FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0)
    ));
    let result = task_result_on(tx, task)?;
    let current_check = result.as_ref().is_some_and(|result| match result {
        TaskResult::Change { scope, .. } | TaskResult::NoChange { scope, .. } => {
            scope.rev == state.rev
                && scope.r#gen == state.r#gen
                && state
                    .current_attempt
                    .as_ref()
                    .is_some_and(|attempt| scope.validate_for(attempt).is_ok())
        }
        TaskResult::Report { .. } => false,
    });
    let previous = match saved.as_deref() {
        Some("review")
            if result.is_some()
                || state
                    .current_attempt
                    .as_ref()
                    .is_some_and(|a| a.role == AttemptRole::Reviewer) =>
        {
            TaskStatus::Review
        }
        Some("checking") | None if current_check => TaskStatus::Checking,
        Some("running") | None
            if state
                .current_attempt
                .as_ref()
                .is_some_and(|a| a.status == AttemptStatus::Parked) =>
        {
            TaskStatus::Running
        }
        _ => TaskStatus::Ready,
    };
    let resume = if previous == TaskStatus::Running {
        let definition = db!(tx.query_row(
            "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
            params![task, state.rev],
            |row| row.get::<_, String>(0)
        ));
        task_held_resume_on(tx, &state, &decode_runtime_json(&definition)?, format!("infra-resume-{}", request.id),
            "The infrastructure hold was cleared. Continue this Task and submit its result again when ready.")?
            .filter(|(attempt, _)| state.current_attempt.as_ref() == Some(attempt) && attempt.authorized_rev == state.rev)
            .map(|(attempt, continuation)| (CommandScope {
                task: task.clone(), rev: state.rev, r#gen: state.r#gen, attempt_id: attempt.id, op_id: continuation.op_id.clone(),
            }, continuation))
    } else {
        None
    };
    let transition =
        reduce_task_execution(&state, &TaskExecutionEvent::InfraFixed { previous, resume })?;
    if previous == TaskStatus::Checking {
        super::super::check_runs::retry_task_checks_tx(tx, task, &request.id, now)?;
    }
    reset_task_infra_recovery_tx(tx, task)?;
    persist_task_execution_transition_tx(tx, &transition, None, now)?;
    let summary = task_summary(tx, task)?;
    Ok(TaskMutationResponse {
        id: request.id.clone(),
        task_id: task.clone(),
        rev: state.rev,
        status: summary.status,
        budget_root_id: summary.budget_root_id,
        held_reason: summary.held_reason,
        plan_ready: summary.plan_ready,
        edit_disposition: None,
    })
}

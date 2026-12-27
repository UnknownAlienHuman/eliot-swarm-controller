//! Recovery of one retained Task infrastructure hold.

use super::super::tasks::{
    InfraRetry, InfraRetryKind, TASK_INFRA_FIXED_METHOD, TASK_INFRA_PROBES, TaskAdmissionOutcome,
    admission_response, reset_task_infra_recovery_tx, task_infra_custody_open_on,
    task_infra_retry_on, task_result_on, write_task_infra_retry_tx,
};
use super::runtime::decode_runtime_json;
use super::*;
use eliot_core::api::{ProjectRegistrationView, TaskInfraFixedRequest, TaskResult};

pub(crate) fn retain_infra_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    rev: i64,
    kind: InfraRetryKind,
    now: i64,
) -> Result<()> {
    let failures = task_infra_retry_on(tx, task)?
        .filter(|retry| retry.rev == rev && retry.kind == kind)
        .map_or(0, |retry| retry.failures.saturating_add(1));
    let next_at =
        provider_holds::task_probe_at(now, failures, &provider_holds::task_probe_policy(tx)?);
    write_task_infra_retry_tx(
        tx,
        task,
        Some(&InfraRetry {
            rev,
            kind,
            failures,
            next_at: Some(next_at),
            failed_profile: None,
        }),
    )
}

// A delivered report request followed by another finished turn is quality
// evidence for the omission detector. An undelivered request is not.
pub(super) fn retain_aux_failure_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    kind: InfraRetryKind,
    now: i64,
) -> Result<()> {
    if task_infra_retry_on(tx, &attempt.task)?
        .is_some_and(|retry| retry.kind == kind && retry.failed_profile.is_some())
    {
        return Ok(());
    }
    let prefix = if attempt.role == AttemptRole::Manager {
        detector::MANAGER_REQUEST
    } else {
        detector::ANALYST_REQUEST
    };
    let delivered: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_detector_steers s
           JOIN task_counter_observations request ON request.source_seq=s.source_seq
             AND request.attempt_id=s.attempt_id AND request.rev=?2
           JOIN task_counter_observations o ON o.attempt_id=s.attempt_id
             AND o.runtime_id=request.runtime_id AND o.native_turn_id<>request.native_turn_id
             AND o.native_turn_id=s.applied_turn_id AND o.source_seq>s.source_seq
           JOIN task_runtime_intents i ON i.op_id=?3 || o.source_seq
             AND i.attempt_id=s.attempt_id AND i.rev=o.rev AND i.kind='stop'
           WHERE s.attempt_id=?1 AND o.rev=?2 AND s.state='applied' AND s.op_id=?4 || s.source_seq)",
        params![
            attempt.id,
            attempt.authorized_rev,
            crate::tasks::MISSING_REPORT_STOP,
            prefix,
        ],
        |row| row.get(0),
    ));
    if delivered {
        write_task_infra_retry_tx(tx, &attempt.task, None)
    } else {
        retain_infra_failure_tx(tx, &attempt.task, attempt.authorized_rev, kind, now)
    }
}

pub(super) fn launch_failure_on(conn: &Connection, task: &str) -> Result<Option<(String, String)>> {
    Ok(task_infra_retry_on(conn, task)?
        .filter(|retry| retry.kind == InfraRetryKind::Launch)
        .and_then(|retry| retry.failed_profile))
}

impl Store {
    pub fn previous_executor_failure(&self, scope: &CommandScope) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        if let Some((route, detail)) = launch_failure_on(&self.connection, &scope.task)? {
            return Ok(Some(format!(
                "Previous executor launch failed on route {route}. {detail}"
            )));
        }
        // A result without a resumable session returns to Ready. The next
        // executor gets the same evidence as a parked continuation.
        Ok(db!(self
            .connection
            .query_row(
                "SELECT CASE WHEN status='failed' AND exit_code IS NULL
                    AND json_extract(local_receipt,'$.completed.Rejected')=findings THEN findings END
                 FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3-1
                   AND status IN ('passed','failed','error') ORDER BY finished_at DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()).flatten())
    }
}

pub struct TaskInfraProbe {
    pub scope: CommandScope,
    pub registration: Option<ProjectRegistrationView>,
    deadline: i64,
    reason: String,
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
        let replaying = super::super::tasks::task_control_replay_active(&self.connection)?;
        self.commit_infra_fixed(principal, request, secrets, now, !replaying)
    }

    pub(crate) fn replay_secret_scan_infra_fixed(
        &mut self,
        request: &TaskInfraFixedRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        self.commit_infra_fixed("owner", request, secrets, now, true)
    }

    fn commit_infra_fixed(
        &mut self,
        principal: &str,
        request: &TaskInfraFixedRequest,
        secrets: &core::SecretPolicy,
        now: i64,
        scan_retry: bool,
    ) -> Result<Change<TaskMutationResponse>> {
        let admission = self.task_admission(
            principal,
            &request.id,
            TASK_INFRA_FIXED_METHOD,
            request,
            secrets,
            now,
        )?;
        self.ensure_committed_reads()?;
        if let Some(response) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(response));
        }
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, _| {
                let mut event_kind = TASK_INFRA_FIXED_METHOD;
                // Owner journal replay hashes the complete outcome, including
                // events. Freeze the exact Stop in that hash without changing
                // the public request or historical repair frame shape.
                let analyst_stop = crate::tasks::analyst_report_repair_on(tx, &request.task_id)?;
                let response = if scan_retry {
                    let state = load_task_execution_state_on(tx, &request.task_id)?;
                    if state.held_reason.as_deref() == Some("infra:secret_scan") {
                        if state.rev != request.expected_rev {
                            return Err(Error::new(
                                ErrorCode::StaleRevision,
                                "Task revision changed before scan retry",
                            ));
                        }
                        super::super::check_runs::reserve_local_secret_scan_retry_tx(
                            tx,
                            &state,
                            "infra:secret_scan",
                            &request.id,
                        )?;
                        event_kind = "task.secret_scan_retry_requested";
                        task_infra_response(tx, request)?
                    } else {
                        recover_task_infra_tx(tx, request, None, now)?
                    }
                } else {
                    recover_task_infra_tx(tx, request, None, now)?
                };
                let mut events = Vec::new();
                if let Some(stop_id) = analyst_stop {
                    events.push(insert_task_event(
                        tx, now, "task.analyst_repair_acknowledged", &request.task_id,
                        json!({"task_id":request.task_id, "rev":request.expected_rev,
                            "repair_id":request.id,"stop_id":stop_id}),
                    )?);
                }
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    receipt: admission_response(&response)?,
                    requeue: response.status == TaskStatus::Queued,
                    response,
                    event_kind,
                    events,
                })
            })
        })
    }

    /// Selection runs on a pinned snapshot. Dispatch must recheck control
    /// durability and the due probe together on the writer.
    pub fn due_task_infra_probe(&self, task: &str, now: i64) -> Result<Option<TaskInfraProbe>> {
        self.ensure_committed_reads()?;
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
            let response = recover_task_infra_tx(tx, &request, Some(InfraRetryKind::Launch), now)?;
            let event = insert_task_event(tx, now, TASK_INFRA_FIXED_METHOD, &response.task_id, json!({"task_id":response.task_id,"rev":response.rev,"status":response.status,"probe":probe.scope.op_id}))?;
            Ok(vec![event])
        })
    }

    pub fn advance_task_infra_retry(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, task)?;
            if let Some(event) = super::analysis::record_analyst_exit_tx(tx, &state, now)? {
                return Ok(vec![event]);
            }
            if !tasks::task_infra_due_on(tx, task, now)? {
                return Ok(Vec::new());
            }
            let Some(mut retry) = task_infra_retry_on(tx, task)? else {
                return Ok(Vec::new());
            };
            if retry.kind == InfraRetryKind::Analysis
                && tasks::analyst_report_repair_on(tx, task)?.is_some()
            {
                // A legacy deadline cannot acknowledge a settled omission or stay due forever.
                write_task_infra_retry_tx(tx, task, None)?;
                return Ok(Vec::new());
            }
            retry.next_at = None;
            write_task_infra_retry_tx(tx, task, Some(&retry))?;
            let request = TaskInfraFixedRequest {
                id: Ulid::generate().to_string(),
                task_id: task.to_owned(),
                expected_rev: retry.rev,
            };
            let response = recover_task_infra_tx(tx, &request, Some(retry.kind), now)?;
            let event = insert_task_event(
                tx,
                now,
                TASK_INFRA_FIXED_METHOD,
                task,
                json!({"task_id":task,"rev":retry.rev,"status":response.status,"probe":retry.kind}),
            )?;
            if response.status == TaskStatus::Queued {
                tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
            }
            Ok(vec![event])
        })
    }
}

fn recover_aux_infra_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    request: &TaskInfraFixedRequest,
    now: i64,
) -> Result<TaskMutationResponse> {
    let task = &state.task_id;
    let kind = match state.held_reason.as_deref() {
        Some("analysis") => InfraRetryKind::Analysis,
        Some("children") => InfraRetryKind::Children,
        _ => {
            return Err(Error::new(
                ErrorCode::TransitionNotAllowed,
                "Task has no recoverable infrastructure hold",
            ));
        }
    };
    let ready = match kind {
        InfraRetryKind::Analysis => db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND rev=?2 AND gen=?3
              AND executor_attempt_id=?4 AND analyst_attempt_id IS NULL AND verdict IS NULL AND closed_at IS NULL)",
            params![task,state.rev,state.r#gen,state.current_attempt.as_ref().map(|a| &a.id)], |row| row.get(0),
        )),
        InfraRetryKind::Children => db!(tx.query_row(
            "SELECT plan_ready=0 AND plan_pending_id IS NULL FROM tasks WHERE id=?1", [task], |row| row.get(0),
        )),
        _ => false,
    };
    if !ready {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Infrastructure retry subject or custody changed",
        ));
    }
    if kind == InfraRetryKind::Analysis
        && let Some(stop) = crate::tasks::analyst_report_repair_on(tx, task)?
    {
        let mut reason = intents::task_intent_reason_on(tx, &stop)?;
        reason.analysis_repair_pending = Some(false);
        intents::write_task_intent_reason_tx(tx, &stop, &reason)?;
        write_task_infra_retry_tx(tx, task, None)?;
        crate::tasks::sync_task_wait_tx(tx, task, Some("analysis"), now)?;
        return task_infra_response(tx, request);
    }
    let transition = reduce_task_execution(state, &TaskExecutionEvent::InfraAuxFixed)?;
    if task_infra_retry_on(tx, task)?.is_some_and(|retry| retry.pending()) {
        write_task_infra_retry_tx(tx, task, None)?;
    }
    persist_task_execution_transition_tx(tx, &transition, now)?;
    if kind == InfraRetryKind::Children {
        crate::tasks::sync_task_notice_tx(tx, &format!("task-manager:{task}"), None, now)?;
    }
    task_infra_response(tx, request)
}

fn recover_task_infra_tx(
    tx: &Transaction<'_>,
    request: &TaskInfraFixedRequest,
    probe: Option<InfraRetryKind>,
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
    if state.status != TaskStatus::Held {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "Task has no infrastructure hold",
        ));
    }
    if task_infra_custody_open_on(tx, task)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "Prior Task custody must settle before infrastructure recovery",
        ));
    }

    if state.held_reason.as_deref() != Some("infra") {
        return recover_aux_infra_tx(tx, &state, request, now);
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
    let failure = task_infra_retry_on(tx, task)?;
    let scheduled = failure
        .as_ref()
        .filter(|f| f.next_at.is_some())
        .map(|f| f.kind);
    let previous = match (probe.or(scheduled), saved.as_deref()) {
        (Some(InfraRetryKind::Integration), _) => {
            if crate::tasks::task_has_open_integration_tx(tx, task)? {
                return Err(Error::new(
                    ErrorCode::StaleSubject,
                    "Publication custody is open",
                ));
            }
            let target = Store::publication_resume_target_on(tx, &state)?;
            if target == TaskStatus::Ready {
                crate::tasks::set_integration_task_result_tx(tx, task, None)?;
            }
            target
        }
        (Some(InfraRetryKind::Launch), _) => TaskStatus::Ready,
        (Some(InfraRetryKind::Checking), _) if !current_check => {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Check retry lost its frozen Task subject",
            ));
        }
        (Some(InfraRetryKind::Checking), _) => TaskStatus::Checking,
        (_, Some("review"))
            if result.is_some()
                || state
                    .current_attempt
                    .as_ref()
                    .is_some_and(|a| a.role == AttemptRole::Reviewer) =>
        {
            TaskStatus::Review
        }
        (_, Some("checking") | None) if current_check => TaskStatus::Checking,
        (_, Some("running") | None)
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
    if probe.is_none() && failure.is_some_and(|f| f.failed_profile.is_none()) {
        write_task_infra_retry_tx(tx, task, None)?;
    }
    reset_task_infra_recovery_tx(tx, task)?;
    persist_task_execution_transition_tx(tx, &transition, now)?;
    task_infra_response(tx, request)
}

fn task_infra_response(
    tx: &Transaction<'_>,
    request: &TaskInfraFixedRequest,
) -> Result<TaskMutationResponse> {
    let summary = task_summary(tx, &request.task_id)?;
    Ok(TaskMutationResponse {
        id: request.id.clone(),
        task_id: request.task_id.clone(),
        rev: summary.rev,
        status: summary.status,
        held_reason: summary.held_reason,
        plan_ready: summary.plan_ready,
        edit_disposition: None,
    })
}

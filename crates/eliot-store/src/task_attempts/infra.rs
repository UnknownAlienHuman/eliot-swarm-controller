//! Recovery of one retained Task infrastructure hold.

use super::super::tasks::{
    InfraRetry, InfraRetryKind, LEGACY_LOCAL_INFRA_KIND, TASK_INFRA_FIXED_METHOD,
    TASK_INFRA_PROBES, TASK_INTEGRATION_RETRY_READY, TaskAdmissionOutcome, admission_response,
    reset_task_aux_restarts_tx, reset_task_infra_recovery_tx, task_aux_restarts_on,
    task_infra_custody_open_on, task_infra_probe_deadline_on, task_infra_retry_on, task_result_on,
    write_task_infra_retry_tx,
};
use super::runtime::decode_runtime_json;
use super::*;
use eliot_core::api::{ProjectRegistrationView, TaskInfraFixedRequest, TaskResult};

pub(super) fn launch_trial(counters: &Value, rev: i64) -> Result<bool> {
    let Some(value) = counters.get("infra_retry") else {
        return Ok(false);
    };
    let retry: InfraRetry = serde_json::from_value(value.clone()).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored infrastructure retry is invalid",
        )
    })?;
    Ok(retry.rev == rev && retry.kind == InfraRetryKind::Launch && retry.next_at.is_none())
}

pub(crate) fn schedule_local_retry_tx(
    tx: &Transaction<'_>,
    task: &str,
    rev: i64,
    kind: InfraRetryKind,
    now: i64,
) -> Result<i64> {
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
    )?;
    Ok(next_at)
}

pub(super) fn observe_local_transition_tx(
    tx: &Transaction<'_>,
    transition: &core::TaskExecutionTransition,
    now: i64,
) -> Result<()> {
    let state = &transition.state;
    let task = &state.task_id;
    if state.status == TaskStatus::Held && state.held_reason.as_deref() == Some("infra") {
        let previous: String = db!(tx.query_row(
            "SELECT status FROM tasks WHERE id=?1",
            [task],
            |row| row.get(0)
        ));
        let retry = match previous.as_str() {
            "checking" => Some(InfraRetryKind::Checking),
            "claimed" | "running" if state.launch_failures >= 3 || state.launch_infra_trial => {
                // Base-fetch has its own retained failure and performs the
                // same Git readback before admitting another claim.
                let base_wait: bool = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
                     WHERE i.attempt_id=?1 AND i.rev=?2 AND i.kind='start' AND i.state='planned'
                      AND CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.workspace_base')=1 ELSE 0 END)",
                    params![state.current_attempt.as_ref().map(|a| &a.id), state.rev], |row| row.get(0),
                ));
                (!base_wait).then_some(InfraRetryKind::Launch)
            }
            _ => None,
        };
        if let Some(kind) = retry {
            schedule_local_retry_tx(tx, task, state.rev, kind, now)?;
        }
        return Ok(());
    }
    if let Some(retry) = task_infra_retry_on(tx, task)?
        && retry.next_at.is_none()
    {
        let finished = match retry.kind {
            InfraRetryKind::Launch => {
                state.status == TaskStatus::Running
                    && state.current_attempt.as_ref().is_some_and(|attempt| {
                        attempt.role == AttemptRole::Executor
                            && attempt.status == AttemptStatus::Running
                    })
                    || state.status == TaskStatus::Held
            }
            InfraRetryKind::Checking => state.status != TaskStatus::Checking,
            _ => false,
        };
        if finished {
            write_task_infra_retry_tx(tx, task, None)?;
        }
    }
    Ok(())
}

/// Only a confirmed pre-effect refusal can steer a fresh claim away from the
/// failed profile. Keep the existing retry deadline and custody checks.
pub(super) fn retain_profile_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    route: &str,
    detail: &str,
) -> Result<()> {
    if let Some(mut retry) = task_infra_retry_on(tx, task)?
        && retry.kind == InfraRetryKind::Launch
    {
        retry.failed_profile = Some((route.to_owned(), detail.to_owned()));
        write_task_infra_retry_tx(tx, task, Some(&retry))?;
    }
    Ok(())
}

pub(super) fn launch_failure_on(conn: &Connection, task: &str) -> Result<Option<(String, String)>> {
    Ok(task_infra_retry_on(conn, task)?
        .filter(|retry| retry.kind == InfraRetryKind::Launch && retry.next_at.is_none())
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
                let analyst_stop = super::analysis::analyst_report_repair_on(tx, &request.task_id)?;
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
        // Most Task wakes are unrelated to infrastructure recovery.
        let held: bool = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='held')",
            [task],
            |row| row.get(0),
        ));
        if !held {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, task)?;
            if let Some(event) = super::analysis::record_analyst_exit_tx(tx, &state, now)? {
                return Ok(vec![event]);
            }
            if super::analysis::analyst_report_repair_on(tx, task)?.is_some() {
                return Ok(Vec::new());
            }
            let mut retry = match task_infra_retry_on(tx, task)? {
                Some(retry) => retry,
                None => {
                    let (rev, kind): (i64, Option<String>) = db!(tx.query_row(
                        &format!("SELECT rev,{LEGACY_LOCAL_INFRA_KIND} FROM tasks t WHERE id=?1"),
                        [task],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    ));
                    let kind = match kind.as_deref() {
                        Some("launch") if task_infra_probe_deadline_on(tx, task)?.is_none() => {
                            InfraRetryKind::Launch
                        }
                        Some("checking") => InfraRetryKind::Checking,
                        Some("analysis") => InfraRetryKind::Analysis,
                        Some("children") => InfraRetryKind::Children,
                        Some("integration") => InfraRetryKind::Integration,
                        _ => return Ok(Vec::new()),
                    };
                    schedule_local_retry_tx(tx, task, rev, kind, now)?;
                    return Ok(Vec::new());
                }
            };
            if retry.next_at.is_none_or(|at| at > now)
                || !local_retry_matches(&state, retry.kind)
                || task_infra_custody_open_on(tx, task)?
                || (retry.kind == InfraRetryKind::Integration
                    && !integration_recovery_ready_on(tx, task)?)
            {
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
                super::super::tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
            }
            Ok(vec![event])
        })
    }
}

fn local_retry_matches(state: &TaskExecutionState, kind: InfraRetryKind) -> bool {
    state.status == TaskStatus::Held
        && match (kind, state.held_reason.as_deref()) {
            (InfraRetryKind::Launch | InfraRetryKind::Checking, Some("infra")) => true,
            (InfraRetryKind::Analysis, Some("analysis")) => true,
            (InfraRetryKind::Children, Some("children")) => true,
            (InfraRetryKind::Integration, Some(reason)) => {
                reason == "infra" || reason.starts_with("integration_")
            }
            _ => false,
        }
}

fn integration_recovery_ready_on(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT {TASK_INTEGRATION_RETRY_READY} FROM tasks t WHERE id=?1"),
        [task],
        |row| row.get(0),
    )))
}

fn recover_aux_infra_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    request: &TaskInfraFixedRequest,
    probe: Option<InfraRetryKind>,
    now: i64,
) -> Result<TaskMutationResponse> {
    let task = &state.task_id;
    let kind = match state.held_reason.as_deref() {
        Some("analysis") => InfraRetryKind::Analysis,
        Some("children") => InfraRetryKind::Children,
        Some(reason) if reason.starts_with("integration_") => InfraRetryKind::Integration,
        _ => {
            return Err(Error::new(
                ErrorCode::TransitionNotAllowed,
                "Task has no recoverable infrastructure hold",
            ));
        }
    };
    if probe.is_some_and(|probe| probe != kind) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Infrastructure probe belongs to another hold",
        ));
    }
    let ready = match kind {
        InfraRetryKind::Analysis => db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND rev=?2 AND gen=?3
              AND executor_attempt_id=?4 AND analyst_attempt_id IS NULL AND verdict IS NULL AND closed_at IS NULL)",
            params![task,state.rev,state.r#gen,state.current_attempt.as_ref().map(|a| &a.id)], |row| row.get(0),
        )),
        InfraRetryKind::Children => db!(tx.query_row(
            "SELECT plan_ready=0 AND plan_pending_id IS NULL FROM tasks WHERE id=?1", [task], |row| row.get(0),
        )),
        InfraRetryKind::Integration => integration_recovery_ready_on(tx, task)?,
        _ => false,
    };
    if !ready {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Infrastructure retry subject or custody changed",
        ));
    }
    if kind == InfraRetryKind::Analysis
        && let Some(stop) = super::analysis::analyst_report_repair_on(tx, task)?
    {
        if probe.is_some() {
            return Err(Error::new(ErrorCode::StaleSubject, "Analyst repair requires an Owner action"));
        }
        let mut reason = intents::task_intent_reason_on(tx, &stop)?;
        reason.analysis_repair_pending = Some(false);
        intents::write_task_intent_reason_tx(tx, &stop, &reason)?;
        reset_task_aux_restarts_tx(tx, task)?;
        write_task_infra_retry_tx(tx, task, None)?;
        crate::tasks::sync_task_wait_tx(tx, task, Some("analysis"), now)?;
        return task_infra_response(tx, request);
    }
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::InfraAuxFixed {
            aux_restarts: task_aux_restarts_on(tx, task)?,
        },
    )?;
    reset_task_aux_restarts_tx(tx, task)?;
    if probe.is_none() || kind == InfraRetryKind::Integration {
        write_task_infra_retry_tx(tx, task, None)?;
    }
    persist_task_execution_transition_tx(tx, &transition, None, now)?;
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
        return recover_aux_infra_tx(tx, &state, request, probe, now);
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
    let publication = task_infra_retry_on(tx, task)?
        .filter(|retry| retry.next_at.is_some() && retry.kind == InfraRetryKind::Integration);
    let previous = match (
        probe.or(publication.map(|retry| retry.kind)),
        saved.as_deref(),
    ) {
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
    if probe.is_none() {
        write_task_infra_retry_tx(tx, task, None)?;
    }
    reset_task_infra_recovery_tx(tx, task)?;
    persist_task_execution_transition_tx(tx, &transition, None, now)?;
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

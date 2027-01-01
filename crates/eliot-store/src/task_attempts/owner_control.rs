use super::super::check_runs::{retry_task_checks_tx, supersede_stale_task_checks_tx};
use super::super::tasks::{
    TaskAdmission, TaskAdmissionOutcome, admission_response, append_task_pending_tx, decode,
    enum_text, is_owner_stop, supersede_owner_pauses_tx, task_has_open_integration_tx,
    task_infra_custody_open_on, task_result_on, update_task_pending_tx, write_previous_hold_tx,
};
use super::*;
use eliot_core::api::{TaskControlResponse, TaskMoveRequest, TaskResumeRequest, TaskStopRequest};
use eliot_core::{CommandScope, TaskExecutionEvent, TaskExecutionState, reduce_task_execution};

const OWNER_PAUSE: &str = "blocked:owner_stop";

#[derive(serde::Serialize, serde::Deserialize)]
struct PauseEvidence {
    rev: i64,
    held_reason: Option<String>,
    held_reason_before: Option<String>,
    prev_status: Option<TaskStatus>,
    source_stop_id: Option<String>,
}

impl Store {
    pub fn stop_task(
        &mut self,
        principal: &str,
        request: &TaskStopRequest,
        secrets: &core::SecretPolicy,
        audit: Option<&OwnerProcess>,
        now: i64,
    ) -> Result<Change<TaskControlResponse>> {
        request.validate()?;
        let admission =
            self.owner_admission(principal, &request.id, "task.stop", request, secrets, now)?;
        admission.control(self, audit, |a, tx| {
            a.commit_with(tx, |tx, _| stop_tx(tx, request, now))
        })
    }

    pub fn move_task(
        &mut self,
        principal: &str,
        request: &TaskMoveRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskControlResponse>> {
        request.validate()?;
        let admission =
            self.owner_admission(principal, &request.id, "task.move", request, secrets, now)?;
        self.apply_owner_task_control(admission, |tx| move_tx(tx, request, now))
    }

    pub fn resume_task(
        &mut self,
        principal: &str,
        request: &TaskResumeRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskControlResponse>> {
        request.validate()?;
        let admission =
            self.owner_admission(principal, &request.id, "task.resume", request, secrets, now)?;
        self.apply_owner_task_control(admission, |tx| {
            let outcome = resume_tx(tx, request, now)?;
            supersede_owner_pauses_tx(tx, &request.task_id, &request.id)?;
            Ok(outcome)
        })
    }

    fn apply_owner_task_control(
        &mut self,
        admission: TaskAdmission<'_>,
        apply: impl FnOnce(&Transaction<'_>) -> Result<TaskAdmissionOutcome<TaskControlResponse>>,
    ) -> Result<Change<TaskControlResponse>> {
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| admission.commit_with(tx, |tx, _| apply(tx)))
    }

    fn owner_admission<'a>(
        &self,
        principal: &'a str,
        id: &'a str,
        method: &'static str,
        request: &impl serde::Serialize,
        secrets: &'a core::SecretPolicy,
        now: i64,
    ) -> Result<TaskAdmission<'a>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can pause, resume or move a Task",
            ));
        }
        self.task_admission(principal, id, method, request, secrets, now)
    }
}

fn current_control_state(tx: &Transaction<'_>, task: &str, rev: i64) -> Result<TaskExecutionState> {
    let state = load_task_execution_state_on(tx, task)?;
    if state.rev != rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task revision changed. Read the current Task before issuing another control.",
        ));
    }
    Ok(state)
}

pub(super) fn integration_owns_control(
    tx: &Transaction<'_>,
    task: &str,
    status: TaskStatus,
    reason: Option<&str>,
) -> Result<bool> {
    if status == TaskStatus::Integrating || task_has_open_integration_tx(tx, task)? {
        return Ok(true);
    }
    if status != TaskStatus::Held {
        return Ok(false);
    }
    let integration = |hold: &str| hold.starts_with("integration_");
    Ok(reason.is_some_and(integration)
        || reason == Some(OWNER_PAUSE)
            && previous_hold(tx, task)?
                .1
                .as_deref()
                .is_some_and(integration))
}

pub(super) fn cancel_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    id: &str,
    reason: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &state.task_id;
    if integration_owns_control(tx, task, state.status, state.held_reason.as_deref())? {
        if crate::tasks::task_pending_kind_tx(tx, task, "cancel")? {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task cancellation is already pending",
            ));
        }
        append_task_pending_tx(
            tx,
            task,
            &json!({"kind":"cancel","id":id,"reason":reason}),
            now,
        )?;
        if !crate::tasks::held_publication_settled_tx(tx, task)? {
            return Ok(vec![insert_task_event(
                tx,
                now,
                "task.cancel_pending",
                task,
                json!({"task_id":task,"cancel_id":id}),
            )?]);
        }
        if crate::tasks::task_pending_kind_tx(tx, task, "edit")? {
            return Ok(crate::tasks::settle_deferred_integration_controls_tx(
                tx, task, false, now,
            )?
            .into_iter()
            .collect());
        }
        update_task_pending_tx(tx, task, &[], now)?;
        write_previous_hold_tx(tx, task, None, None)?;
    }
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::Cancel {
            expected_rev: state.rev,
            stop_op_id: id.to_owned(),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, now)
}

fn move_tx(
    tx: &Transaction<'_>,
    request: &TaskMoveRequest,
    now: i64,
) -> Result<TaskAdmissionOutcome<TaskControlResponse>> {
    let task = &request.task_id;
    let state = current_control_state(tx, task, request.expected_rev)?;
    let invalid = || {
        Error::new(
            ErrorCode::TransitionNotAllowed,
            "Move requires a running or held executor without a pending publication or policy decision",
        )
    };
    let attempt = state
        .current_attempt
        .as_ref()
        .filter(|a| a.role == AttemptRole::Executor)
        .ok_or_else(invalid)?;
    let hold = if state.held_reason.as_deref() == Some(OWNER_PAUSE) {
        previous_hold(tx, task)?.1
    } else {
        state.held_reason.clone()
    };
    // Checks, review, queue and integration own their statuses, so a stored
    // result can only still be pending there if the owner paused the Task out
    // of one of those stages. A rejected result resumes the same executor to
    // running, which keeps its stored evidence but is movable.
    if state.held_reason.as_deref() == Some(OWNER_PAUSE) {
        let prev = previous_hold(tx, task)?.0;
        if matches!(
            prev,
            Some(
                TaskStatus::Checking
                    | TaskStatus::Review
                    | TaskStatus::Queued
                    | TaskStatus::Integrating
            )
        ) {
            let stage = enum_text(prev.expect("checked above"))?;
            return Err(Error::new(
                ErrorCode::TransitionNotAllowed,
                format!(
                    "Move requires a running or held executor without a pending publication or policy decision; waiting for {stage}"
                ),
            ));
        }
    }
    if !matches!(state.status, TaskStatus::Running | TaskStatus::Held)
        || state.pending_cancel
        || task_has_open_integration_tx(tx, task)?
        || hold.as_deref().is_some_and(|reason| {
            !core::TaskBlocker::is_hold(reason)
                && !matches!(
                    reason,
                    "provider"
                        | "infra"
                        | "blocked:route_missing"
                        | "blocked:route_qualification"
                        | admission_gate::REPLACE_WAIT
                        | admission_gate::CLAIM_WAIT
                )
        })
        || db!(tx.query_row(
            "SELECT provider_wait_scope IS 'cyber_policy' FROM tasks WHERE id=?1",
            [task],
            |r| r.get::<_, bool>(0)
        ))
    {
        return Err(invalid());
    }
    if let Some(id) = &request.route_id {
        let project = task_summary(tx, task)?.project_id;
        if id == &attempt.route_binding.route_id
            || admission_gate::project_route_on(tx, &project, id)?.is_none()
        {
            return Err(Error::invalid_field(
                "route_id",
                "a different Project-allowed executor route",
            ));
        }
    }
    let mut transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::OwnerStop {
            expected_rev: state.rev,
            stop_op_id: format!("owner-move-{}", request.id),
        },
    )?;
    // Commit the stop and replacement wait together. Only the controller
    // can admit the successor after proof of exit and Workspace capture.
    transition.state.held_reason = Some(admission_gate::REPLACE_WAIT.to_owned());
    let mut events = admission_gate::retire_executor_admission_tx(tx, task, now)?;
    supersede_owner_pauses_tx(tx, task, &request.id)?;
    write_previous_hold_tx(tx, task, None, None)?;
    events.extend(tasks::supersede_pending_done_tx(
        tx,
        task,
        &request.id,
        now,
    )?);
    events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
    let mut admitted = outcome(
        transition.state,
        &request.id,
        "task.move_requested",
        true,
        events,
    )?;
    admitted.receipt = json!({"response": admitted.response, "prior_attempt_id": attempt.id,
        "gen": state.r#gen, "route_id": request.route_id});
    Ok(admitted)
}

/// Pause in the same transaction as the Owner's Agent stop. A controller
/// stop already has a disposition and must not turn into an Owner pause.
pub(crate) fn pause_agent_task_tx(
    tx: &Transaction<'_>,
    agent: i64,
    now: i64,
) -> Result<Vec<Event>> {
    let Some((task_id, expected_rev)) = db!(tx
        .query_row(
            "SELECT t.id,t.rev FROM agents g JOIN task_attempts a ON a.attempt_id=g.attempt_id
         JOIN tasks t ON t.current_attempt_id=a.attempt_id
         WHERE g.id=?1 AND a.status IN ('starting','running')",
            [agent],
            |row| Ok((row.get(0)?, row.get(1)?))
        )
        .optional())
    else {
        return Ok(Vec::new());
    };
    let request = TaskStopRequest {
        id: Ulid::generate().to_string(),
        task_id,
        expected_rev,
        reason: "Stopped by you".into(),
    };
    Ok(TaskAdmission::prepare(
        "owner",
        &request.id,
        "task.stop",
        &request,
        &core::SecretPolicy::default(),
        now,
    )?
    .commit_with(tx, |tx, _| stop_tx(tx, &request, now))?
    .events)
}

fn stop_tx(
    tx: &Transaction<'_>,
    request: &TaskStopRequest,
    now: i64,
) -> Result<TaskAdmissionOutcome<TaskControlResponse>> {
    let state = current_control_state(tx, &request.task_id, request.expected_rev)?;
    let task = &request.task_id;
    if matches!(state.status, TaskStatus::Done | TaskStatus::Cancelled) {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "A terminal Task cannot be paused",
        ));
    }
    if state.held_reason.as_deref() == Some(OWNER_PAUSE) {
        return outcome(state, &request.id, "task.pause_retained", false, Vec::new());
    }
    if state.status == TaskStatus::Integrating || task_has_open_integration_tx(tx, task)? {
        if !pending_controls(tx, task)?.iter().any(is_owner_stop) {
            append_task_pending_tx(
                tx,
                task,
                &json!({"kind":"owner_stop", "id":request.id}),
                now,
            )?;
        }
        return outcome(state, &request.id, "task.pause_pending", true, Vec::new());
    }

    let (prev_status, held_reason_before) = retain_paused_stage_tx(tx, &state)?;
    let source_stop_id = if state.status == TaskStatus::Held {
        match &state.current_attempt {
            Some(attempt) => db!(tx.query_row(
                "SELECT stop_op_id FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND stop_op_id IS NOT NULL",
                params![task, attempt.r#gen, attempt.id], |row| row.get(0),
            ).optional()),
            None => None,
        }
    } else {
        None
    };
    let evidence = PauseEvidence {
        rev: state.rev,
        held_reason: state.held_reason.clone(),
        held_reason_before,
        prev_status,
        source_stop_id,
    };
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::OwnerStop {
            expected_rev: request.expected_rev,
            stop_op_id: format!("owner-stop-{}", request.id),
        },
    )?;
    let events = persist_task_execution_transition_tx(tx, &transition, now)?;
    if state.status == TaskStatus::Checking {
        supersede_stale_task_checks_tx(tx, task, now)?;
    }
    let mut applied = outcome(transition.state, &request.id, "task.paused", false, events)?;
    applied.receipt = json!({"response":applied.response,"pause":evidence});
    Ok(applied)
}

pub(super) fn retain_paused_stage_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
) -> Result<(Option<TaskStatus>, Option<String>)> {
    let previous = previous_hold(tx, &state.task_id)?;
    let stage = if state.status == TaskStatus::Held {
        previous.0
    } else {
        Some(state.status)
    };
    write_previous_hold_tx(tx, &state.task_id, stage, state.held_reason.as_deref())?;
    Ok(previous)
}

pub(super) fn resume_tx(
    tx: &Transaction<'_>,
    request: &TaskResumeRequest,
    now: i64,
) -> Result<TaskAdmissionOutcome<TaskControlResponse>> {
    let task = &request.task_id;
    let state = current_control_state(tx, task, request.expected_rev)?;
    // Project managers can resume Tasks, but cannot issue Owner-only infra_fixed.
    if let Some(reason @ ("infra" | "analysis" | "children")) = state.held_reason.as_deref()
        && tasks::task_owner_wait_on(tx, task, reason)?
            .owner_action
            .is_some()
    {
        super::infra::recover_task_infra_tx(
            tx,
            &core::api::TaskInfraFixedRequest {
                id: request.id.clone(),
                task_id: task.clone(),
                expected_rev: state.rev,
            },
            None,
            now,
        )?;
        return outcome(
            load_task_execution_state_on(tx, task)?,
            &request.id,
            tasks::TASK_INFRA_FIXED_METHOD,
            false,
            Vec::new(),
        );
    }
    let mut pending = pending_controls(tx, task)?;
    let count = pending.len();
    pending.retain(|item| !is_owner_stop(item));
    if pending.len() != count {
        update_task_pending_tx(tx, task, &pending, now)?;
    }
    if state
        .held_reason
        .as_deref()
        .is_some_and(TaskExecutionState::publication_verdict)
    {
        if task_has_open_integration_tx(tx, task)? || task_infra_custody_open_on(tx, task)? {
            return Err(Error::new(
                ErrorCode::Busy,
                "Publication or Runtime custody is still open",
            ));
        }
        let target = Store::publication_resume_target_on(tx, &state)?;
        if target == TaskStatus::Ready {
            // An explicit resume can ask a new executor to replace lost evidence.
            crate::tasks::set_integration_task_result_tx(tx, task, None)?;
        }
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::OwnerResume {
                expected_rev: request.expected_rev,
                target,
                held_reason: None,
                resume: None,
            },
        )?;
        let events = persist_task_execution_transition_tx(tx, &transition, now)?;
        return outcome(
            transition.state,
            &request.id,
            "task.owner_resumed",
            false,
            events,
        );
    }
    if state.executor_blocked() {
        if task_infra_custody_open_on(tx, task)? {
            return Err(Error::new(
                ErrorCode::Busy,
                "Task Runtime custody is unresolved. Swarm will keep reconciling it before resume.",
            ));
        }
        let manager = state
            .current_attempt
            .as_ref()
            .is_some_and(|a| a.role == AttemptRole::Manager);
        let operation = format!("owner-resume-{}", request.id);
        let reply = tasks::repair_reply_on(tx, task)?;
        let text = reply.map(|answer| {
            format!("Manager's answer to your blocker:\n{answer}\nContinue the Task.")
        });
        let text = text
            .as_deref()
            .unwrap_or("Recheck the reported blocker and continue the Task.");
        let definition = current_definition(tx, task, state.rev)?;
        let resume = task_held_resume_on(tx, &state, &definition, operation, text)?
            .filter(|(attempt, _)| {
                attempt.authorized_rev == state.rev
                    && state
                        .current_attempt
                        .as_ref()
                        .is_some_and(|current| current.id == attempt.id)
            })
            .map(|(attempt, continuation)| {
                (
                    CommandScope {
                        op_id: continuation.op_id.clone(),
                        task: task.clone(),
                        rev: state.rev,
                        r#gen: attempt.r#gen,
                        attempt_id: attempt.id,
                    },
                    continuation,
                )
            });
        if resume.is_none()
            && state.current_attempt.as_ref().is_some_and(|attempt| {
                attempt.native_work == NativeWorkEvidence::Observed
                    && attempt.status == AttemptStatus::Parked
            })
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "The retained native session cannot resume until its exact evidence is available.",
            ));
        }
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::OwnerResume {
                expected_rev: request.expected_rev,
                target: if manager {
                    TaskStatus::Held
                } else if resume.is_some() {
                    TaskStatus::Running
                } else {
                    TaskStatus::Ready
                },
                held_reason: manager.then(|| "children".into()),
                resume,
            },
        )?;
        let events = persist_task_execution_transition_tx(tx, &transition, now)?;
        return outcome(
            transition.state,
            &request.id,
            "task.owner_resumed",
            false,
            events,
        );
    }
    if state.held_reason.as_deref() != Some(OWNER_PAUSE) {
        return outcome(
            state,
            &request.id,
            if pending.len() != count {
                "task.pause_withdrawn"
            } else {
                "task.resume_unchanged"
            },
            false,
            Vec::new(),
        );
    }
    if task_infra_custody_open_on(tx, task)? {
        let blocker = task_infra_custody_blocker(tx, task)?;
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "Task stop custody is unresolved ({blocker}). Swarm will keep checking it; retry resume with the same id after it settles."
            ),
        ));
    }

    let (mut previous, mut hold) = previous_hold(tx, task)?;
    let evidence = pause_evidence(tx, task)?.filter(|evidence| evidence.held_reason == hold);
    let edited = evidence
        .as_ref()
        .is_some_and(|evidence| evidence.rev != state.rev);
    let mut nested = evidence
        .and_then(|evidence| evidence.held_reason_before)
        .filter(|nested| !edited || nested == "children");
    if matches!(hold.as_deref(), Some("budget" | "gate:budget_extend")) {
        hold = nested
            .take()
            .filter(|reason| matches!(reason.as_str(), "analysis" | "children"));
    }
    let gate_present: bool = db!(tx.query_row(
        "SELECT gate_wait IS NOT NULL FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0)
    ));
    if hold
        .as_deref()
        .is_some_and(|reason| reason.starts_with("gate:"))
        && !gate_present
        // A replacement may still be waiting for custody or a route.
        // Its proposal precedes creation of the route-specific Gate.
        && (edited || hold.as_deref() != Some(admission_gate::REPLACE_WAIT))
    {
        if edited {
            // An edit invalidates its earlier Gate and subject while retaining the pause.
            hold = None;
            previous = Some(TaskStatus::Ready);
        } else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "The paused Task's current Gate is missing. Inspect its Store evidence before resuming.",
            ));
        }
    }
    if edited && hold.as_deref() == Some("analysis") && task_result_on(tx, task)?.is_none() {
        hold = None;
        previous = Some(TaskStatus::Ready);
    }
    let mut resume = None;
    let target = if hold.is_some() {
        TaskStatus::Held
    } else {
        match previous.unwrap_or(TaskStatus::Ready) {
            TaskStatus::Running => {
                let definition = current_definition(tx, task, state.rev)?;
                let operation = format!("owner-resume-{}", request.id);
                let text = "The Owner resumed this Task. Continue the current Task revision.";
                if let Some((attempt, continuation)) =
                    task_held_resume_on(tx, &state, &definition, operation, text)?.filter(
                        |(attempt, _)| {
                            attempt.authorized_rev == state.rev
                                && state
                                    .current_attempt
                                    .as_ref()
                                    .is_some_and(|current| current.id == attempt.id)
                        },
                    )
                {
                    resume = Some((
                        CommandScope {
                            op_id: continuation.op_id.clone(),
                            task: task.clone(),
                            rev: state.rev,
                            r#gen: attempt.r#gen,
                            attempt_id: attempt.id,
                        },
                        continuation,
                    ));
                    TaskStatus::Running
                } else {
                    TaskStatus::Ready
                }
            }
            stage @ (TaskStatus::Checking | TaskStatus::Review | TaskStatus::Queued)
                if task_result_on(tx, task)?.is_some() =>
            {
                stage
            }
            _ => TaskStatus::Ready,
        }
    };
    if target == TaskStatus::Checking {
        retry_task_checks_tx(tx, task, &request.id, now)?;
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::OwnerResume {
            expected_rev: request.expected_rev,
            target,
            held_reason: hold,
            resume,
        },
    )?;
    // A parked executor keeps its submission for verification after resume.
    // If it cannot resume, close the submission before releasing its scope.
    let mut events = Vec::new();
    if target == TaskStatus::Ready {
        events.extend(crate::tasks::supersede_pending_done_tx(
            tx,
            task,
            &request.id,
            now,
        )?);
    }
    events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
    write_previous_hold_tx(
        tx,
        task,
        previous
            .filter(|_| target == TaskStatus::Held)
            .map(|stage| match stage {
                TaskStatus::Claimed => TaskStatus::Ready,
                other => other,
            }),
        nested.as_deref().filter(|_| target == TaskStatus::Held),
    )?;
    outcome(
        transition.state,
        &request.id,
        "task.owner_resumed",
        false,
        events,
    )
}

fn task_infra_custody_blocker(tx: &Transaction<'_>, task: &str) -> Result<String> {
    Ok(db!(tx.query_row("SELECT 'Attempt '||a.attempt_id||' (status '||a.status||')' FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id WHERE t.id=?1",[task],|r|r.get(0))))
}

fn outcome(
    state: TaskExecutionState,
    id: &str,
    event_kind: &'static str,
    pending: bool,
    events: Vec<Event>,
) -> Result<TaskAdmissionOutcome<TaskControlResponse>> {
    let response = TaskControlResponse {
        id: id.to_owned(),
        task_id: state.task_id,
        rev: state.rev,
        status: state.status,
        held_reason: state.held_reason,
        pending,
        stop_status: None,
        next_step: None,
    };
    Ok(TaskAdmissionOutcome {
        receipt: admission_response(&response)?,
        task_id: response.task_id.clone(),
        requeue: matches!(
            event_kind,
            "task.owner_resumed" | tasks::TASK_INFRA_FIXED_METHOD
        ) && state.status == TaskStatus::Queued,
        response,
        event_kind,
        events,
    })
}

fn pending_controls(tx: &Transaction<'_>, task: &str) -> Result<Vec<Value>> {
    let raw: String = db!(
        tx.query_row("SELECT pending FROM tasks WHERE id=?1", [task], |row| row
            .get(0))
    );
    decode(&raw)
}

fn previous_hold(tx: &Transaction<'_>, task: &str) -> Result<(Option<TaskStatus>, Option<String>)> {
    let (stage, reason): (Option<String>, _) = db!(tx.query_row(
        "SELECT prev_status,held_reason_before FROM tasks WHERE id=?1",
        [task],
        |row| Ok((row.get(0)?, row.get(1)?))
    ));
    Ok((
        stage
            .map(|stage| decode(&format!("\"{stage}\"")))
            .transpose()?,
        reason,
    ))
}

fn pause_evidence(tx: &Transaction<'_>, task: &str) -> Result<Option<PauseEvidence>> {
    Ok(current_pause_admission_on(tx, task)?.map(|(_, evidence)| evidence))
}

fn current_pause_admission_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<(String, PauseEvidence)>> {
    // The current pause is the newest pausing Stop that no resume marked. A
    // resume admitted by an earlier release did not mark its pauses, so an
    // unmarked pause must also be newer than every resume. Admission order is
    // the stamped or retained admission Event sequence; pruned events are a
    // prefix, and created_at orders legacy rows whose events were pruned.
    // Resolve missing stamps for the whole Task in one event scan. Resumes
    // do not carry a receipt stamp, so a correlated lookup rescans retained
    // events for each earlier resume while holding the writer.
    // Lead the event join with a zero-or-one-row guard so stamped-only Tasks
    // never enter the events scan.
    type Order = (Option<i64>, i64);
    let mut statement = db!(conn.prepare(
        "WITH controls AS MATERIALIZED (
            SELECT id, method, created_at,
                json_extract(receipt,'$.admission_seq') AS admission_seq,
                CASE WHEN method='task.stop' AND json_type(receipt,'$.pause')='object'
                     AND json_extract(receipt,'$.resumed_by') IS NULL
                     THEN json_extract(receipt,'$.pause') END AS pause
            FROM task_admissions
            WHERE task_id=?1 AND method IN ('task.stop','task.resume')
              AND (principal='owner' OR principal GLOB 'agent:*' OR principal GLOB 'remote_access:*')
         ), event_order AS (
            SELECT json_extract(data,'$.id') AS id, MIN(seq) AS seq
            FROM (SELECT 1 WHERE EXISTS (SELECT 1 FROM controls WHERE admission_seq IS NULL))
            CROSS JOIN events
            WHERE kind IN ('task.paused','task.owner_resumed','task.pause_withdrawn','task.resume_unchanged')
              AND json_extract(data,'$.id') IN (SELECT id FROM controls WHERE admission_seq IS NULL)
            GROUP BY json_extract(data,'$.id')
         )
         SELECT a.id, a.method, a.pause, COALESCE(a.admission_seq,e.seq), a.created_at
         FROM controls a LEFT JOIN event_order e ON e.id=a.id"
    ));
    let rows = db!(statement.query_map([task], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            (row.get(3)?, row.get(4)?),
        ))
    }));
    let rows = rows
        .collect::<rusqlite::Result<Vec<(String, String, Option<String>, Order)>>>()
        .map_err(sql_error!())?;
    let newest_resume = rows
        .iter()
        .filter(|(_, method, ..)| method == "task.resume")
        .map(|(.., order)| *order)
        .max();
    rows.into_iter()
        .filter_map(|(id, _, pause, order)| pause.map(|pause| (id, pause, order)))
        .filter(|(_, _, order)| newest_resume.is_none_or(|resume| *order > resume))
        .max_by_key(|(_, _, order)| *order)
        .map(|(id, raw, _)| Ok((id, decode(&raw)?)))
        .transpose()
}

fn current_definition(tx: &Transaction<'_>, task: &str, rev: i64) -> Result<TaskDefinition> {
    let raw: String = db!(tx.query_row(
        "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
        params![task, rev],
        |row| row.get(0)
    ));
    decode(&raw)
}

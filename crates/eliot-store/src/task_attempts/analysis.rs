//! Atomic admission of an independent analyst Attempt.

use super::*;
use eliot_core::api::{
    TaskVerdictDecision, TaskVerdictKind, TaskVerdictRequest, TaskVerdictSubject,
};
use eliot_core::{
    AnalysisSubject, AttemptRole, AttemptStatus, BudgetCharge, CommandScope, NativeWorkEvidence,
    RouteIndependence, TaskAttempt, TaskExecutionEvent,
    api::{RouteQualificationBinding, TaskStatus, WorkflowDefinition},
};

#[derive(Serialize, Deserialize)]
struct AnalysisVerdict {
    request: TaskVerdictRequest,
    author_attempt_id: String,
    independence: RouteIndependence,
    gate: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisAdmission {
    pub subject: AnalysisSubject,
    pub project_id: String,
    pub executor: AcceptedRouteBinding,
    pub executor_family: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisRoute {
    pub binding: AcceptedRouteBinding,
    pub qualification: RouteQualificationBinding,
    pub independence: RouteIndependence,
}

impl Store {
    pub fn task_verdict_replay_scope(
        &self,
        credential_digest: &str,
        id: &str,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        let raw: Option<String> = db!(self.connection.query_row(
            "SELECT i.scope_json FROM task_runtime_intents i JOIN task_admissions a ON a.task_id=i.task_id
             WHERE i.credential_digest=?1 AND a.id=?2 AND a.method='task.verdict'
                AND a.principal='attempt:' || i.attempt_id || ':' || i.rev",
            params![credential_digest,id], |row| row.get(0),
        ).optional());
        raw.as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored verdict author scope is invalid",
                )
            })
    }
    pub fn submit_task_verdict(
        &mut self,
        scope: &CommandScope,
        credential_digest: &str,
        request: &TaskVerdictRequest,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        scope.validate()?;
        request.validate()?;
        let principal = format!("attempt:{}:{}", scope.attempt_id, scope.rev);
        let digest = canonical::digest(&json!({"scope":scope,"request":request}))?;
        self.task_write(|tx| {
            if let Some(value) = replay(tx,&request.id,&principal,"task.verdict",&digest)? {
                return Ok(Change {value,events:Vec::new()});
            }
            if Self::task_credential_scope_on(tx,credential_digest)? != *scope {
                return Err(Error::new(ErrorCode::NotAllowed,"Verdict Attempt authority changed"));
            }
            let state = load_task_execution_state_on(tx,&scope.task)?;
            let attempt = state.current_attempt.as_ref().filter(|attempt| {
                matches!(attempt.role,AttemptRole::Reviewer | AttemptRole::Analyst)
                    && attempt.status == AttemptStatus::Running && scope.validate_for(attempt).is_ok()
            }).ok_or_else(|| Error::new(ErrorCode::NotAllowed,"Verdict requires the assigned role"))?;
            if (attempt.role == AttemptRole::Analyst) != (request.kind == TaskVerdictKind::Analysis) {
                return Err(Error::new(ErrorCode::Invalid,"Verdict kind does not match the assigned role"));
            }
            let independence = attempt.independence.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity,"Verdict author has no admission independence")
            })?;
            if command_binding(tx,&request.id)?.is_some() || write_exists(tx,&request.id)? {
                return Err(Error::new(ErrorCode::IdConflict,"Verdict id belongs to another mutation"));
            }
            ensure_no_digest_id(tx,&request.id,"Verdict id belongs to a completion digest")?;
            validate_id_age(&request.id,now)?;
            let (transition, verdict, subject) = match request.kind {
                TaskVerdictKind::Analysis => {
                    let subject = active_analyst_subject(tx,scope,&request.subject)?;
                    let workflow = task_verdict_workflow(tx,&scope.task)?;
                    let gate = match request.verdict {
                        TaskVerdictDecision::Replace | TaskVerdictDecision::RestartClean
                            if workflow.gate.replace_executor == "owner" => Some("replace_executor".to_owned()),
                        TaskVerdictDecision::Edit | TaskVerdictDecision::Split => Some("analysis_verdict".to_owned()),
                        _ if workflow.gate.analysis_verdict == "owner" => Some("analysis_verdict".to_owned()),
                        _ => None,
                    };
                    let transition = reduce_task_execution(&state,&TaskExecutionEvent::AnalysisVerdictAccepted {
                        scope:scope.clone(),stop_op_id:format!("verdict-stop-{}",request.id),gate:gate.clone(),
                    })?;
                    (transition,AnalysisVerdict {request:request.clone(),author_attempt_id:scope.attempt_id.clone(),independence,gate},Some(subject))
                }
                TaskVerdictKind::Review => {
                    verify_review_subject(tx,scope,&request.subject)?;
                    let aggregate: bool = db!(tx.query_row(
                        "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3
                           AND status='review'",
                        params![scope.task, scope.rev, scope.r#gen],
                        |row| row.get(0),
                    ));
                    let workflow = aggregate
                        .then(|| task_verdict_workflow(tx, &scope.task))
                        .transpose()?;
                    if aggregate {
                        let split_by_attempt_id: Option<String> = db!(tx.query_row(
                            "SELECT split_by_attempt_id FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                            params![scope.task, scope.rev, scope.r#gen],
                            |row| row.get(0),
                        ));
                        if split_by_attempt_id.as_deref() == Some(scope.attempt_id.as_str()) {
                            return Err(Error::new(
                                ErrorCode::NotAllowed,
                                "The aggregate plan author cannot review its report",
                            ));
                        }
                        if workflow.as_ref().is_some_and(|workflow| {
                            workflow.review.independence == "require"
                                && independence == RouteIndependence::SameModel
                        }) {
                            return Err(Error::new(
                                ErrorCode::NotAllowed,
                                "Aggregate review requires an independent route",
                            ));
                        }
                    }
                    let aggregate_rejects = if aggregate {
                        Some(super::super::tasks::record_aggregate_review_outcome_tx(
                            tx,
                            scope,
                            request.verdict == TaskVerdictDecision::Accept,
                        )?)
                    } else {
                        None
                    };
                    let owner_gate = aggregate
                        && request.verdict == TaskVerdictDecision::Accept
                        && workflow
                            .as_ref()
                            .is_some_and(|workflow| workflow.gate.accept_review == "owner");
                    if owner_gate {
                        let payload_digest = match &request.subject {
                            TaskVerdictSubject::Report { payload_digest, .. } => payload_digest,
                            _ => unreachable!("report subject was verified above"),
                        };
                        let workflow_rev: i64 = db!(tx.query_row(
                            "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
                            [&scope.task],
                            |row| row.get(0),
                        ));
                        super::super::tasks::record_report_gate_tx(
                            tx,
                            scope,
                            payload_digest,
                            workflow_rev,
                        )?;
                    }
                    let stop_op_id = format!("verdict-stop-{}", request.id);
                    let transition = if aggregate && !owner_gate {
                        match request.verdict {
                            TaskVerdictDecision::Accept => reduce_task_execution(
                                &state,
                                &TaskExecutionEvent::AggregateReviewAccepted {
                                    scope: scope.clone(),
                                    stop_op_id,
                                },
                            )?,
                            TaskVerdictDecision::Reject => reduce_task_execution(
                                &state,
                                &TaskExecutionEvent::AggregateReviewRejected {
                                    scope: scope.clone(),
                                    stop_op_id,
                                    analysis: aggregate_rejects.is_some_and(|rejects| rejects >= 3),
                                },
                            )?,
                            _ => unreachable!("review validation rejects non-review decisions"),
                        }
                    } else {
                        reduce_task_execution(
                            &state,
                            &TaskExecutionEvent::ReviewVerdictAccepted {
                                scope: scope.clone(),
                                stop_op_id,
                            },
                        )?
                    };
                    let gate = (owner_gate || !aggregate).then(|| "accept_review".to_owned());
                    (transition,AnalysisVerdict {request:request.clone(),author_attempt_id:scope.attempt_id.clone(),independence,gate},None)
                }
            };
            if let Some(subject) = subject {
                let changed = db!(tx.execute(
                    "UPDATE task_analysis_subjects SET verdict=?2 WHERE packet_digest=?1 AND verdict IS NULL AND closed_at IS NULL",
                    params![subject.packet_digest,encode_json(&verdict)?],
                ));
                if changed != 1 {
                    return Err(Error::new(ErrorCode::StaleSubject,"Analysis subject already settled"));
                }
            }
            let mut events = persist_task_execution_transition_tx(tx,&transition,None,now)?;
            let verdict_event = insert_daemon_event(tx,now,"task.verdict_recorded","task",None,None,
                json!({"scope":scope,"verdict":verdict}))?;
            events.push(verdict_event.clone());
            let aggregate: bool = db!(tx.query_row(
                "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![scope.task, scope.rev, scope.r#gen],
                |row| row.get(0),
            ));
            if aggregate {
                super::super::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task-review-route:{}", scope.task),
                    None,
                    now,
                )?;
                if transition.state.held_reason.as_deref() == Some("analysis") {
                    events.extend(enter_task_analysis_tx(tx, scope, &verdict_event, now)?);
                }
            }
            if let Some(gate) = verdict.gate.as_deref() {
                events.push(insert_daemon_event(tx,now,"task.verdict_gate","task",None,None,
                    json!({"scope":scope,"gate":gate,"verdict_id":request.id,"subject":request.subject}))?);
            }
            if aggregate && transition.state.status == TaskStatus::Done {
                events.push(insert_daemon_event(tx, now, "task.done", "task", None, None, json!({
                    "scope": scope,
                    "kind": "report",
                    "verdict_id": request.id,
                }))?);
            }
            let summary = task_summary(tx,&scope.task)?;
            let value = TaskMutationResponse {id:request.id.clone(),task_id:summary.task_id,rev:summary.rev,
                status:summary.status,budget_root_id:summary.budget_root_id,held_reason:summary.held_reason,plan_ready:summary.plan_ready};
            insert_task_admission_tx(tx,&request.id,&principal,"task.verdict",&digest,&scope.task,&value,now)?;
            Ok(Change {value,events})
        })
    }
    pub fn task_analysis_subject(&self, task: &str) -> Result<Option<AnalysisSubject>> {
        self.ensure_committed_reads()?;
        let raw: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT s.subject FROM task_analysis_subjects s JOIN tasks t ON t.id=s.task_id
             WHERE t.id=?1 AND t.rev=s.rev AND t.gen=s.gen AND t.held_reason='analysis'
               AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL",
                [task],
                |row| row.get(0),
            )
            .optional());
        raw.as_deref().map(decode_analysis_subject).transpose()
    }

    pub fn task_analysis_packet(&self, scope: &CommandScope) -> Result<(AnalysisSubject, Value)> {
        self.ensure_committed_reads()?;
        let (subject, evidence): (String, String) = db!(self.connection.query_row(
            "SELECT subject,evidence FROM task_analysis_subjects
             WHERE task_id=?1 AND rev=?2 AND gen=?3 AND analyst_attempt_id=?4 AND closed_at IS NULL",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?,row.get(1)?)),
        ));
        Ok((
            decode_analysis_subject(&subject)?,
            serde_json::from_str(&evidence).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task analysis packet is invalid",
                )
            })?,
        ))
    }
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
        let aggregate: bool = db!(self.connection.query_row(
            "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
            params![subject.task_id, subject.rev, subject.r#gen],
            |row| row.get(0),
        ));
        if (aggregate && attempt.role != AttemptRole::Reviewer)
            || (!aggregate && attempt.role != AttemptRole::Executor)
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
            executor_family: analysis_author_family_on(&self.connection, &attempt.route_binding)?,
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
            let (wall, reserved, usd_left, unresolved) = super::super::tasks::budget_balance(tx, &subject.task_id)?;
            if wall <= reserved || unresolved || usd_left.is_some_and(|left| left <= 0.0) {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let executor = state.current_attempt.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::Conflict, "analysis executor is missing")
            })?;
            let aggregate: bool = db!(tx.query_row(
                "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![subject.task_id, subject.rev, subject.r#gen],
                |row| row.get(0),
            ));
            if (aggregate && executor.role != AttemptRole::Reviewer)
                || (!aggregate && executor.role != AttemptRole::Executor)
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
            let routes = definitions::routes(tx)?;
            let workflow = task_verdict_workflow(tx,&subject.task_id)?;
            let author_family = analysis_author_family_on(tx,&executor.route_binding)?;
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
                if choice.independence != RouteIndependence::compare(&executor.route_binding.model,
                        author_family.as_deref(),&route.model,&route.family)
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
                if super::role_route_admission_blocker_on(tx, &project_id, &choice.binding,
                    &choice.qualification, usd_left.is_some(), Some(&scope))?.is_some() {
                    continue;
                }
                selected = Some(choice);
                break;
            }
            let Some(choice) = selected else {
                return Ok(Change { value: false, events: Vec::new() });
            };
            let analyst_n = if aggregate {
                db!(tx.query_row(
                    "SELECT COALESCE(MAX(n),0)+1 FROM task_attempts WHERE task_id=?1 AND role='analyst'",
                    [&subject.task_id],
                    |row| row.get(0),
                ))
            } else {
                subject.r#gen
            };
            let attempt = TaskAttempt {
                id: attempt_id.to_owned(),
                task: subject.task_id.clone(),
                role: AttemptRole::Analyst,
                n: analyst_n,
                r#gen: subject.r#gen,
                authorized_rev: subject.rev,
                budget_charge: BudgetCharge::Reserved,
                route_binding: choice.binding.clone(),
                deadline_ms: now.saturating_add(i64::try_from(workflow.limits.claim_ttl_min).unwrap_or(i64::MAX).saturating_mul(60_000)),
                status: AttemptStatus::Starting,
                native_work: NativeWorkEvidence::NotObserved,
                independence: Some(choice.independence),
            };
            let mut events = super::admit_auxiliary_attempt_tx(
                tx,
                &state,
                attempt,
                start_op_id,
                &choice.qualification,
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
            if choice.independence == RouteIndependence::SameModel {
                let wait = core::api::OwnerWait {
                    reason:"analysis_same_model".to_owned(),
                    next_step:"Run the analyst in a fresh session. No different model is currently available.".to_owned(),
                    next_at_ms:None,owner_action:None,
                };
                super::super::coordination::sync_owner_wait_tx(tx,&format!("task-analysis-route:{}",subject.packet_digest),Some(&wait),now)?;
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

fn analysis_author_family_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
) -> Result<Option<String>> {
    conn.query_row(
        "SELECT json_extract(r.value, '$.family') FROM accepted_definitions d,json_each(d.definition,'$.route') r
         WHERE d.kind='routes' AND d.revision=?1 AND json_extract(r.value,'$.id')=?2",
        params![binding.routes_rev,binding.route_id], |row| row.get::<_,Option<String>>(0),
    ).optional().map_err(sql_error).map(Option::flatten)
}

fn active_analyst_subject(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    submitted: &TaskVerdictSubject,
) -> Result<AnalysisSubject> {
    let raw: Option<String> = db!(tx
        .query_row(
            "SELECT subject FROM task_analysis_subjects WHERE task_id=?1 AND rev=?2 AND gen=?3
           AND analyst_attempt_id=?4 AND closed_at IS NULL AND verdict IS NULL",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional());
    let subject = raw
        .as_deref()
        .map(decode_analysis_subject)
        .transpose()?
        .ok_or_else(|| Error::new(ErrorCode::StaleSubject, "No current analysis subject"))?;
    let exact = TaskVerdictSubject::Analysis {
        task_id: subject.task_id.clone(),
        rev: subject.rev,
        r#gen: subject.r#gen,
        held_reason: subject.held_reason.clone(),
        packet_digest: subject.packet_digest.clone(),
    };
    if *submitted != exact {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Verdict subject differs from the current analysis packet",
        ));
    }
    Ok(subject)
}

fn verify_review_subject(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    submitted: &TaskVerdictSubject,
) -> Result<()> {
    use eliot_core::api::{TaskReportScope, TaskResult};
    let raw: Option<(Option<String>, String)> = db!(tx
        .query_row(
            "SELECT result,mode FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3 AND status='review'",
            params![scope.task, scope.rev, scope.r#gen],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let exact = match raw {
        None => None,
        Some((None, _)) => None,
        Some((Some(raw), mode)) => {
            let result: TaskResult = serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored review subject is invalid",
                )
            })?;
            match result {
                TaskResult::Change {
                    scope: origin,
                    base,
                    tree,
                    commit,
                    ..
                } if origin.rev == scope.rev
                    && origin.r#gen == scope.r#gen
                    && origin.task == scope.task
                    && mode != "aggregate" =>
                {
                    Some(TaskVerdictSubject::CodeCandidate {
                        task_id: origin.task,
                        rev: origin.rev,
                        r#gen: origin.r#gen,
                        base,
                        tree,
                        commit,
                    })
                }
                TaskResult::Report {
                    scope: origin,
                    payload_digest,
                    ..
                } if origin.rev() == scope.rev
                    && origin.r#gen() == scope.r#gen
                    && origin.task() == scope.task
                    && ((mode == "aggregate")
                        == matches!(&origin, TaskReportScope::Aggregate { .. })) =>
                {
                    Some(TaskVerdictSubject::Report {
                        task_id: origin.task().to_owned(),
                        rev: origin.rev(),
                        r#gen: origin.r#gen(),
                        payload_digest,
                    })
                }
                _ => None,
            }
        }
    };
    if exact.as_ref() != Some(submitted) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Verdict subject differs from the current review result",
        ));
    }
    Ok(())
}

fn task_verdict_workflow(conn: &Connection, task: &str) -> Result<WorkflowDefinition> {
    let raw: String = db!(conn.query_row(
        "SELECT w.definition FROM tasks t JOIN accepted_definitions w ON w.kind='workflow'
           AND w.revision=COALESCE(t.workflow_rev,t.creation_workflow_rev) WHERE t.id=?1",
        [task],
        |row| row.get(0),
    ));
    serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task workflow is invalid",
        )
    })
}

pub(super) fn resolve_analysis_stop_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("analysis")
        || state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.role != AttemptRole::Analyst
                || attempt.status != AttemptStatus::Stopped
                || scope.validate_for(attempt).is_err()
        })
    {
        return Ok(Vec::new());
    }
    let row: Option<(String,String,String)> = db!(tx.query_row(
        "SELECT packet_digest,executor_attempt_id,verdict FROM task_analysis_subjects
         WHERE task_id=?1 AND rev=?2 AND gen=?3 AND analyst_attempt_id=?4 AND closed_at IS NULL AND verdict IS NOT NULL",
        params![scope.task,scope.rev,scope.r#gen,scope.attempt_id],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional());
    let Some((packet, executor_id, raw)) = row else {
        return Ok(Vec::new());
    };
    let verdict: AnalysisVerdict = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored analysis verdict is invalid",
        )
    })?;
    if verdict.gate.is_some() {
        return Ok(Vec::new());
    }
    let aggregate: bool = db!(tx.query_row(
        "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
        params![scope.task, scope.rev, scope.r#gen],
        |row| row.get(0),
    ));
    let resume = if matches!(
        verdict.request.verdict,
        TaskVerdictDecision::Continue | TaskVerdictDecision::MarkHard
    ) {
        if aggregate {
            None
        } else {
            analysis_resume_on(tx, scope, &executor_id, &verdict)?
        }
    } else {
        None
    };
    if !aggregate && verdict.request.verdict == TaskVerdictDecision::MarkHard {
        super::super::tasks::mark_task_hard_tx(tx, scope)?;
    }
    let transition = if aggregate && verdict.request.verdict == TaskVerdictDecision::Cancel {
        reduce_task_execution(
            &state,
            &TaskExecutionEvent::AnalysisResolved {
                scope: scope.clone(),
                cancelled: true,
                resume: None,
            },
        )?
    } else if aggregate {
        reduce_task_execution(
            &state,
            &TaskExecutionEvent::AggregateAnalysisResolved {
                scope: scope.clone(),
            },
        )?
    } else {
        let cancelled = verdict.request.verdict == TaskVerdictDecision::Cancel;
        reduce_task_execution(
            &state,
            &TaskExecutionEvent::AnalysisResolved {
                scope: scope.clone(),
                cancelled,
                resume,
            },
        )?
    };
    db!(tx.execute("UPDATE task_analysis_subjects SET closed_at=?2 WHERE packet_digest=?1 AND closed_at IS NULL",
        params![packet,now]));
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    events.push(insert_daemon_event(
        tx,
        now,
        "task.analysis_resolved",
        "task",
        None,
        None,
        json!({"scope":scope,"verdict_id":verdict.request.id,"status":transition.state.status}),
    )?);
    Ok(events)
}

fn analysis_resume_on(
    tx: &Transaction<'_>,
    analyst: &CommandScope,
    executor_id: &str,
    verdict: &AnalysisVerdict,
) -> Result<Option<(TaskAttempt, core::TaskCheckContinuation)>> {
    let raw: Option<String> = db!(tx.query_row(
        "SELECT i.scope_json FROM task_runtime_intents i
         JOIN task_attempt_custody c ON c.attempt_id=i.attempt_id
         WHERE i.task_id=?1 AND i.rev=?2 AND i.gen=?3 AND i.attempt_id=?4 AND i.kind='start'
           AND c.stop_proof_json IS NOT NULL AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL
           AND c.workspace_ready=1
         ORDER BY i.created_at DESC LIMIT 1",
        params![analyst.task,analyst.rev,analyst.r#gen,executor_id], |row| row.get(0),
    ).optional());
    let Some(raw) = raw else { return Ok(None) };
    let scope: CommandScope = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored executor start scope is invalid",
        )
    })?;
    let Some(runtime) = super::runtime::load_task_runtime_intent_on(tx, &scope)? else {
        return Ok(None);
    };
    if runtime.attempt.status != AttemptStatus::Parked
        || task_account_blocker_on(tx, &runtime.attempt.route_binding, Some(&scope))?.is_some()
    {
        return Ok(None);
    }
    let note = verdict
        .request
        .note
        .as_deref()
        .or(verdict.request.evidence.as_deref())
        .unwrap_or_default();
    let continuation = task_check_continuation_on(
        tx,
        &analyst.task,
        format!("analysis-resume-{}", verdict.request.id),
        format!("Continue the Task using the analyst's findings:\n\n{note}"),
    )?;
    Ok(Some((runtime.attempt, continuation)))
}

fn decode_analysis_subject(raw: &str) -> Result<AnalysisSubject> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored analysis subject is invalid",
        )
    })
}

pub(crate) fn enter_task_analysis_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop: &Event,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let active: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND closed_at IS NULL)",
        [&scope.task],
        |row| row.get(0),
    ));
    if active {
        return Ok(Vec::new());
    }
    let evidence = json!({"stop":stop.data, "stop_seq":stop.seq});
    let subject = AnalysisSubject {
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        held_reason: "analysis".to_owned(),
        packet_digest: canonical::digest(&evidence)?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    };
    db!(tx.execute(
        "INSERT INTO task_analysis_subjects(packet_digest,task_id,rev,gen,subject,evidence,executor_attempt_id)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![subject.packet_digest,scope.task,scope.rev,scope.r#gen,encode_json(&subject)?,
            encode_json(&evidence)?,scope.attempt_id],
    ));
    let mut events = Vec::new();
    let held_reason = if state.status == TaskStatus::Held
        && matches!(state.held_reason.as_deref(), Some("analysis" | "budget"))
    {
        state.held_reason.clone()
    } else {
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::EnterAnalysis {
                scope: scope.clone(),
                stop_op_id: format!("detector-park-{}", stop.seq),
            },
        )?;
        events.extend(persist_task_execution_transition_tx(
            tx,
            &transition,
            None,
            now,
        )?);
        transition.state.held_reason
    };
    if held_reason.as_deref() == Some("budget") {
        let mut underlying = state;
        underlying.status = TaskStatus::Held;
        underlying.held_reason = Some("analysis".to_owned());
        events.push(open_budget_gate_tx(tx, &underlying, now)?);
    }
    events.push(insert_daemon_event(
        tx,
        now,
        "task.analysis_requested",
        "task",
        None,
        None,
        json!({"scope":scope,"subject":subject,"held_reason":held_reason}),
    )?);
    Ok(events)
}

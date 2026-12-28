//! Analysis subject lifecycle, verdicts and resolution of analyst proposals.

use super::*;
use eliot_core::api::{
    SecretScanKey, TaskAnalysisEdit, TaskGateDecisionRequest, TaskGateState, TaskGateSubject,
    TaskGateView, TaskReportScope, TaskResult, TaskVerdictDecision, TaskVerdictKind,
    TaskVerdictRequest, TaskVerdictSubject,
};
use eliot_core::{
    AnalysisSubject, AttemptRole, AttemptStatus, CommandScope, NativeWorkEvidence,
    RouteIndependence, TaskAttempt, TaskExecutionEvent,
    api::{TaskStatus, WorkflowDefinition},
};

mod admission;
mod review;

use admission::{
    admit_independent_attempt_tx, analysis_admission_on, analysis_author_family_on,
    review_author_route, review_slot_available, stop_proved_on,
};
pub(crate) use review::{accepted_code_review_on, apply_review_gate_tx};
pub(super) use review::{record_review_assignment_tx, resolve_review_stop_tx};
use review::{require_assigned_review_input, require_review_acceptance_on};

#[derive(Serialize, Deserialize)]
struct RecordedVerdict {
    request: TaskVerdictRequest,
    // Keep the durable request old-reader compatible. The receipt digest
    // still binds the complete submitted request, including this finding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    finding: Option<core::api::TaskReviewFinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edit: Option<TaskAnalysisEdit>,
    author_attempt_id: String,
    independence: RouteIndependence,
    gate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_pending_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_approval: Option<ReviewGateApproval>,
}

#[derive(Serialize, Deserialize)]
struct ReviewGateApproval {
    gate_id: String,
    decision_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum VerdictReceipt {
    Recorded {
        response: TaskMutationResponse,
        verdict: Box<RecordedVerdict>,
    },
    Legacy(TaskMutationResponse),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRoleAdmission<S> {
    pub subject: S,
    pub project_id: String,
    pub executor: AcceptedRouteBinding,
    pub executor_family: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisAdmission {
    pub route: TaskRoleAdmission<AnalysisSubject>,
    pub source_scope: CommandScope,
    pub source_role: AttemptRole,
    pub scan_scope: CommandScope,
    pub workspace: core::WorkspacePreparationInput,
    /// Tree and tip of a reviewed result, in the original executor's Workspace.
    pub frozen_range: Option<(String, String)>,
}

struct ReviewInput {
    subject: TaskVerdictSubject,
    author: CommandScope,
    artifact: Option<String>,
    clean_scan_key: Option<Box<SecretScanKey>>,
}

pub(super) const REVIEW_ASSIGNMENT: &str = "task.review.assign";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisRoute {
    pub binding: AcceptedRouteBinding,
    pub independence: RouteIndependence,
}

pub fn verdict_assignment_unavailable() -> Error {
    Error::new(
        ErrorCode::BadState,
        "This Attempt has no live verdict assignment. The Owner can inspect the Task for its outcome and next action. If a verdict is still needed, submit it from the new reviewer or analyst assignment.",
    )
    .with_where("task.verdict.assignment")
}

fn verdict_scope_on(conn: &Connection, credential_digest: &str) -> Result<CommandScope> {
    let scope = match Store::task_credential_scope_on(conn, credential_digest) {
        Ok(scope) => scope,
        Err(error)
            if matches!(
                error.code,
                ErrorCode::AuthenticationFailed
                    | ErrorCode::StaleGeneration
                    | ErrorCode::StaleRevision
            ) =>
        {
            // A retained digest can explain the denial. It grants no authority
            // to read the Task or accept another verdict.
            let known_verdict_author: bool = db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
                 JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
                 WHERE i.credential_digest=?1 AND i.kind IN ('start','revision_changed')
                   AND a.role IN ('reviewer','analyst'))",
                [credential_digest],
                |row| row.get(0),
            ));
            return Err(if known_verdict_author {
                verdict_assignment_unavailable()
            } else {
                error
            });
        }
        Err(error) => return Err(error),
    };
    let (role, status): (AttemptRole, AttemptStatus) = db!(conn.query_row(
        "SELECT role,status FROM task_attempts WHERE attempt_id=?1",
        [&scope.attempt_id],
        |row| Ok((read_task_enum(row, 0)?, read_task_enum(row, 1)?)),
    ));
    if !matches!(role, AttemptRole::Reviewer | AttemptRole::Analyst) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Verdict requires the assigned reviewer or analyst",
        ));
    }
    if status != AttemptStatus::Running {
        return Err(verdict_assignment_unavailable());
    }
    Ok(scope)
}

impl Store {
    pub fn task_verdict_scope(&self, credential_digest: &str) -> Result<CommandScope> {
        validate_task_credential_digest(credential_digest)?;
        self.ensure_committed_reads()?;
        verdict_scope_on(&self.connection, credential_digest)
    }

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
        let principal = format!("attempt:{}:{}", scope.attempt_id, scope.rev);
        let digest = canonical::digest(&json!({"scope":scope,"request":request}))?;
        self.task_write(|tx| {
            if let Some(receipt) = replay(tx,&request.id,&principal,"task.verdict",&digest)? {
                let value = match receipt {
                    VerdictReceipt::Recorded { response, .. } | VerdictReceipt::Legacy(response) => response,
                };
                return Ok(Change::without_events(value));
            }
            request.validate()?;
            if verdict_scope_on(tx,credential_digest)? != *scope {
                return Err(verdict_assignment_unavailable());
            }
            let state = load_task_execution_state_on(tx,&scope.task)?;
            let attempt = state.current_attempt.as_ref().filter(|attempt| {
                matches!(attempt.role,AttemptRole::Reviewer | AttemptRole::Analyst)
                    && attempt.status == AttemptStatus::Running && scope.validate_for(attempt).is_ok()
            }).ok_or_else(verdict_assignment_unavailable)?;
            if (attempt.role == AttemptRole::Analyst) != (request.kind == TaskVerdictKind::Analysis) {
                return Err(Error::new(ErrorCode::Invalid,"Verdict kind does not match the assigned role"));
            }
            let independence = attempt.independence.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity,"Verdict author has no admission independence")
            })?;
            if command_binding(tx,&request.id)?.is_some() || write_exists(tx,&request.id)? {
                return Err(Error::new(ErrorCode::IdConflict,"Verdict id belongs to another mutation"));
            }
            validate_id_age(&request.id,now)?;
            let aggregate: bool = db!(tx.query_row(
                "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![scope.task, scope.rev, scope.r#gen],
                |row| row.get(0),
            ));
            let (transition, mut verdict, subject) = match request.kind {
                TaskVerdictKind::Analysis => {
                    let subject = active_analyst_subject(tx,scope,&request.subject)?;
                    let workflow = task_verdict_workflow(tx,&scope.task)?;
                    let gate = match request.verdict {
                        _ if workflow.gate.analysis_verdict == "owner" => Some("analysis_verdict".to_owned()),
                        TaskVerdictDecision::Replace | TaskVerdictDecision::RestartClean
                            if !aggregate || workflow.gate.replace_executor == "owner" => Some("replace_executor".to_owned()),
                        _ => None,
                    };
                    let transition = reduce_task_execution(&state,&TaskExecutionEvent::AnalysisVerdictAccepted {
                        scope:scope.clone(),stop_op_id:format!("verdict-stop-{}",request.id),gate:gate.clone(),
                    })?;
                    let mut retained = request.clone();
                    let edit = retained.edit.take();
                    if let Some(proposed) = &edit {
                        // Check the combined definition before stopping the analyst.
                        edited_definition_on(tx, scope, proposed)?.validate()?;
                    }
                    let plan_pending_id = retained.split_plan.take()
                        .map(|body| admit_analysis_split_tx(tx, scope, &subject, &request.id, body, now))
                        .transpose()?;
                    (transition,RecordedVerdict {request:retained,edit,finding:None,author_attempt_id:scope.attempt_id.clone(),independence,gate,plan_pending_id,owner_approval:None},Some(subject))
                }
                TaskVerdictKind::Review => {
                    let review = require_assigned_review_input(tx, &state, scope)?;
                    if review.subject != request.subject || review.author.attempt_id == attempt.id {
                        return Err(Error::new(ErrorCode::StaleSubject, "Verdict subject differs from the assigned review result"));
                    }
                    if let Some(finding) = &request.finding {
                        let (_, definition) = tasks::task_definition_on(tx, &scope.task)?;
                        if !definition.criteria.iter().any(|criterion| {
                            criterion.split_once(':').is_some_and(|(id, _)| id == finding.criterion_id)
                        }) {
                            return Err(Error::invalid_field(
                                "finding.criterion_id",
                                "a criterion of this frozen Task revision",
                            ));
                        }
                    }
                    let workflow = task_verdict_workflow(tx, &scope.task)?;
                    if aggregate && !matches!(review.subject, TaskVerdictSubject::Report { .. }) {
                        return Err(Error::new(ErrorCode::StaleSubject, "Aggregate review requires its frozen report"));
                    }
                    // Backlog 1k: another family is verified at acceptance
                    // against the actual author binding, whatever the policy.
                    let author_binding = review_author_route(tx, &review.author)?;
                    let author_family = analysis_author_family_on(tx, &author_binding)?;
                    let reviewer_family = analysis_author_family_on(tx, &attempt.route_binding)?;
                    let other_family = reviewer_family.as_deref().is_some_and(|family| {
                        RouteIndependence::compare(
                            &author_binding.model,
                            author_family.as_deref(),
                            &attempt.route_binding.model,
                            family,
                        ) == RouteIndependence::OtherFamily
                    });
                    if !other_family {
                        return Err(Error::new(ErrorCode::NotAllowed, "Review requires a reviewer from another family"));
                    }
                    let approved = request.verdict == TaskVerdictDecision::Accept;
                    if approved {
                        require_review_acceptance_on(tx, &review)?;
                    }
                    let owner_gate = approved && workflow.gate.accept_review == "owner";
                    let code_candidate = matches!(review.subject, TaskVerdictSubject::CodeCandidate { .. });
                    let gate = owner_gate.then(|| "accept_review".to_owned());
                    if owner_gate {
                        super::super::tasks::record_review_gate_tx(tx, scope, request, code_candidate)?;
                    }
                    let stop_op_id = format!("verdict-stop-{}", request.id);
                    let event = if aggregate && !approved {
                        let rejects = super::super::tasks::record_aggregate_review_rejection_tx(tx, scope)?;
                        TaskExecutionEvent::AggregateReviewRejected {
                            scope: scope.clone(), stop_op_id, analysis: rejects >= 3,
                        }
                    } else {
                        super::super::tasks::record_review_decision_tx(tx, &scope.task, approved, owner_gate, now)?;
                        TaskExecutionEvent::ReviewVerdictAccepted {
                            scope: scope.clone(), stop_op_id, approved, owner_gate, code_candidate,
                        }
                    };
                    let transition = reduce_task_execution(&state, &event)?;
                    let mut retained = request.clone();
                    let finding = retained.finding.take();
                    (transition,RecordedVerdict {request:retained,edit:None,finding,author_attempt_id:scope.attempt_id.clone(),independence,gate,plan_pending_id:None,owner_approval:None},None)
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
                // Only the subject needs the full proposal. It can exceed the
                // Event limit; the receipt digest already binds its bytes.
                verdict.edit = None;
            }
            let mut events = persist_task_execution_transition_tx(tx,&transition,now)?;
            let recorded = insert_task_event(tx,now,"task.verdict_recorded",&scope.task,json!({"scope":scope,"verdict":verdict}))?;
            events.push(recorded.clone());
            if aggregate && request.kind == TaskVerdictKind::Review
                && transition.state.held_reason.as_deref() == Some("analysis")
            {
                events.extend(enter_task_analysis_tx(tx, scope, &recorded, now)?);
            }
            if transition.state.status == TaskStatus::Queued {
                super::super::tasks::record_task_queue_ticket_tx(tx, &scope.task, recorded.seq)?;
            }
            if request.verdict == TaskVerdictDecision::Accept && verdict.gate.is_none() {
                events.push(insert_task_event(tx,now,"task.review_accepted",&scope.task,json!({"scope":scope,"verdict_id":request.id,"subject":request.subject,"decided_by":"auto"}))?);
            }
            if transition.state.status == TaskStatus::Done {
                events.push(insert_task_event(tx,now,"task.done",&scope.task,json!({"scope":scope,"verdict_id":request.id,"subject":request.subject}))?);
            }
            if let Some(gate) = verdict.gate.as_deref() {
                events.push(insert_task_event(tx,now,"task.verdict_gate",&scope.task,json!({"scope":scope,"gate":gate,"verdict_id":request.id,"subject":request.subject}))?);
            }
            let summary = task_summary(tx,&scope.task)?;
            let value = TaskMutationResponse {id:request.id.clone(),task_id:summary.task_id,rev:summary.rev,
                status:summary.status,held_reason:summary.held_reason,plan_ready:summary.plan_ready,edit_disposition:None};
            let receipt = VerdictReceipt::Recorded { response: value.clone(), verdict: Box::new(verdict) };
            insert_task_admission_tx(tx,&request.id,&principal,"task.verdict",&digest,&scope.task,&receipt,now)?;
            Ok(Change {value,events})
        })
    }

    /// Admit the first usable route after the caller reads the scan in this transaction.
    pub(crate) fn admit_task_analyst_tx(
        tx: &Transaction<'_>,
        subject: &AnalysisSubject,
        (scan, scan_receipt): (&SecretScanKey, &str),
        choices: &[TaskAnalysisRoute],
        attempt_id: &str,
        start_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        let state = load_task_execution_state_on(tx, &subject.task_id)?;
        let Some(admission) = analysis_admission_on(tx, &state, subject)? else {
            return Ok(Change::without_events(false));
        };
        if scan.base != admission.workspace.base_oid
            || admission
                .frozen_range
                .as_ref()
                .is_some_and(|(tree, tip)| &scan.tree != tree || &scan.tip != tip)
        {
            return Ok(Change::without_events(false));
        }
        let scope = CommandScope {
            op_id: start_op_id.to_owned(),
            task: subject.task_id.clone(),
            rev: subject.rev,
            r#gen: subject.r#gen,
            attempt_id: attempt_id.to_owned(),
        };
        let admission = admit_independent_attempt_tx(
            tx,
            &state,
            &admission.route.executor,
            choices,
            &scope,
            None,
            now,
        )?;
        let Some(independence) = admission.value else {
            return Ok(Change::without_events(false));
        };
        let mut events = admission.events;
        let mut start = intents::task_intent_reason_on(tx, start_op_id)?;
        start.analysis_packet_digest = Some(subject.packet_digest.clone());
        intents::write_task_intent_reason_tx(tx, start_op_id, &start)?;
        let changed = db!(tx.execute(
            "UPDATE task_analysis_subjects SET analyst_attempt_id=?1
             WHERE task_id=?2 AND packet_digest=?3 AND analyst_attempt_id IS NULL AND closed_at IS NULL",
            params![attempt_id, subject.task_id, subject.packet_digest],
        ));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::Conflict,
                "analysis subject changed during admission",
            ));
        }
        events.push(super::super::insert_task_event(
            tx,
            now,
            "task.analysis_admitted",
            &subject.task_id,
            json!({"task_id": subject.task_id, "packet_digest": subject.packet_digest,
                   "attempt_id": attempt_id, "independence": independence,
                   "secret_scan_receipt": scan_receipt}),
        )?);
        Ok(Change {
            value: true,
            events,
        })
    }
}

fn admit_analysis_split_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject: &AnalysisSubject,
    verdict_id: &str,
    body: core::api::TaskPlanBody,
    now: i64,
) -> Result<String> {
    let source_attempt_id = db!(tx.query_row(
        "SELECT executor_attempt_id FROM task_analysis_subjects
         WHERE packet_digest=?1 AND analyst_attempt_id=?2 AND closed_at IS NULL",
        params![subject.packet_digest, scope.attempt_id],
        |row| row.get(0),
    ));
    let request = TaskPlanRequest {
        id: Ulid::generate().to_string(),
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        attempt_id: scope.attempt_id.clone(),
        full_next_child_set: body,
    };
    request.validate()?;
    let receipt = admit_task_plan_tx(
        tx,
        &request,
        &format!("analysis:{}", scope.attempt_id),
        Some(AnalysisSplitPlan {
            verdict_id: verdict_id.to_owned(),
            subject: subject.clone(),
            source_attempt_id,
            approval: None,
        }),
        now,
    )?;
    Ok(receipt.plan_pending_id)
}

pub(super) fn record_analyst_exit_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    now: i64,
) -> Result<Option<Event>> {
    let Some(analyst) = state.current_attempt.as_ref().filter(|a| {
        a.role == AttemptRole::Analyst
            && a.authorized_rev == state.rev
            && (a.status == AttemptStatus::Stopped
                || (a.status == AttemptStatus::Lost
                    && a.native_work == NativeWorkEvidence::ConfirmedAbsent))
    }) else {
        return Ok(None);
    };
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("analysis")
        || super::super::tasks::task_infra_custody_open_on(tx, &state.task_id)?
    {
        return Ok(None);
    }
    let assigned: Option<(String, String)> = db!(tx.query_row(
        "UPDATE task_analysis_subjects SET analyst_attempt_id=NULL WHERE task_id=?1 AND rev=?2 AND gen=?3
           AND analyst_attempt_id=?4 AND verdict IS NULL AND closed_at IS NULL RETURNING executor_attempt_id,packet_digest",
        params![state.task_id,state.rev,state.r#gen,analyst.id], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional());
    let Some((author, packet)) = assigned else {
        return Ok(None);
    };
    tasks::restore_analysis_author_tx(tx, &state.task_id, &analyst.id, &author)?;
    if super::super::provider_holds::task_route_hold_on(tx, &analyst.route_binding, None)?.is_some()
    {
        return Ok(None);
    }
    if let Some(stop) = detector::repeated_analyst_omission_on(
        tx,
        &state.task_id,
        state.rev,
        state.r#gen,
        &analyst.id,
        &packet,
    )? {
        let mut reason = intents::task_intent_reason_on(tx, &stop)?;
        reason.analysis_packet_digest = Some(packet.clone());
        reason.analysis_repair_pending = Some(true);
        intents::write_task_intent_reason_tx(tx, &stop, &reason)?;
        super::super::tasks::write_task_infra_retry_tx(tx, &state.task_id, None)?;
        super::super::tasks::sync_task_wait_tx(tx, &state.task_id, Some("analysis"), now)?;
        return Ok(Some(insert_task_event(
            tx,
            now,
            "task.analyst_repair_required",
            &state.task_id,
            json!({"task_id":state.task_id,"attempt_id":analyst.id,"packet_digest":packet,"stop_id":stop}),
        )?));
    }
    super::infra::retain_aux_failure_tx(tx, analyst, tasks::InfraRetryKind::Analysis, now)?;
    tasks::sync_task_wait_tx(tx, &state.task_id, Some("analysis"), now)?;
    Ok(Some(insert_task_event(
        tx,
        now,
        "task.analyst_failed",
        &state.task_id,
        json!({"task_id":state.task_id,"attempt_id":analyst.id}),
    )?))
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
    if *submitted != analysis_verdict_subject(&subject) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Verdict subject differs from the current analysis packet",
        ));
    }
    Ok(subject)
}

fn analysis_verdict_subject(subject: &AnalysisSubject) -> TaskVerdictSubject {
    TaskVerdictSubject::Analysis {
        task_id: subject.task_id.clone(),
        rev: subject.rev,
        r#gen: subject.r#gen,
        held_reason: subject.held_reason.clone(),
        packet_digest: subject.packet_digest.clone(),
    }
}

fn task_verdict_workflow(conn: &Connection, task: &str) -> Result<WorkflowDefinition> {
    let rev: i64 = db!(conn.query_row(
        "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    ));
    definitions::workflow_at_revision(conn, rev)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task workflow is missing",
        )
    })
}

pub(super) fn replacement_proposal_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<(String, String)>> {
    Ok(db!(conn.query_row(
        "SELECT json_extract(s.verdict,'$.request.id'),s.executor_attempt_id FROM task_analysis_subjects s
         JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen AND t.current_attempt_id=s.analyst_attempt_id
         JOIN task_attempts a ON a.attempt_id=s.analyst_attempt_id AND a.status='stopped'
         WHERE s.task_id=?1 AND s.closed_at IS NULL AND t.held_reason IN ('gate:replace_executor','analysis')
           AND json_extract(s.verdict,'$.gate')='replace_executor'",
        [task], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()))
}

/// A prior release could close an automatic replacement verdict and publish
/// Ready before reserving the next Attempt. The closed subject and the
/// current stopped analyst retain the outcome after event retention.
pub(super) fn recover_legacy_replacement_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    now: i64,
) -> Result<Option<Event>> {
    if task.status != TaskStatus::Ready
        || task.mode != core::api::TaskMode::Direct
        || task.r#gen == 0
    {
        return Ok(None);
    }
    let pending: Option<(String, String)> = db!(tx.query_row(
        "SELECT s.packet_digest,s.verdict FROM task_analysis_subjects s
         JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen
           AND t.current_attempt_id=s.analyst_attempt_id
         JOIN task_attempts a ON a.attempt_id=s.analyst_attempt_id AND a.role='analyst' AND a.status='stopped'
         WHERE s.task_id=?1 AND s.rev=?2 AND s.gen=?3 AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.gate') IS NULL
           AND json_extract(s.verdict,'$.request.verdict') IN ('replace','restart_clean')",
        params![task.task_id, task.rev, task.r#gen],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional());
    let Some((packet, raw)) = pending else {
        return Ok(None);
    };
    let verdict: RecordedVerdict = runtime::decode_runtime_json(&raw)?;
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    let scope = CommandScope {
        op_id: format!("verdict-stop-{}", verdict.request.id),
        task: task.task_id.clone(),
        rev: task.rev,
        r#gen: task.r#gen,
        attempt_id: verdict.author_attempt_id,
    };
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET closed_at=NULL WHERE packet_digest=?1",
        [&packet],
    ));
    state.status = TaskStatus::Held;
    hold_analysis_replacement_tx(tx, &mut state, &packet, now)?;
    insert_task_event(
        tx,
        now,
        "task.verdict_gate",
        &scope.task,
        json!({
            "scope": scope, "gate": "replace_executor", "verdict_id": verdict.request.id,
            "subject": verdict.request.subject,
        }),
    )
    .map(Some)
}

pub(super) fn apply_replacement_proposal_tx(
    tx: &Transaction<'_>,
    task: &str,
    verdict_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let mut state = load_task_execution_state_on(tx, task)?;
    let pending: Option<(String, String)> = db!(tx
        .query_row(
            "SELECT packet_digest,verdict FROM task_analysis_subjects
         WHERE task_id=?1 AND rev=?2 AND gen=?3 AND closed_at IS NULL
           AND json_extract(verdict,'$.request.id')=?4",
            params![state.task_id, state.rev, state.r#gen, verdict_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let Some((packet, raw)) = pending else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Replacement verdict is no longer pending",
        ));
    };
    let mut verdict: RecordedVerdict = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored replacement verdict is invalid",
        )
    })?;
    let analyst = state
        .current_attempt
        .as_ref()
        .filter(|attempt| {
            attempt.role == AttemptRole::Analyst
                && attempt.status == AttemptStatus::Stopped
                && attempt.id == verdict.author_attempt_id
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleSubject,
                "Replacement requires the drained verdict author",
            )
        })?;
    if verdict.gate.as_deref() != Some("replace_executor")
        || !matches!(
            verdict.request.verdict,
            TaskVerdictDecision::Replace | TaskVerdictDecision::RestartClean
        )
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Replacement verdict changed",
        ));
    }
    let scope = CommandScope {
        op_id: format!("verdict-stop-{verdict_id}"),
        task: state.task_id.clone(),
        rev: state.rev,
        r#gen: state.r#gen,
        attempt_id: analyst.id.clone(),
    };
    verdict.gate = None;
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET verdict=?2 WHERE packet_digest=?1 AND closed_at IS NULL",
        params![packet, encode_json(&verdict)?],
    ));
    state.held_reason = Some("analysis".to_owned());
    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
    // The replacement admission has already approved this proposal. Apply it
    // directly rather than treating the now-cleared Gate as a legacy verdict.
    let proposal = analysis_proposal_on(tx, &scope)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "Replacement verdict is no longer pending",
        )
    })?;
    let events = apply_analysis_proposal_tx(tx, &state, &scope, proposal, now)?;
    if load_task_execution_state_on(tx, &scope.task)?.status != TaskStatus::Ready {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The approved replacement did not reach claim admission",
        ));
    }
    Ok(events)
}

pub(super) fn resolve_analysis_stop_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    let mut state = load_task_execution_state_on(tx, &scope.task)?;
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
    let Some(proposal) = analysis_proposal_on(tx, scope)? else {
        return Ok(Vec::new());
    };
    if proposal.verdict.gate.is_some() {
        return Ok(Vec::new());
    }
    if is_replacement(proposal.verdict.request.verdict)
        && task_summary(tx, &scope.task)?.mode == core::api::TaskMode::Direct
    {
        // A previous release could commit an ungated verdict before its stop settled.
        hold_analysis_replacement_tx(tx, &mut state, &proposal.packet, now)?;
        return Ok(Vec::new());
    }
    apply_analysis_proposal_tx(tx, &state, scope, proposal, now)
}

struct AnalysisProposal {
    packet: String,
    executor_id: String,
    verdict: RecordedVerdict,
}

fn analysis_proposal_on(tx: &Connection, scope: &CommandScope) -> Result<Option<AnalysisProposal>> {
    let row: Option<(String, String, String, String)> = db!(tx.query_row(
        "SELECT packet_digest,executor_attempt_id,subject,verdict FROM task_analysis_subjects
         WHERE task_id=?1 AND rev=?2 AND gen=?3 AND analyst_attempt_id=?4 AND closed_at IS NULL AND verdict IS NOT NULL",
        params![scope.task,scope.rev,scope.r#gen,scope.attempt_id],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
    ).optional());
    let Some((packet, executor_id, subject, raw)) = row else {
        return Ok(None);
    };
    let verdict: RecordedVerdict = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored analysis verdict is invalid",
        )
    })?;
    if verdict.request.subject != analysis_verdict_subject(&decode_analysis_subject(&subject)?) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "The recorded verdict does not match the retained AnalysisSubject",
        ));
    }
    Ok(Some(AnalysisProposal {
        packet,
        executor_id,
        verdict,
    }))
}

pub(crate) fn analysis_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    let facts: Option<(String, i64, i64, i64, i64)> = db!(conn.query_row(
        "SELECT s.verdict,t.rev,t.gen,COALESCE(t.workflow_rev,t.creation_workflow_rev),COALESCE(t.policy_rev,0)
         FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
           AND s.analyst_attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND t.status='held' AND t.held_reason='gate:analysis_verdict'
           AND s.closed_at IS NULL AND json_extract(s.verdict,'$.gate')='analysis_verdict'",
        [task], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).optional());
    let Some((raw, rev, r#gen, workflow_rev, policy_rev)) = facts else {
        return Ok(None);
    };
    let verdict: RecordedVerdict = runtime::decode_runtime_json(&raw)?;
    let plan = split_plan_for_verdict_on(conn, task, &verdict)?;
    Ok(Some(TaskGateView {
        id: verdict.request.id.clone(),
        task_id: task.to_owned(),
        rev,
        r#gen,
        workflow_rev,
        policy_rev,
        subject: TaskGateSubject::AnalysisVerdict {
            subject: verdict.request.subject,
            verdict_id: verdict.request.id,
            verdict: verdict.request.verdict,
            analyst_attempt_id: verdict.author_attempt_id,
            plan_pending_id: verdict.plan_pending_id,
            split_plan: plan.map(|(_, admission)| admission.request.full_next_child_set),
            edit: verdict.edit,
        },
        state: TaskGateState::Open,
    }))
}

pub(crate) fn apply_analysis_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    subject: &TaskVerdictSubject,
    verdict_id: &str,
    analyst_attempt_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &request.task_id;
    let mut state = load_task_execution_state_on(tx, task)?;
    let stale = || {
        Error::new(
            ErrorCode::StaleSubject,
            "Analysis Gate no longer refers to the current proposal",
        )
    };
    let TaskVerdictSubject::Analysis { packet_digest, .. } = subject else {
        return Err(stale());
    };
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("gate:analysis_verdict")
        || subject.coordinates() != (task.as_str(), state.rev, state.r#gen)
    {
        return Err(stale());
    }
    let analyst = state
        .current_attempt
        .as_ref()
        .filter(|attempt| attempt.id == analyst_attempt_id && attempt.role == AttemptRole::Analyst)
        .ok_or_else(stale)?;
    if super::super::tasks::task_infra_custody_open_on(tx, task)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "Analyst custody is still settling. Swarm will retry its readback. Keep the Gate id and retry the decision after custody settles.",
        ));
    }
    let scope = CommandScope {
        op_id: format!("verdict-stop-{verdict_id}"),
        task: task.clone(),
        rev: state.rev,
        r#gen: state.r#gen,
        attempt_id: analyst.id.clone(),
    };
    let proposal = analysis_proposal_on(tx, &scope)?.ok_or_else(stale)?;
    if analyst.status != AttemptStatus::Stopped
        || !stop_proved_on(tx, analyst)?
        || proposal.packet != *packet_digest
        || proposal.verdict.request.id != verdict_id
        || proposal.verdict.request.subject != *subject
        || proposal.verdict.author_attempt_id != analyst_attempt_id
        || proposal.verdict.gate.as_deref() != Some("analysis_verdict")
    {
        return Err(stale());
    }
    state.held_reason = Some("analysis".to_owned());
    if request.reject.is_some() {
        let mut events = Vec::new();
        if let Some((parent, mut plan)) = split_plan_for_verdict_on(tx, task, &proposal.verdict)? {
            plan.receipt.status = TaskPlanStatus::Rejected;
            plan.receipt.reason = request.reject.clone();
            events.push(super::super::tasks::settle_task_plan_admission_tx(
                tx,
                &parent,
                &plan.request.id,
                &plan,
                &plan.receipt,
                now,
            )?);
        }
        reopen_analysis_tx(tx, &state, &proposal, now)?;
        return Ok(events);
    }
    if proposal.verdict.request.verdict == TaskVerdictDecision::Split {
        return approve_analysis_split_tx(
            tx,
            &state,
            &scope,
            &proposal.verdict,
            AnalysisSplitApproval::Owner(request.id.clone()),
            now,
        );
    }
    if is_replacement(proposal.verdict.request.verdict)
        && (super::super::tasks::task_summary(tx, task)?.mode == core::api::TaskMode::Direct
            || task_verdict_workflow(tx, task)?.gate.replace_executor == "owner")
    {
        hold_analysis_replacement_tx(tx, &mut state, &proposal.packet, now)?;
        return Ok(Vec::new());
    }
    apply_analysis_proposal_tx(tx, &state, &scope, proposal, now)
}

fn hold_analysis_replacement_tx(
    tx: &Transaction<'_>,
    state: &mut TaskExecutionState,
    packet: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET verdict=json_set(verdict,'$.gate','replace_executor')
         WHERE packet_digest=?1 AND closed_at IS NULL",
        [packet],
    ));
    state.held_reason = Some("gate:replace_executor".to_owned());
    super::super::tasks::apply_task_execution_state_tx(tx, state, now)
}

fn split_plan_for_verdict_on(
    conn: &Connection,
    task: &str,
    verdict: &RecordedVerdict,
) -> Result<Option<(core::api::TaskSummary, TaskPlanAdmission)>> {
    let Some(plan_id) = verdict.plan_pending_id.as_deref() else {
        return Ok(None);
    };
    let Some((parent, plan)) = pending_task_plan_on(conn, task)? else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The split plan is no longer pending",
        ));
    };
    if plan.request.id != plan_id
        || plan.request.attempt_id != verdict.author_attempt_id
        || !plan.analysis.as_ref().is_some_and(|analysis| {
            analysis.verdict_id == verdict.request.id
                && analysis_verdict_subject(&analysis.subject) == verdict.request.subject
        })
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The pending split plan does not match the analysis verdict",
        ));
    }
    Ok(Some((parent, plan)))
}

fn approve_analysis_split_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    scope: &CommandScope,
    verdict: &RecordedVerdict,
    approval: AnalysisSplitApproval,
    now: i64,
) -> Result<Vec<Event>> {
    let Some((_, mut plan)) = split_plan_for_verdict_on(tx, &scope.task, verdict)? else {
        return Err(Error::new(
            ErrorCode::Conflict,
            "This split proposal has no retained child plan",
        ));
    };
    let analysis = plan.analysis.as_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Split plan has no AnalysisSubject",
        )
    })?;
    if analysis.approval.is_some() {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The split plan already has a decision",
        ));
    }
    analysis.approval = Some(approval);
    super::super::tasks::write_task_plan_receipt_tx(tx, &scope.task, &plan.request.id, &plan)?;
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::AnalysisResolved {
            scope: scope.clone(),
            cancelled: false,
            aggregate: true,
            resume: None,
        },
    )?;
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    events.push(insert_task_event(
        tx, now, "task.plan_approved", &scope.task, json!({"task_id":scope.task,"scope":scope,"verdict_id":verdict.request.id,"plan_pending_id":plan.request.id}),
    )?);
    Ok(events)
}

fn reopen_analysis_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    proposal: &AnalysisProposal,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET analyst_attempt_id=NULL,verdict=NULL
         WHERE packet_digest=?1 AND analyst_attempt_id=?2 AND closed_at IS NULL",
        params![proposal.packet, proposal.verdict.author_attempt_id],
    ));
    super::super::tasks::apply_task_execution_state_tx(tx, state, now)?;
    super::super::tasks::restore_analysis_author_tx(
        tx,
        &state.task_id,
        &proposal.verdict.author_attempt_id,
        &proposal.executor_id,
    )
}

pub(super) fn split_plan_drained_on(
    conn: &Connection,
    request: &TaskPlanRequest,
    split: &AnalysisSplitPlan,
) -> Result<bool> {
    let stop = format!("verdict-stop-{}", split.verdict_id);
    let approved = match &split.approval {
        Some(AnalysisSplitApproval::Auto) => true,
        Some(AnalysisSplitApproval::Owner(id)) => db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_admissions
               WHERE id=?1 AND task_id=?2
                 AND (principal='owner' OR substr(principal,1,14)='remote_access:')
                 AND method='task.gate.decide')",
            params![id, request.task_id],
            |row| row.get(0),
        )),
        None => false,
    };
    if !approved || !task_plan_author_drained_on(conn, request, &stop, "analyst")? {
        return Ok(false);
    }
    let scope = CommandScope {
        op_id: stop,
        task: request.task_id.clone(),
        rev: request.rev,
        r#gen: request.r#gen,
        attempt_id: request.attempt_id.clone(),
    };
    let proposal = analysis_proposal_on(conn, &scope)?;
    if proposal.is_none_or(|proposal| {
        proposal.executor_id != split.source_attempt_id
            || proposal.verdict.request.id != split.verdict_id
            || proposal.verdict.request.verdict != TaskVerdictDecision::Split
            || proposal.verdict.plan_pending_id.as_ref() != Some(&request.id)
            || proposal.verdict.request.subject != analysis_verdict_subject(&split.subject)
            || !match &split.approval {
                Some(AnalysisSplitApproval::Auto) => proposal.verdict.gate.is_none(),
                Some(AnalysisSplitApproval::Owner(id)) => {
                    proposal.verdict.gate.as_deref() == Some("analysis_verdict")
                        && validate_ulid(id).is_ok()
                }
                None => false,
            }
    }) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The approved split no longer matches the AnalysisSubject",
        ));
    }
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM task_attempts a JOIN task_custody_with_workspace c
              ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
            WHERE a.task_id=?1 AND a.attempt_id=?2 AND a.role IN ('executor','reviewer')
              AND a.status IN ('parked','stopped')
              AND c.stop_proof_json IS NOT NULL
              AND c.workspace_state IN ('not_reserved','ready','removed')
              AND (a.native_work='confirmed_absent' OR (a.native_work='observed' AND EXISTS(
                SELECT 1 FROM task_runtime_intents accounted WHERE accounted.task_id=a.task_id
                 AND accounted.gen=a.gen AND accounted.attempt_id=a.attempt_id
                 AND accounted.budget_terminal_seq IS NOT NULL
              )))
        ) AND NOT EXISTS(
            SELECT 1 FROM task_attempts a WHERE a.task_id=?1 AND (
                a.status IN ('starting','running','stopping')
                OR (a.status='lost' AND a.native_work<>'confirmed_absent'))
        ) AND NOT EXISTS(
            SELECT 1 FROM task_runtime_intents i WHERE i.task_id=?1 AND (
                i.state IN ('sending','unknown')
                OR (i.state='planned' AND i.kind IN ('start','resume','stop')))
        )",
        params![request.task_id, split.source_attempt_id],
        |row| row.get(0),
    )))
}

pub(super) fn finish_split_plan_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    split: &AnalysisSplitPlan,
    receipt: &TaskPlanResponse,
    now: i64,
) -> Result<()> {
    match receipt.status {
        TaskPlanStatus::AppliedRevision | TaskPlanStatus::Superseded => {
            db!(tx.execute(
                "UPDATE task_analysis_subjects SET closed_at=?1
                 WHERE packet_digest=?2 AND analyst_attempt_id=?3
                   AND json_extract(verdict,'$.plan_pending_id')=?4 AND closed_at IS NULL",
                params![
                    now,
                    split.subject.packet_digest,
                    request.attempt_id,
                    request.id
                ],
            ));
        }
        TaskPlanStatus::Rejected => {
            let scope = CommandScope {
                op_id: format!("verdict-stop-{}", split.verdict_id),
                task: request.task_id.clone(),
                rev: request.rev,
                r#gen: request.r#gen,
                attempt_id: request.attempt_id.clone(),
            };
            let proposal = analysis_proposal_on(tx, &scope)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Rejected split lost its AnalysisSubject",
                )
            })?;
            let mut state = load_task_execution_state_on(tx, &scope.task)?;
            state.held_reason = Some("analysis".to_owned());
            reopen_analysis_tx(tx, &state, &proposal, now)?;
        }
        TaskPlanStatus::AcceptedPending => {}
    }
    Ok(())
}

fn is_replacement(decision: TaskVerdictDecision) -> bool {
    matches!(
        decision,
        TaskVerdictDecision::Replace | TaskVerdictDecision::RestartClean
    )
}

fn edited_definition_on(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    edit: &TaskAnalysisEdit,
) -> Result<TaskDefinition> {
    let (_, mut definition) = tasks::task_definition_on(tx, &scope.task)?;
    definition.source_request.clone_from(&edit.source_request);
    definition.goal.clone_from(&edit.goal);
    definition.criteria.clone_from(&edit.criteria);
    Ok(definition)
}

fn apply_analysis_proposal_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    scope: &CommandScope,
    proposal: AnalysisProposal,
    now: i64,
) -> Result<Vec<Event>> {
    let AnalysisProposal {
        packet,
        executor_id,
        verdict,
    } = proposal;
    let analyst = state
        .current_attempt
        .as_ref()
        .filter(|attempt| {
            attempt.role == AttemptRole::Analyst
                && attempt.status == AttemptStatus::Stopped
                && scope.validate_for(attempt).is_ok()
                && Some(verdict.independence) == attempt.independence
        })
        .ok_or_else(|| Error::new(ErrorCode::StaleSubject, "The analyst assignment changed"))?;
    if !stop_proved_on(tx, analyst)?
        || verdict.request.kind != TaskVerdictKind::Analysis
        || verdict.request.subject.coordinates() != (scope.task.as_str(), scope.rev, scope.r#gen)
        || !matches!(&verdict.request.subject,
            TaskVerdictSubject::Analysis { packet_digest, .. } if packet_digest == &packet)
        || verdict.author_attempt_id != scope.attempt_id
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The recorded verdict does not match the current analysis assignment",
        ));
    }
    if verdict.request.verdict == TaskVerdictDecision::Split {
        return approve_analysis_split_tx(
            tx,
            state,
            scope,
            &verdict,
            AnalysisSplitApproval::Auto,
            now,
        );
    }
    if let (TaskVerdictDecision::Edit, Some(proposed)) =
        (verdict.request.verdict, verdict.edit.as_ref())
    {
        // The authenticated proposal was secret-checked before recording.
        // Owner gate replay must reproduce the same edit event and control hash.
        let digest = canonical::digest(&json!(["task.edit", verdict.request.id]))?;
        let mut entropy = [0; 16];
        entropy[6..].copy_from_slice(&digest[..10]);
        let principal = format!("attempt:{}:{}", analyst.id, scope.rev);
        let edit = TaskEditRequest {
            id: Ulid::from_parts(now as u64, u128::from_be_bytes(entropy)).to_string(),
            task_id: scope.task.clone(),
            expected_rev: scope.rev,
            definition: edited_definition_on(tx, scope, proposed)?,
            field_intent: None,
        };
        let policy = core::SecretPolicy::default();
        let admission =
            TaskAdmission::prepare(&principal, &edit.id, "task.edit", &edit, &policy, now)?;
        let change = Store::commit_task_edit_tx(
            tx,
            admission,
            &principal,
            &edit,
            (Ok(()), None),
            None,
            now,
        )?;
        return analysis_resolved_tx(
            tx,
            scope,
            &verdict.request.id,
            change.value.status,
            change.events,
            now,
        );
    }
    let aggregate: bool = db!(tx.query_row(
        "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
        params![scope.task, scope.rev, scope.r#gen],
        |row| row.get(0),
    ));
    // Only legacy Edit receipts without a proposal reach this continuation.
    let resume = if !aggregate
        && matches!(
            verdict.request.verdict,
            TaskVerdictDecision::Continue
                | TaskVerdictDecision::Edit
                | TaskVerdictDecision::MarkHard
        ) {
        analysis_resume_on(tx, scope, &executor_id, &verdict)?
    } else {
        None
    };
    if !aggregate && verdict.request.verdict == TaskVerdictDecision::MarkHard {
        super::super::tasks::mark_task_hard_tx(tx, scope)?;
    }
    let transition = if aggregate && verdict.request.verdict == TaskVerdictDecision::Cancel {
        reduce_task_execution(
            state,
            &TaskExecutionEvent::AnalysisResolved {
                scope: scope.clone(),
                cancelled: true,
                aggregate: true,
                resume: None,
            },
        )?
    } else if aggregate {
        reduce_task_execution(
            state,
            &TaskExecutionEvent::AggregateAnalysisResolved {
                scope: scope.clone(),
            },
        )?
    } else {
        let cancelled = verdict.request.verdict == TaskVerdictDecision::Cancel;
        reduce_task_execution(
            state,
            &TaskExecutionEvent::AnalysisResolved {
                scope: scope.clone(),
                cancelled,
                aggregate: false,
                resume,
            },
        )?
    };
    let restart_clean = !aggregate && verdict.request.verdict == TaskVerdictDecision::RestartClean;
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET closed_at=?2,
             verdict=CASE WHEN ?3 THEN json_set(verdict,'$.restart_clean_applied',json('true')) ELSE verdict END
         WHERE packet_digest=?1 AND closed_at IS NULL",
        params![packet, now, restart_clean],
    ));
    let events = persist_task_result_transition_tx(tx, &transition, now)?;
    analysis_resolved_tx(
        tx,
        scope,
        &verdict.request.id,
        transition.state.status,
        events,
        now,
    )
}

fn analysis_resolved_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    verdict_id: &str,
    status: TaskStatus,
    mut events: Vec<Event>,
    now: i64,
) -> Result<Vec<Event>> {
    events.push(insert_task_event(
        tx,
        now,
        "task.analysis_resolved",
        &scope.task,
        json!({"scope":scope,"verdict_id":verdict_id,"status":status}),
    )?);
    Ok(events)
}

pub(super) fn restart_clean_applied_on(
    conn: &Connection,
    replacement: &CommandScope,
    source_generation: i64,
) -> Result<bool> {
    // A submitted verdict can also be closed by edit or cancellation. Only
    // the analysis transition that committed Ready can supersede the handoff.
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen>=?2 AND s.gen<?3 AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
           AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS(
             SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
               AND json_extract(e.data,'$.scope.task')=s.task_id
               AND json_extract(e.data,'$.scope.gen')=s.gen
               AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
               AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
               AND json_extract(e.data,'$.status')='ready')))",
        params![replacement.task, source_generation, replacement.r#gen],
        |row| row.get(0),
    )))
}

fn analysis_resume_on(
    tx: &Transaction<'_>,
    analyst: &CommandScope,
    executor_id: &str,
    verdict: &RecordedVerdict,
) -> Result<Option<(TaskAttempt, core::TaskCheckContinuation)>> {
    let raw: Option<String> = db!(tx.query_row(
        "SELECT i.scope_json FROM task_runtime_intents i
         JOIN task_custody_with_workspace c ON c.attempt_id=i.attempt_id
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

pub(super) fn supersede_task_analysis_tx(
    tx: &Transaction<'_>,
    task: &str,
    previous_rev: i64,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_analysis_subjects SET closed_at=?3
         WHERE task_id=?1 AND rev<=?2 AND closed_at IS NULL",
        params![task, previous_rev, now],
    ));
    Ok(())
}

pub(crate) fn enter_task_analysis_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop: &Event,
    now: i64,
) -> Result<Vec<Event>> {
    enter_task_analysis_packet_tx(tx, scope, stop, None, now)
}

pub(super) fn enter_manager_omission_analysis_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop: &Event,
    previous_stop_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    enter_task_analysis_packet_tx(tx, scope, stop, Some(previous_stop_id), now)
}

fn enter_task_analysis_packet_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop: &Event,
    previous_manager_stop: Option<&str>,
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
    super::super::tasks::write_task_infra_retry_tx(tx, &scope.task, None)?;
    let mut evidence = json!({"stop":stop.data, "stop_seq":stop.seq});
    if let Some(previous) = previous_manager_stop {
        evidence["previous_manager_stop"] = json!(previous);
    }
    if state
        .current_attempt
        .as_ref()
        .is_some_and(|attempt| attempt.role == AttemptRole::Reviewer)
    {
        evidence["reviewed_result"] = json!(super::super::tasks::task_result_on(tx, &scope.task)?);
    }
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
    let held_reason =
        if state.status == TaskStatus::Held && state.held_reason.as_deref() == Some("analysis") {
            state.held_reason.clone()
        } else {
            let event = if previous_manager_stop.is_some() {
                TaskExecutionEvent::ManagerOmissionRepeated {
                    scope: scope.clone(),
                }
            } else {
                TaskExecutionEvent::EnterAnalysis {
                    scope: scope.clone(),
                    stop_op_id: format!("detector-park-{}", stop.seq),
                }
            };
            let transition = reduce_task_execution(&state, &event)?;
            events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
            transition.state.held_reason
        };
    events.push(insert_task_event(
        tx,
        now,
        "task.analysis_requested",
        &scope.task,
        json!({"scope":scope,"subject":subject,"held_reason":held_reason}),
    )?);
    Ok(events)
}

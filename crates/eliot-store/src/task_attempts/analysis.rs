//! Atomic admission of an independent analyst Attempt.

use super::*;
use eliot_core::api::{
    SecretScanKey, TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView,
    TaskReportScope, TaskResult, TaskVerdictDecision, TaskVerdictKind, TaskVerdictRequest,
    TaskVerdictSubject,
};
use eliot_core::{
    AnalysisSubject, AttemptRole, AttemptStatus, CommandScope, NativeWorkEvidence,
    RouteIndependence, TaskAttempt, TaskExecutionEvent,
    api::{RouteQualificationBinding, TaskStatus, WorkflowDefinition},
};

#[derive(Serialize, Deserialize)]
struct RecordedVerdict {
    request: TaskVerdictRequest,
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

const REVIEW_ASSIGNMENT: &str = "task.review.assign";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAnalysisRoute {
    pub binding: AcceptedRouteBinding,
    pub qualification: RouteQualificationBinding,
    pub independence: RouteIndependence,
}

fn sync_analysis_route_wait_tx(
    tx: &Transaction<'_>,
    packet: &str,
    wait: Option<&core::api::OwnerWait>,
    now: i64,
) -> Result<()> {
    super::super::coordination::sync_owner_wait_tx(
        tx,
        &format!("task-analysis-route:{packet}"),
        wait,
        now,
    )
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
        request.validate()?;
        let principal = format!("attempt:{}:{}", scope.attempt_id, scope.rev);
        let digest = canonical::digest(&json!({"scope":scope,"request":request}))?;
        self.task_write(|tx| {
            if let Some(receipt) = replay(tx,&request.id,&principal,"task.verdict",&digest)? {
                let value = match receipt {
                    VerdictReceipt::Recorded { response, .. } | VerdictReceipt::Legacy(response) => response,
                };
                return Ok(Change {value,events:Vec::new()});
            }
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
            ensure_no_digest_id(tx,&request.id,"Verdict id belongs to a completion digest")?;
            validate_id_age(&request.id,now)?;
            let aggregate: bool = db!(tx.query_row(
                "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![scope.task, scope.rev, scope.r#gen],
                |row| row.get(0),
            ));
            let (transition, verdict, subject) = match request.kind {
                TaskVerdictKind::Analysis => {
                    if now >= attempt.deadline_ms {
                        return Err(Error::new(ErrorCode::StaleSubject, "Analyst assignment has expired"));
                    }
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
                    let plan_pending_id = retained.split_plan.take()
                        .map(|body| admit_analysis_split_tx(tx, scope, &subject, &request.id, body, now))
                        .transpose()?;
                    (transition,RecordedVerdict {request:retained,author_attempt_id:scope.attempt_id.clone(),independence,gate,plan_pending_id,owner_approval:None},Some(subject))
                }
                TaskVerdictKind::Review => {
                    if now >= attempt.deadline_ms {
                        return Err(Error::new(ErrorCode::StaleSubject, "Reviewer assignment has expired"));
                    }
                    let review = require_assigned_review_input(tx, &state, scope)?;
                    if review.subject != request.subject || review.author.attempt_id == attempt.id {
                        return Err(Error::new(ErrorCode::StaleSubject, "Verdict subject differs from the assigned review result"));
                    }
                    let workflow = task_verdict_workflow(tx, &scope.task)?;
                    if aggregate {
                        if !matches!(review.subject, TaskVerdictSubject::Report { .. }) {
                            return Err(Error::new(ErrorCode::StaleSubject, "Aggregate review requires its frozen report"));
                        }
                        if workflow.review.independence == "require" && independence == RouteIndependence::SameModel {
                            return Err(Error::new(ErrorCode::NotAllowed, "Aggregate review requires an independent route"));
                        }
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
                    (transition,RecordedVerdict {request:request.clone(),author_attempt_id:scope.attempt_id.clone(),independence,gate,plan_pending_id:None,owner_approval:None},None)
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
            let recorded = insert_daemon_event(tx,now,"task.verdict_recorded","task",None,None,
                json!({"scope":scope,"verdict":verdict}))?;
            events.push(recorded.clone());
            if aggregate && request.kind == TaskVerdictKind::Review {
                super::super::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task-review-route:{}", scope.task),
                    None,
                    now,
                )?;
                if transition.state.held_reason.as_deref() == Some("analysis") {
                    events.extend(enter_task_analysis_tx(tx, scope, &recorded, now)?);
                }
            }
            if transition.state.status == TaskStatus::Queued {
                super::super::tasks::record_task_queue_ticket_tx(tx, &scope.task, recorded.seq)?;
            }
            if request.verdict == TaskVerdictDecision::Accept && verdict.gate.is_none() {
                events.push(insert_daemon_event(tx,now,"task.review_accepted","task",None,None,
                    json!({"scope":scope,"verdict_id":request.id,"subject":request.subject,"decided_by":"auto"}))?);
            }
            if transition.state.status == TaskStatus::Done {
                events.push(insert_daemon_event(tx,now,"task.done","task",None,None,
                    json!({"scope":scope,"verdict_id":request.id,"subject":request.subject}))?);
            }
            if let Some(gate) = verdict.gate.as_deref() {
                events.push(insert_daemon_event(tx,now,"task.verdict_gate","task",None,None,
                    json!({"scope":scope,"gate":gate,"verdict_id":request.id,"subject":request.subject}))?);
            }
            let summary = task_summary(tx,&scope.task)?;
            let value = TaskMutationResponse {id:request.id.clone(),task_id:summary.task_id,rev:summary.rev,
                status:summary.status,held_reason:summary.held_reason,plan_ready:summary.plan_ready,edit_disposition:None};
            let receipt = VerdictReceipt::Recorded { response: value.clone(), verdict: Box::new(verdict) };
            insert_task_admission_tx(tx,&request.id,&principal,"task.verdict",&digest,&scope.task,&receipt,now)?;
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
               AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL
               AND COALESCE(json_extract(t.counters,'$.aux_restarts'),0)<3",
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

    pub fn task_review_admission(
        &self,
        task: &str,
    ) -> Result<Option<TaskRoleAdmission<TaskVerdictSubject>>> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, task)?;
        if !review_slot_available(&self.connection, &state)? {
            return Ok(None);
        }
        let review = require_review_input(&self.connection, &state)?;
        let executor = review_author_route(&self.connection, &review.author)?;
        let project_id = task_summary(&self.connection, task)?.project_id;
        let executor_family = analysis_author_family_on(&self.connection, &executor)?;
        Ok(Some(TaskRoleAdmission {
            subject: review.subject,
            project_id,
            executor,
            executor_family,
        }))
    }

    pub fn admit_task_reviewer(
        &mut self,
        scope: &CommandScope,
        subject: &TaskVerdictSubject,
        choices: &[TaskAnalysisRoute],
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if state.rev != scope.rev || state.r#gen != scope.r#gen || !review_slot_available(tx, &state)? {
                return Ok(Vec::new());
            }
            let review = require_review_input(tx, &state)?;
            if review.subject != *subject || review.author.attempt_id == scope.attempt_id {
                return Err(Error::new(ErrorCode::StaleSubject, "Reviewer admission differs from the frozen result"));
            }
            if matches!(subject, TaskVerdictSubject::CodeCandidate { .. }) {
                let clean = match &review.clean_scan_key {
                    Some(key) => super::super::check_runs::clean_secret_scan_receipt_on(tx, key)?.is_some(),
                    None => false,
                };
                if !clean {
                    super::super::tasks::sync_task_wait_tx(tx, &scope.task, Some("review_scan_pending"), now)?;
                    return Ok(Vec::new());
                }
            }
            let author = review_author_route(tx, &review.author)?;
            let Some((independence, mut events)) = admit_independent_attempt_tx(
                tx, &state, &author, choices, scope, AttemptRole::Reviewer, now,
            )? else {
                let workflow = task_verdict_workflow(tx, &scope.task)?;
                let reason = if workflow.review.independence == "require" {
                    "review_independent_route"
                } else {
                    "review_route"
                };
                super::super::tasks::sync_task_wait_tx(tx, &scope.task, Some(reason), now)?;
                return Ok(Vec::new());
            };
            record_review_assignment_tx(tx, scope, subject, now)?;
            if independence == RouteIndependence::SameModel {
                events.push(insert_daemon_event(
                    tx, now, "x.user.notify", "daemon", None, None,
                    json!({
                        "title":"Review assigned to the same model",
                        "message":"A different model is unavailable. Swarm will run the reviewer in a fresh session.",
                        "task_id":scope.task,"attempt_id":scope.attempt_id,"independence":independence,
                    }),
                )?);
            }
            events.push(insert_daemon_event(
                tx, now, "task.review_admitted", "task", None, None,
                json!({"scope":scope,"subject":subject,"independence":independence}),
            )?);
            Ok(events)
        })
    }

    pub fn task_review_packet(
        &self,
        scope: &CommandScope,
    ) -> Result<(TaskVerdictSubject, Option<String>)> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.role != AttemptRole::Reviewer
                || attempt.status != AttemptStatus::Starting
                || scope.validate_for(attempt).is_err()
        }) {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Reviewer assignment is no longer current",
            ));
        }
        let review = require_assigned_review_input(&self.connection, &state, scope)?;
        Ok((review.subject, review.artifact))
    }

    pub fn previous_review_findings(&self, scope: &CommandScope) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        if scope.r#gen <= 1 {
            return Ok(None);
        }
        let row: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT COALESCE(json_extract(receipt,'$.verdict.request.note'),
                             json_extract(receipt,'$.verdict.request.evidence'))
             FROM task_admissions WHERE task_id=?1 AND method='task.verdict'
               AND json_extract(receipt,'$.verdict.request.verdict')='reject'
               AND json_extract(receipt,'$.verdict.request.subject.rev')=?2
               AND json_extract(receipt,'$.verdict.request.subject.gen')=?3
             ORDER BY created_at DESC,id DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen - 1],
                |row| row.get(0),
            )
            .optional());
        Ok(row)
    }
    /// Read the currently active analysis subject and its parked executor.
    pub fn task_analysis_admission(
        &self,
        subject: &AnalysisSubject,
    ) -> Result<Option<TaskAnalysisAdmission>> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &subject.task_id)?;
        analysis_admission_on(&self.connection, &state, subject)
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
            return Ok(Change {
                value: false,
                events: Vec::new(),
            });
        };
        if scan.base != admission.workspace.base_oid
            || admission
                .frozen_range
                .as_ref()
                .is_some_and(|(tree, tip)| &scan.tree != tree || &scan.tip != tip)
        {
            return Ok(Change {
                value: false,
                events: Vec::new(),
            });
        }
        let scope = CommandScope {
            op_id: start_op_id.to_owned(),
            task: subject.task_id.clone(),
            rev: subject.rev,
            r#gen: subject.r#gen,
            attempt_id: attempt_id.to_owned(),
        };
        let Some((independence, mut events)) = admit_independent_attempt_tx(
            tx,
            &state,
            &admission.route.executor,
            choices,
            &scope,
            AttemptRole::Analyst,
            now,
        )?
        else {
            return Ok(Change {
                value: false,
                events: Vec::new(),
            });
        };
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
        if independence == RouteIndependence::SameModel {
            let wait = core::api::OwnerWait {
                reason: "analysis_same_model".to_owned(),
                next_step:
                    "Run the analyst in a fresh session. No different model is currently available."
                        .to_owned(),
                next_at_ms: None,
                owner_action: None,
            };
            sync_analysis_route_wait_tx(tx, &subject.packet_digest, Some(&wait), now)?;
        }
        events.push(super::super::insert_daemon_event(
            tx,
            now,
            "task.analysis_admitted",
            "task",
            None,
            None,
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
    let author: Option<String> = db!(tx.query_row(
        "UPDATE task_analysis_subjects SET analyst_attempt_id=NULL WHERE task_id=?1 AND rev=?2 AND gen=?3
           AND analyst_attempt_id=?4 AND verdict IS NULL AND closed_at IS NULL RETURNING executor_attempt_id",
        params![state.task_id,state.rev,state.r#gen,analyst.id], |row| row.get(0),
    ).optional());
    let Some(author) = author else {
        return Ok(None);
    };
    if super::super::provider_holds::task_route_hold_on(tx, &analyst.route_binding, None)?.is_some()
    {
        super::super::tasks::restore_analysis_author_tx(tx, &state.task_id, &analyst.id, &author)?;
        return Ok(None);
    }
    let restarts = super::super::tasks::record_task_analyst_failure_tx(
        tx,
        &state.task_id,
        &analyst.id,
        &author,
    )?;
    if restarts == 3 {
        super::infra::schedule_local_retry_tx(
            tx,
            &state.task_id,
            state.rev,
            super::super::tasks::InfraRetryKind::Analysis,
            now,
        )?;
        super::super::tasks::sync_task_wait_tx(tx, &state.task_id, Some("analysis"), now)?;
    }
    Ok(Some(insert_daemon_event(
        tx,
        now,
        "task.analyst_failed",
        "task",
        None,
        None,
        json!({"task_id":state.task_id,"attempt_id":analyst.id,"aux_restarts":restarts}),
    )?))
}

fn analysis_admission_on(
    conn: &Connection,
    state: &core::TaskExecutionState,
    subject: &AnalysisSubject,
) -> Result<Option<TaskAnalysisAdmission>> {
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("analysis")
        || state.rev != subject.rev
        || state.r#gen != subject.r#gen
        || super::super::tasks::task_aux_restarts_on(conn, &state.task_id)? >= 3
    {
        return Ok(None);
    }
    let Some(prior) = state.current_attempt.as_ref().filter(|attempt| {
        matches!(
            attempt.role,
            AttemptRole::Executor | AttemptRole::Manager | AttemptRole::Reviewer
        ) && matches!(
            attempt.status,
            AttemptStatus::Parked | AttemptStatus::Stopped
        )
    }) else {
        return Ok(None);
    };
    if prior.status == AttemptStatus::Stopped && !stop_proved_on(conn, prior)? {
        return Ok(None);
    }
    let author: Option<(String, i64, AttemptRole)> =
        db!(conn.query_row(
        "SELECT a.attempt_id,a.gen,a.role FROM task_analysis_subjects s JOIN task_attempts a
             ON a.attempt_id=s.executor_attempt_id AND a.task_id=s.task_id
         WHERE s.task_id=?1 AND s.packet_digest=?2 AND s.rev=?3 AND s.gen=?4
           AND s.analyst_attempt_id IS NULL AND s.closed_at IS NULL
           AND (a.role IN ('executor','manager') OR (a.role='reviewer' AND a.attempt_id=?5))",
        params![subject.task_id,subject.packet_digest,subject.rev,subject.r#gen,prior.id],
        |row| Ok((row.get(0)?,row.get(1)?,read_task_enum_value(&row.get::<_, String>(2)?)?)),
    ).optional());
    let Some((attempt_id, author_gen, source_role)) = author else {
        return Ok(None);
    };
    if prior.role != AttemptRole::Reviewer && prior.id != attempt_id {
        return Ok(None);
    }
    let author = CommandScope {
        op_id: attempt_id.clone(),
        task: subject.task_id.clone(),
        rev: subject.rev,
        r#gen: author_gen,
        attempt_id,
    };
    let executor = if source_role == AttemptRole::Reviewer {
        prior.route_binding.clone()
    } else {
        review_author_route(conn, &author)?
    };
    let executor_family = analysis_author_family_on(conn, &executor)?;
    let workspace = super::super::check_runs::task_scope_workspace_on(conn, &author)?;
    let frozen_range = if prior.role == AttemptRole::Reviewer {
        match super::super::tasks::task_result_on(conn, &subject.task_id)? {
            Some(TaskResult::Change {
                base, tree, commit, ..
            }) if base == workspace.base_oid => Some((tree, commit)),
            Some(TaskResult::NoChange { base_oid, tree, .. }) if base_oid == workspace.base_oid => {
                Some((tree, base_oid))
            }
            Some(TaskResult::Report { .. }) => None,
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Reviewed result does not match the analysis Workspace",
                ));
            }
        }
    } else {
        None
    };
    Ok(Some(TaskAnalysisAdmission {
        route: TaskRoleAdmission {
            subject: subject.clone(),
            project_id: task_summary(conn, &subject.task_id)?.project_id,
            executor,
            executor_family,
        },
        source_scope: author,
        source_role,
        scan_scope: CommandScope {
            op_id: prior.id.clone(),
            task: subject.task_id.clone(),
            rev: subject.rev,
            r#gen: prior.r#gen,
            attempt_id: prior.id.clone(),
        },
        workspace,
        frozen_range,
    }))
}

fn stop_proved_on(conn: &Connection, attempt: &TaskAttempt) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_attempt_custody
           WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND stop_proof_json IS NOT NULL)
         OR EXISTS(SELECT 1 FROM task_remote_runtimes
           WHERE swarm_task_id=?1 AND gen=?2 AND attempt_id=?3
             AND task_id IS NOT NULL AND session_id IS NOT NULL AND terminal_id IS NOT NULL
             AND state_class IN ('terminal_ok','terminal_fail','terminal_cancel'))",
        params![attempt.task, attempt.r#gen, attempt.id],
        |row| row.get(0),
    )))
}

fn admit_independent_attempt_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    author: &AcceptedRouteBinding,
    choices: &[TaskAnalysisRoute],
    scope: &CommandScope,
    role: AttemptRole,
    now: i64,
) -> Result<Option<(RouteIndependence, Vec<Event>)>> {
    scope.validate()?;
    let project_id: String = tx
        .query_row(
            "SELECT project_id FROM tasks WHERE id=?1",
            [&scope.task],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let routes = definitions::routes(tx)?;
    let workflow = task_verdict_workflow(tx, &scope.task)?;
    let author_family = analysis_author_family_on(tx, author)?;
    let mut selected = None;
    let mut candidate_count = 0usize;
    let mut held_count = 0usize;
    let mut held_scope = None;
    for choice in choices {
        if workflow.review.independence == "require"
            && choice.independence == RouteIndependence::SameModel
        {
            continue;
        }
        let Some(route) = routes.definition.as_ref().and_then(|definition| {
            definition
                .route
                .iter()
                .find(|route| route.id == choice.binding.route_id)
        }) else {
            continue;
        };
        if choice.independence
            != RouteIndependence::compare(
                &author.model,
                author_family.as_deref(),
                &route.model,
                &route.family,
            )
        {
            continue;
        }
        candidate_count = candidate_count.saturating_add(1);
        let blocker = super::role_route_admission_blocker_on(
            tx,
            &project_id,
            &choice.binding,
            &choice.qualification,
            Some(scope),
        )?;
        if let Some(blocker) = blocker {
            if blocker.reason == eliot_core::ClaimBlockerReason::Hold {
                held_count = held_count.saturating_add(1);
                if held_scope.is_none() {
                    held_scope = blocker.blocking_ids.first().cloned();
                }
            }
            continue;
        }
        selected = Some(choice);
        break;
    }
    let Some(choice) = selected else {
        if candidate_count > 0
            && candidate_count == held_count
            && let Some(scope) = held_scope
        {
            super::super::provider_holds::activate_task_route_hold_wait_tx(tx, &scope, now)?;
        }
        return Ok(None);
    };
    let ttl = if role == AttemptRole::Reviewer {
        workflow.limits.review_ttl_min
    } else {
        workflow.limits.claim_ttl_min
    };
    let mut deadline_ms = now.saturating_add(
        i64::try_from(ttl)
            .unwrap_or(i64::MAX)
            .saturating_mul(60_000),
    );
    if role == AttemptRole::Reviewer
        && let Some(reservation) = super::super::tasks::rebased_review_deadline(tx, &scope.task)?
        && reservation > now
    {
        deadline_ms = deadline_ms.min(reservation);
    }
    let attempt = TaskAttempt {
        id: scope.attempt_id.clone(),
        task: scope.task.clone(),
        role,
        n: db!(tx.query_row(
            "SELECT COALESCE(MAX(n),0)+1 FROM task_attempts WHERE task_id=?1 AND role=?2",
            params![scope.task, enum_text(role)?],
            |row| row.get(0),
        )),
        r#gen: scope.r#gen,
        authorized_rev: scope.rev,
        route_binding: choice.binding.clone(),
        deadline_ms,
        status: AttemptStatus::Starting,
        native_work: NativeWorkEvidence::NotObserved,
        independence: Some(choice.independence),
    };
    let events = super::admit_auxiliary_attempt_tx(
        tx,
        state,
        attempt,
        &scope.op_id,
        &choice.qualification,
        now,
    )?;
    Ok(Some((choice.independence, events)))
}

fn analysis_author_family_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
) -> Result<Option<String>> {
    Ok(definitions::route_at_binding(conn, binding)?.map(|route| route.family))
}

fn review_slot_available(conn: &Connection, state: &core::TaskExecutionState) -> Result<bool> {
    let Some(current) = state
        .current_attempt
        .as_ref()
        .filter(|_| state.status == TaskStatus::Review)
    else {
        return Ok(false);
    };
    match current.status {
        AttemptStatus::Parked => Ok(true),
        AttemptStatus::Lost => Ok(current.native_work == NativeWorkEvidence::ConfirmedAbsent),
        AttemptStatus::Stopped => stop_proved_on(conn, current),
        _ => Ok(false),
    }
}

fn review_author_route(conn: &Connection, author: &CommandScope) -> Result<AcceptedRouteBinding> {
    let binding: String = conn.query_row(
        "SELECT route_binding_json FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND role IN ('executor','manager')",
        params![author.task, author.r#gen, author.attempt_id],
        |row| row.get(0),
    ).map_err(sql_error!())?;
    serde_json::from_str(&binding).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored review author route is invalid",
        )
    })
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

fn require_review_input(
    conn: &Connection,
    state: &core::TaskExecutionState,
) -> Result<ReviewInput> {
    if state.status != TaskStatus::Review {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task is no longer in review",
        ));
    }
    review_result_on(conn, state)
}

fn review_result_on(conn: &Connection, state: &core::TaskExecutionState) -> Result<ReviewInput> {
    let stale = || Error::new(ErrorCode::StaleSubject, "There is no current review result");
    let result = super::super::tasks::task_result_on(conn, &state.task_id)?.ok_or_else(stale)?;
    let (task_id, rev, r#gen) = (state.task_id.clone(), state.rev, state.r#gen);
    match result {
        TaskResult::Change {
            scope,
            base,
            tree,
            commit,
            check_run_ids,
            secret_scan,
            ..
        } => {
            verify_review_checks(conn, &scope, check_run_ids.as_deref())?;
            let clean_scan_key =
                secret_scan.filter(|key| key.base == base && key.tree == tree && key.tip == commit);
            Ok(ReviewInput {
                subject: TaskVerdictSubject::CodeCandidate {
                    task_id,
                    rev,
                    r#gen,
                    base,
                    tree,
                    commit,
                },
                author: scope,
                artifact: None,
                clean_scan_key,
            })
        }
        TaskResult::NoChange {
            scope,
            base_oid,
            tree,
            explanation,
            payload_digest,
            workflow_rev,
            check_run_ids,
        } => {
            let checks = verify_review_checks(conn, &scope, check_run_ids.as_deref())?;
            verify_review_artifact(&explanation, &payload_digest)?;
            Ok(ReviewInput {
                subject: TaskVerdictSubject::NoChange {
                    task_id,
                    rev,
                    r#gen,
                    base_oid,
                    tree,
                    payload_digest,
                    workflow_rev,
                    checkrun_refs: checks.to_vec(),
                },
                author: scope,
                artifact: Some(explanation),
                clean_scan_key: None,
            })
        }
        TaskResult::Report {
            scope,
            artifact,
            payload_digest,
        } => {
            if scope.task() != task_id || scope.rev() != rev || scope.r#gen() != r#gen {
                return Err(stale());
            }
            verify_review_artifact(&artifact, &payload_digest)?;
            let author = match scope {
                TaskReportScope::Attempt(scope) => scope,
                TaskReportScope::Aggregate { .. } => review_plan_author_on(conn, &task_id)?,
            };
            Ok(ReviewInput {
                subject: TaskVerdictSubject::Report {
                    task_id,
                    rev,
                    r#gen,
                    payload_digest,
                },
                author,
                artifact: Some(artifact),
                clean_scan_key: None,
            })
        }
    }
}

fn verify_review_artifact(artifact: &str, digest: &str) -> Result<()> {
    if core::task_revision_digest(artifact.as_bytes()) != digest {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Review artifact does not match its frozen digest",
        ));
    }
    Ok(())
}

fn require_review_acceptance_on(conn: &Connection, review: &ReviewInput) -> Result<()> {
    if matches!(review.subject, TaskVerdictSubject::CodeCandidate { .. })
        && match &review.clean_scan_key {
            Some(key) => {
                super::super::check_runs::clean_secret_scan_receipt_on(conn, key)?.is_none()
            }
            None => true,
        }
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Review requires the exact clean Candidate scan",
        ));
    }
    Ok(())
}

pub(crate) fn apply_review_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    subject: &TaskVerdictSubject,
    verdict_id: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &request.task_id;
    let mut state = load_task_execution_state_on(tx, task)?;
    let stale = || {
        Error::new(
            ErrorCode::StaleSubject,
            "Review Gate no longer refers to the current result",
        )
    };
    let legacy_report = state.held_reason.as_deref() == Some("gate")
        && verdict_id.is_none()
        && matches!(subject, TaskVerdictSubject::Report { .. });
    if state.status != TaskStatus::Held
        || (!legacy_report && state.held_reason.as_deref() != Some("gate:accept_review"))
        || subject.coordinates() != (task.as_str(), state.rev, state.r#gen)
    {
        return Err(stale());
    }
    if super::super::tasks::task_infra_custody_open_on(tx, task)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "Result or reviewer custody is still settling. Swarm will retry its readback. Keep the Gate id and retry the decision after custody settles.",
        ));
    }
    let review = review_result_on(tx, &state)?;
    if review.subject != *subject {
        return Err(stale());
    }
    if legacy_report {
        // Apply the canonical reducer transition to the verified legacy Gate.
        state.held_reason = Some("gate:accept_review".to_owned());
    }
    if request.reject.is_none() {
        require_review_acceptance_on(tx, &review)?;
    }
    let summary = task_summary(tx, task)?;
    let aggregate = summary.mode == TaskMode::Aggregate;
    if let Some(id) = verdict_id {
        let attempt = state
            .current_attempt
            .as_ref()
            .filter(|attempt| {
                attempt.role == AttemptRole::Reviewer && attempt.status == AttemptStatus::Stopped
            })
            .ok_or_else(stale)?;
        let receipt: Option<String> = db!(tx
            .query_row(
                "SELECT receipt FROM task_admissions
             WHERE id=?1 AND task_id=?2 AND principal=?3 AND method='task.verdict'",
                params![id, task, format!("attempt:{}:{}", attempt.id, state.rev)],
                |row| row.get(0),
            )
            .optional());
        let Some(VerdictReceipt::Recorded { verdict, .. }) = receipt
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored review Verdict is invalid",
                )
            })?
        else {
            return Err(stale());
        };
        if request.gate_id != id
            || verdict.request.id != id
            || verdict.request.kind != TaskVerdictKind::Review
            || verdict.request.verdict != TaskVerdictDecision::Accept
            || verdict.request.subject != *subject
            || verdict.author_attempt_id != attempt.id
            || review.author.attempt_id == attempt.id
            || Some(verdict.independence) != attempt.independence
            || verdict.gate.as_deref() != Some("accept_review")
            || !stop_proved_on(tx, attempt)?
        {
            return Err(stale());
        }
    } else if aggregate || summary.review || !matches!(subject, TaskVerdictSubject::Report { .. }) {
        return Err(stale());
    }

    let transition = if let Some(reason) = &request.reject {
        let resume = if aggregate {
            super::super::tasks::clear_task_plan_readiness_tx(tx, task)?;
            None
        } else {
            let raw: String = db!(tx.query_row(
                "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
                params![task, state.rev],
                |row| row.get(0),
            ));
            task_held_resume_on(
                tx,
                &state,
                &runtime::decode_runtime_json(&raw)?,
                format!("review-rejected-{}", request.id),
                &format!(
                    "The Owner rejected the result. Address the findings before submitting done again.\n\n{reason}"
                ),
            )?
        };
        reduce_task_execution(
            &state,
            &TaskExecutionEvent::ReviewGateRejected { aggregate, resume },
        )?
    } else {
        reduce_task_execution(
            &state,
            &TaskExecutionEvent::ReviewGateApproved {
                code_candidate: matches!(subject, TaskVerdictSubject::CodeCandidate { .. }),
            },
        )?
    };
    super::super::tasks::clear_review_task_gate_tx(tx, request)?;
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    if request.reject.is_none() {
        if let Some(verdict_id) = verdict_id {
            super::super::tasks::record_review_owner_approval_tx(tx, task, verdict_id, request)?;
        }
        let event = insert_daemon_event(
            tx,
            now,
            "task.review_accepted",
            "task",
            None,
            None,
            json!({"task_id":task,"gate_id":request.gate_id,"verdict_id":verdict_id,"subject":subject,"decided_by":"owner"}),
        )?;
        if transition.state.status == TaskStatus::Queued {
            super::super::tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
        }
        events.push(event);
        if transition.state.status == TaskStatus::Done {
            events.push(insert_daemon_event(
                tx,
                now,
                "task.done",
                "task",
                None,
                None,
                json!({"task_id":task,"gate_id":request.gate_id,"subject":subject}),
            )?);
        }
    }
    Ok(events)
}

pub(super) fn record_review_assignment_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject: &TaskVerdictSubject,
    now: i64,
) -> Result<()> {
    insert_task_admission_tx(
        tx,
        &scope.op_id,
        &format!("attempt:{}:{}", scope.attempt_id, scope.rev),
        REVIEW_ASSIGNMENT,
        &canonical::digest_serializable(subject)?,
        &scope.task,
        subject,
        now,
    )
}

fn review_plan_author_on(conn: &Connection, task: &str) -> Result<CommandScope> {
    conn.query_row(
        "SELECT a.attempt_id,a.authorized_rev,a.gen FROM tasks t
         JOIN task_attempts a ON a.attempt_id=t.split_by_attempt_id AND a.task_id=t.id
         WHERE t.id=?1 AND t.mode='aggregate' AND a.role='manager'",
        [task],
        |row| {
            let id: String = row.get(0)?;
            Ok(CommandScope {
                op_id: id.clone(),
                task: task.to_owned(),
                rev: row.get(1)?,
                r#gen: row.get(2)?,
                attempt_id: id,
            })
        },
    )
    .map_err(sql_error!())
}

fn require_assigned_review_input(
    conn: &Connection,
    state: &core::TaskExecutionState,
    scope: &CommandScope,
) -> Result<ReviewInput> {
    let assigned: Option<String> = conn.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?2 AND principal=?3 AND method=?4",
        params![scope.op_id, scope.task, format!("attempt:{}:{}", scope.attempt_id, scope.rev), REVIEW_ASSIGNMENT],
        |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    let assigned: Option<TaskVerdictSubject> = assigned
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored review assignment is invalid",
            )
        })?;
    let review = require_review_input(conn, state)?;
    if assigned.as_ref() != Some(&review.subject) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The frozen review assignment has changed",
        ));
    }
    Ok(review)
}

fn verify_review_checks<'a>(
    conn: &Connection,
    scope: &CommandScope,
    checks: Option<&'a [String]>,
) -> Result<&'a [String]> {
    let checks = checks.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "Review has no frozen required check set",
        )
    })?;
    let green: i64 =
        db!(conn.query_row(
        "SELECT COUNT(*) FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 AND attempt_id=?4
           AND check_id<>'secret_scan' AND status='passed'
           AND id IN (SELECT value FROM json_each(?5))",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id, encode_json(&checks)?],
        |row| row.get(0),
    ));
    if usize::try_from(green).ok() != Some(checks.len()) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Review requires every frozen CheckRun to pass",
        ));
    }
    Ok(checks)
}

pub(crate) fn accepted_code_review_on(
    conn: &Connection,
    subject: &TaskVerdictSubject,
) -> Result<Option<(String, String)>> {
    let TaskVerdictSubject::CodeCandidate {
        task_id,
        rev,
        r#gen,
        ..
    } = subject
    else {
        return Ok(None);
    };
    let mut statement = db!(conn.prepare_cached(
        "SELECT a.id,a.receipt FROM task_admissions a
         WHERE a.task_id=?1 AND a.method='task.verdict'
           AND json_extract(a.receipt,'$.verdict.request.verdict')='accept'
           AND json_extract(a.receipt,'$.verdict.request.subject.rev')=?2
           AND json_extract(a.receipt,'$.verdict.request.subject.gen')=?3
         ORDER BY a.id DESC"
    ));
    let mut rows = db!(statement.query(params![task_id, rev, r#gen]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let raw: String = db!(row.get(1));
        let receipt: VerdictReceipt = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task Verdict receipt is invalid",
            )
        })?;
        let VerdictReceipt::Recorded { verdict, .. } = receipt else {
            continue;
        };
        if verdict.request.id != id
            || verdict.request.kind != TaskVerdictKind::Review
            || verdict.request.verdict != TaskVerdictDecision::Accept
            || verdict.request.subject != *subject
            || (verdict.gate.is_some()
                && (verdict.gate.as_deref() != Some("accept_review")
                    || verdict.owner_approval.as_ref().is_none_or(|approval| {
                        approval.gate_id != verdict.request.id
                            || validate_ulid(&approval.decision_id).is_err()
                    })))
        {
            continue;
        }
        let valid: bool = db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_attempts
             WHERE task_id=?1 AND gen=?2 AND authorized_rev=?3 AND attempt_id=?4
               AND role='reviewer' AND status='stopped' AND independence=?5)",
            params![
                task_id,
                r#gen,
                rev,
                verdict.author_attempt_id,
                enum_text(verdict.independence)?
            ],
            |row| row.get(0),
        ));
        if valid {
            return Ok(Some((id, verdict.author_attempt_id)));
        }
    }
    Ok(None)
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
    insert_daemon_event(
        tx,
        now,
        "task.verdict_gate",
        "task",
        None,
        None,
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
    events.push(insert_daemon_event(
        tx, now, "task.plan_approved", "task", None, None,
        json!({"task_id":scope.task,"scope":scope,"verdict_id":verdict.request.id,"plan_pending_id":plan.request.id}),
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
            SELECT 1 FROM task_attempts a JOIN task_attempt_custody c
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
            let closed = db!(tx.execute(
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
            if closed != 0 {
                sync_analysis_route_wait_tx(tx, &split.subject.packet_digest, None, now)?;
            }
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
    let aggregate: bool = db!(tx.query_row(
        "SELECT mode='aggregate' FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
        params![scope.task, scope.rev, scope.r#gen],
        |row| row.get(0),
    ));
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
    let closed = db!(tx.execute(
        "UPDATE task_analysis_subjects SET closed_at=?2,
             verdict=CASE WHEN ?3 THEN json_set(verdict,'$.restart_clean_applied',json('true')) ELSE verdict END
         WHERE packet_digest=?1 AND closed_at IS NULL",
        params![packet, now, restart_clean],
    ));
    if closed != 0 {
        sync_analysis_route_wait_tx(tx, &packet, None, now)?;
    }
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

pub(super) fn resolve_review_stop_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    if state.status != TaskStatus::Review
        || state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.role != AttemptRole::Reviewer
                || attempt.status != AttemptStatus::Stopped
                || scope.validate_for(attempt).is_err()
        })
    {
        return Ok(Vec::new());
    }
    let verdict_id = scope.op_id.strip_prefix("verdict-stop-").ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Review stop has no Verdict identity",
        )
    })?;
    let receipt: String = db!(tx.query_row(
        "SELECT receipt FROM task_admissions
         WHERE id=?1 AND principal=?2 AND task_id=?3 AND method='task.verdict'",
        params![
            verdict_id,
            format!("attempt:{}:{}", scope.attempt_id, scope.rev),
            scope.task
        ],
        |row| row.get(0),
    ));
    let receipt: VerdictReceipt = serde_json::from_str(&receipt).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored review Verdict is invalid",
        )
    })?;
    let VerdictReceipt::Recorded { verdict, .. } = receipt else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Review stop has no retained Verdict",
        ));
    };
    let review = require_review_input(tx, &state)?;
    if verdict.request.verdict != TaskVerdictDecision::Reject
        || verdict.request.subject != review.subject
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Review rejection no longer refers to the current result",
        ));
    }
    let (has_children, rejects): (bool, i64) = db!(tx.query_row(
        "SELECT json_array_length(children)>0, json_extract(counters,'$.review_rejects')
         FROM tasks WHERE id=?1",
        [&scope.task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let original = load_result_author_runtime(tx, &review.author)?;
    let findings = verdict
        .request
        .note
        .as_deref()
        .or(verdict.request.evidence.as_deref())
        .unwrap_or_default();
    let resume = original
        .filter(|runtime| {
            rejects < 3
                && !has_children
                && runtime.attempt.role == AttemptRole::Executor
                && runtime.attempt.status == AttemptStatus::Parked
                && runtime
                    .workspace
                    .as_ref()
                    .is_some_and(|workspace| workspace.ready && workspace.stop_proof.is_some())
                && runtime.native_scope.is_some()
                && runtime.native_ref.is_some()
        })
        .map(|runtime| {
            let continuation = task_check_continuation_on(
                tx,
                &scope.task,
                format!("review-resume-{verdict_id}"),
                format!(
                    "Address the independent review findings, then submit done again.\n\n{findings}"
                ),
            )?;
            Ok::<_, Error>((runtime.attempt, continuation))
        })
        .transpose()?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::ReviewRejectionResolved {
            scope: scope.clone(),
            has_children,
            escalate: rejects >= 3,
            resume,
        },
    )?;
    if has_children {
        super::super::tasks::clear_task_plan_readiness_tx(tx, &scope.task)?;
    }
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    let event = insert_daemon_event(
        tx,
        now,
        "task.review_rejected",
        "task",
        None,
        None,
        json!({"scope":scope,"verdict_id":verdict_id,"note":verdict.request.note,
            "evidence":verdict.request.evidence,"review_rejects":rejects,"status":transition.state.status}),
    )?;
    if transition.state.held_reason.as_deref() == Some("analysis") {
        let author = CommandScope {
            rev: state.rev,
            r#gen: state.r#gen,
            ..review.author
        };
        events.extend(enter_task_analysis_tx(tx, &author, &event, now)?);
    }
    events.push(event);
    events.sort_unstable_by_key(|event| event.seq);
    Ok(events)
}

fn load_result_author_runtime(
    conn: &Connection,
    author: &CommandScope,
) -> Result<Option<TaskRuntimeIntent>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT scope_json FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
         ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1",
            params![author.task, author.r#gen, author.attempt_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(raw) = raw else { return Ok(None) };
    let scope: CommandScope = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored result author start scope is invalid",
        )
    })?;
    super::runtime::load_task_runtime_intent_on(conn, &scope)
}

fn analysis_resume_on(
    tx: &Transaction<'_>,
    analyst: &CommandScope,
    executor_id: &str,
    verdict: &RecordedVerdict,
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

pub(super) fn supersede_task_analysis_tx(
    tx: &Transaction<'_>,
    task: &str,
    previous_rev: i64,
    now: i64,
) -> Result<()> {
    // The partial unique index allows at most one open subject per Task.
    let closed_packet: Option<String> = db!(tx
        .query_row(
            "UPDATE task_analysis_subjects SET closed_at=?3
             WHERE task_id=?1 AND rev<=?2 AND closed_at IS NULL
             RETURNING packet_digest",
            params![task, previous_rev, now],
            |row| row.get(0),
        )
        .optional());
    if let Some(packet) = closed_packet {
        sync_analysis_route_wait_tx(tx, &packet, None, now)?;
    }
    Ok(())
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
    super::super::tasks::reset_task_aux_restarts_tx(tx, &scope.task)?;
    super::super::tasks::write_task_infra_retry_tx(tx, &scope.task, None)?;
    let mut evidence = json!({"stop":stop.data, "stop_seq":stop.seq});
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

//! Reviewer assignment, evidence, approval and stop settlement.

use super::admission::{
    analysis_author_family_on, review_author_route, reviewer_is_other_family_on,
};
use super::*;

impl Store {
    pub fn task_review_admission(
        &self,
        task: &str,
    ) -> Result<Option<TaskRoleAdmission<TaskVerdictSubject>>> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, task)?;
        // A live reviewer whose turn ended unknown still holds its slot,
        // but the admission below stops it first through the ordinary Stop
        // and reassigns after proof.
        if !review_slot_available(&self.connection, &state)?
            && detector::reviewer_unknown_turn_on(&self.connection, &state)?.is_none()
        {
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
            // A live reviewer whose turn ended unknown is stopped through
            // the ordinary Stop first; after proof the admission below
            // assigns the next independent route. A verdict that arrived
            // before the stop counts; one after it does not.
            let mut events = detector::settle_reviewer_turn_unknown_tx(tx, &state, now)?;
            if state.rev != scope.rev
                || state.r#gen != scope.r#gen
                || !review_slot_available(tx, &state)?
            {
                return Ok(events);
            }
            let review = require_review_input(tx, &state)?;
            if review.subject != *subject || review.author.attempt_id == scope.attempt_id {
                return Err(Error::new(
                    ErrorCode::StaleSubject,
                    "Reviewer admission differs from the frozen result",
                ));
            }
            if matches!(subject, TaskVerdictSubject::CodeCandidate { .. }) {
                let clean = match &review.clean_scan_key {
                    Some(key) => check_runs::clean_secret_scan_receipt_on(tx, key)?.is_some(),
                    None => false,
                };
                if !clean {
                    tasks::sync_task_wait_tx(tx, &scope.task, Some("review_scan_pending"), now)?;
                    return Ok(events);
                }
            }
            let author = review_author_route(tx, &review.author)?;
            let admission = admit_independent_attempt_tx(
                tx,
                &state,
                &author,
                choices,
                scope,
                Some(&review),
                now,
            )?;
            events.extend(admission.events);
            let Some(independence) = admission.value else {
                return Ok(events);
            };
            record_review_assignment_tx(tx, scope, subject, now)?;
            events.push(insert_task_event(
                tx,
                now,
                "task.review_admitted",
                &scope.task,
                json!({"scope":scope,"subject":subject,"independence":independence}),
            )?);
            Ok(events)
        })
    }

    pub fn task_review_packet(
        &self,
        scope: &CommandScope,
    ) -> Result<(TaskVerdictSubject, Option<String>)> {
        let review = self.assigned_review(scope, AttemptStatus::Starting)?;
        Ok((review.subject, review.artifact))
    }

    fn assigned_review(&self, scope: &CommandScope, status: AttemptStatus) -> Result<ReviewInput> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.role != AttemptRole::Reviewer
                || attempt.status != status
                || scope.validate_for(attempt).is_err()
        }) {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Reviewer assignment is no longer current",
            ));
        }
        require_assigned_review_input(&self.connection, &state, scope)
    }

    /// Resolve only references in this reviewer's frozen aggregate, never
    /// instructions or JSON supplied by a direct report author.
    pub fn task_review_child_report(
        &self,
        scope: &CommandScope,
        request: &core::api::TaskGetRequest,
    ) -> Result<(core::api::TaskSummary, String)> {
        let denied = || {
            Error::new(
                ErrorCode::NotAllowed,
                "Not a report reference in the assigned review",
            )
        };
        let review = self.assigned_review(scope, AttemptStatus::Running)?;
        let parent = task_summary(&self.connection, &scope.task)?;
        if parent.mode != TaskMode::Aggregate || request.section != "report" {
            return Err(denied());
        }
        let rev = request.rev.ok_or_else(denied)?;
        let digest = request.content_digest.as_deref().ok_or_else(denied)?;
        let report: Value = tasks::decode(review.artifact.as_deref().ok_or_else(denied)?)?;
        let member = report["children"]
            .as_array()
            .and_then(|children| {
                children.iter().find(|child| {
                    child["task_id"] == request.task_id
                        && child["rev"] == rev
                        && child["result"]["artifact_ref"]["payload_digest"] == digest
                })
            })
            .ok_or_else(denied)?;
        let mut child = task_summary(&self.connection, &request.task_id)?;
        let Some(TaskResult::Report {
            scope,
            artifact,
            payload_digest,
        }) = tasks::task_result_on(&self.connection, &request.task_id)?
        else {
            return Err(denied());
        };
        if child.status != TaskStatus::Done
            || child.project_id != parent.project_id
            || child.rev != rev
            || scope.task() != child.task_id
            || payload_digest != digest
            || member["result"]["scope"] != json!(scope)
            || member["result"]["artifact_ref"]["bytes"] != artifact.len()
        {
            return Err(denied());
        }
        verify_review_artifact(&artifact, digest)?;
        child.export_blocked_reason = None;
        Ok((child, artifact))
    }

    pub(in crate::task_attempts) fn previous_review_findings(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<String>> {
        if scope.r#gen <= 1 {
            return Ok(None);
        }
        // A move can cross several generations without another review.
        // A later acceptance closes the previous findings.
        let receipt: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT receipt FROM task_admissions WHERE task_id=?1 AND method='task.verdict'
               AND json_extract(receipt,'$.verdict.request.kind')='review'
               AND json_extract(receipt,'$.verdict.request.subject.rev')=?2
               AND json_extract(receipt,'$.verdict.request.subject.gen')<?3
             ORDER BY control_seq DESC,created_at DESC,id DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen],
                |row| row.get(0),
            )
            .optional());
        let Some(VerdictReceipt::Recorded { verdict, .. }) =
            receipt.as_deref().map(decode_runtime_json).transpose()?
        else {
            return Ok(None);
        };
        if verdict.request.verdict != TaskVerdictDecision::Reject {
            return Ok(None);
        }
        Ok(review_findings(
            verdict.request.note.as_deref(),
            verdict.request.evidence.as_deref(),
            verdict.finding.as_ref(),
        ))
    }

    /// Retained finding of the previous settled rejection of this Task
    /// revision, so a fresh reviewer can return the identical triple when
    /// the same defect remains instead of wording it anew.
    pub fn prior_settled_review_finding(
        &self,
        subject: &TaskVerdictSubject,
    ) -> Result<Option<core::api::TaskReviewFinding>> {
        let TaskVerdictSubject::CodeCandidate { task_id, rev, .. } = subject else {
            return Ok(None);
        };
        self.ensure_committed_reads()?;
        let prior: Option<String> = db!(self.connection.query_row(
            "SELECT json_extract(counters,'$.settled_review_finding') FROM tasks WHERE id=?1",
            [task_id],
            |row| row.get(0),
        ));
        let Some(raw) = prior else { return Ok(None) };
        let retained: tasks::SettledReviewFinding = tasks::decode(&raw)?;
        if !matches!(&retained.subject,
            TaskVerdictSubject::CodeCandidate { task_id: prior_task, rev: prior_rev, .. }
            if prior_task == task_id && prior_rev == rev)
        {
            return Ok(None);
        }
        let receipt: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?2 AND method='task.verdict'",
                params![retained.verdict_id, task_id],
                |row| row.get(0),
            )
            .optional());
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let receipt: VerdictReceipt = serde_json::from_str(&receipt).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored review Verdict is invalid",
            )
        })?;
        let VerdictReceipt::Recorded { verdict, .. } = receipt else {
            return Ok(None);
        };
        Ok(verdict.finding)
    }
}

/// Preserve the failure evidence for diagnosis without inferring a
/// persistent cause, recording a rejection or sending another Stop.
pub(super) fn diagnose_missing_verdict_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    scope: &CommandScope,
    review: &ReviewInput,
    repeats: Vec<Value>,
    now: i64,
) -> Result<Vec<Event>> {
    let stop = insert_task_event(
        tx,
        now,
        "task.stop",
        &state.task_id,
        json!({"scope":scope,"role":AttemptRole::Reviewer,"reason":"missing_report","action":"analysis",
               "subject":review.subject,"failures":repeats,
               "detail":"Review stalled. Check the repeated launch, runtime or report outcomes on each eligible route before deciding how to continue."}),
    )?;
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::EnterAnalysis {
            scope: scope.clone(),
            stop_op_id: scope.op_id.clone(),
        },
    )?;
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    // Aggregate review has no executor. Use the drained reviewer as in
    // aggregate rejection, keeping the manager out of executor recovery.
    let source = if task_summary(tx, &state.task_id)?.mode == TaskMode::Aggregate {
        scope.clone()
    } else {
        CommandScope {
            rev: state.rev,
            r#gen: state.r#gen,
            ..review.author.clone()
        }
    };
    events.extend(enter_task_analysis_tx(tx, &source, &stop, now)?);
    events.insert(0, stop);
    Ok(events)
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
    let result = tasks::task_result_on(conn, &state.task_id)?.ok_or_else(stale)?;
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
                TaskReportScope::Aggregate { .. } => {
                    tasks::review_plan_author_on(conn, &task_id)?
                        .ok_or_else(stale)?
                        .0
                }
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

pub(super) fn require_review_acceptance_on(conn: &Connection, review: &ReviewInput) -> Result<()> {
    if matches!(review.subject, TaskVerdictSubject::CodeCandidate { .. })
        && match &review.clean_scan_key {
            Some(key) => check_runs::clean_secret_scan_receipt_on(conn, key)?.is_none(),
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
    if tasks::task_infra_custody_open_on(tx, task)? {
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
        // The stored independence label is not trusted here: an old verdict is
        // replayed against the real author and reviewer routes, like acceptance.
        let author_binding = review_author_route(tx, &review.author)?;
        if request.gate_id != id
            || verdict.request.id != id
            || verdict.request.kind != TaskVerdictKind::Review
            || verdict.request.verdict != TaskVerdictDecision::Accept
            || verdict.request.subject != *subject
            || verdict.author_attempt_id != attempt.id
            || review.author.attempt_id == attempt.id
            || verdict.gate.as_deref() != Some("accept_review")
            || !stop_proved_on(tx, attempt)?
        {
            return Err(stale());
        }
        // The stored independence label is not trusted here: a same-family
        // replay refuses the approval with the same error acceptance
        // returns. The transaction rolls back, the Gate stays open, and an
        // Owner rejection is still honored.
        if request.reject.is_none()
            && !reviewer_is_other_family_on(tx, &author_binding, &attempt.route_binding)?
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Review requires a reviewer from another family",
            ));
        }
    } else if aggregate || summary.review || !matches!(subject, TaskVerdictSubject::Report { .. }) {
        return Err(stale());
    }

    let transition = if let Some(reason) = &request.reject {
        let resume = if aggregate {
            tasks::clear_task_plan_readiness_tx(tx, task)?;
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
    tasks::clear_review_task_gate_tx(tx, request)?;
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    if request.reject.is_none() {
        if let Some(verdict_id) = verdict_id {
            tasks::record_review_owner_approval_tx(tx, task, verdict_id, request)?;
        }
        let event = insert_task_event(
            tx,
            now,
            "task.review_accepted",
            task,
            json!({"task_id":task,"gate_id":request.gate_id,"verdict_id":verdict_id,"subject":subject,"decided_by":"owner"}),
        )?;
        if transition.state.status == TaskStatus::Queued {
            tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
        }
        events.push(event);
        if transition.state.status == TaskStatus::Done {
            events.push(insert_task_event(
                tx,
                now,
                "task.done",
                task,
                json!({"task_id":task,"gate_id":request.gate_id,"subject":subject}),
            )?);
        }
    }
    Ok(events)
}

pub(crate) fn record_review_assignment_tx(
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

pub(super) fn require_assigned_review_input(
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
    // The stored independence label is not trusted here: an old verdict is
    // replayed against the real author and reviewer routes, like acceptance.
    // The author is the single executor of this generation; a missing author
    // or a same-family reviewer resolves to no acceptance here, leaving the
    // candidate without an accepted review.
    let author_binding: Option<String> = db!(conn
        .query_row(
            "SELECT route_binding_json FROM task_attempts
         WHERE task_id=?1 AND gen=?2 AND authorized_rev=?3 AND role='executor'",
            params![task_id, r#gen, rev],
            |row| row.get(0),
        )
        .optional());
    let Some(author_binding) = author_binding else {
        return Ok(None);
    };
    let author_binding: AcceptedRouteBinding =
        serde_json::from_str(&author_binding).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored review author route is invalid",
            )
        })?;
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
        let reviewer_binding: Option<String> = db!(conn
            .query_row(
                "SELECT route_binding_json FROM task_attempts
             WHERE task_id=?1 AND gen=?2 AND authorized_rev=?3 AND attempt_id=?4
               AND role='reviewer' AND status='stopped'",
                params![task_id, r#gen, rev, verdict.author_attempt_id],
                |row| row.get(0),
            )
            .optional());
        let Some(reviewer_binding) = reviewer_binding else {
            continue;
        };
        let reviewer_binding: AcceptedRouteBinding = serde_json::from_str(&reviewer_binding)
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored reviewer route is invalid",
                )
            })?;
        if reviewer_is_other_family_on(conn, &author_binding, &reviewer_binding)? {
            return Ok(Some((id, verdict.author_attempt_id)));
        }
    }
    Ok(None)
}

pub(crate) fn resolve_review_stop_tx(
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
    let current = match (&verdict.finding, &review.clean_scan_key) {
        (Some(finding), Some(key))
            if matches!(review.subject, TaskVerdictSubject::CodeCandidate { .. })
                && check_runs::clean_secret_scan_receipt_on(tx, key)?.is_some() =>
        {
            Some(tasks::SettledReviewFinding {
                subject: review.subject.clone(),
                verdict_id: verdict_id.to_owned(),
                signature: canonical::digest_serializable(finding)?,
            })
        }
        _ => None,
    };
    let previous = tasks::replace_settled_review_finding_tx(tx, &scope.task, current.as_ref())?;
    let repeated = previous
        .zip(current.as_ref())
        .filter(|(previous, current)| same_finding_on_new_candidate(previous, current))
        .map(|(previous, _)| previous.verdict_id);
    let (has_children, rejects): (bool, i64) = db!(tx.query_row(
        "SELECT json_array_length(children)>0, json_extract(counters,'$.review_rejects')
         FROM tasks WHERE id=?1",
        [&scope.task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let escalate = repeated.is_some() || rejects >= 3;
    let original = load_result_author_runtime(tx, &review.author)?;
    let findings = review_findings(
        verdict.request.note.as_deref(),
        verdict.request.evidence.as_deref(),
        verdict.finding.as_ref(),
    )
    .unwrap_or_default();
    let resume = original
        .filter(|runtime| {
            !escalate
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
            escalate,
            resume,
        },
    )?;
    if has_children {
        tasks::clear_task_plan_readiness_tx(tx, &scope.task)?;
    }
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    let mut data = json!({"scope":scope,"verdict_id":verdict_id,"note":verdict.request.note,
        "evidence":verdict.request.evidence,"review_rejects":rejects,"status":transition.state.status});
    if let Some(repeated) = repeated {
        data["repeated_review_verdict_id"] = json!(repeated);
    }
    if let Some(finding) = &verdict.finding {
        data["finding"] = json!(finding);
    }
    let event = insert_task_event(tx, now, "task.review_rejected", &scope.task, data)?;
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

fn same_finding_on_new_candidate(
    previous: &tasks::SettledReviewFinding,
    current: &tasks::SettledReviewFinding,
) -> bool {
    let (
        TaskVerdictSubject::CodeCandidate {
            task_id: previous_task,
            rev: previous_rev,
            base: previous_base,
            tree: previous_tree,
            ..
        },
        TaskVerdictSubject::CodeCandidate {
            task_id: current_task,
            rev: current_rev,
            base: current_base,
            tree: current_tree,
            ..
        },
    ) = (&previous.subject, &current.subject)
    else {
        return false;
    };
    previous_task == current_task
        && previous_rev == current_rev
        // A new Attempt or an empty recommit is not new reviewed work.
        && (previous_base, previous_tree) != (current_base, current_tree)
        && previous.verdict_id != current.verdict_id
        && previous.signature == current.signature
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
    runtime::load_task_runtime_intent_on(conn, &scope)
}

fn review_findings(
    note: Option<&str>,
    evidence: Option<&str>,
    finding: Option<&core::api::TaskReviewFinding>,
) -> Option<String> {
    let text = match (note, evidence) {
        (Some(note), Some(evidence)) if note != evidence => {
            Some(format!("Note:\n{note}\n\nEvidence:\n{evidence}"))
        }
        (Some(text), _) | (_, Some(text)) => Some(text.to_owned()),
        (None, None) => None,
    };
    let Some(finding) = finding else { return text };
    let finding = format!(
        "Criterion: {}\nFile: {}\nFinding: {}",
        finding.criterion_id, finding.file, finding.substance
    );
    Some(match text {
        Some(text) => format!("{text}\n\n{finding}"),
        None => finding,
    })
}

#[test]
fn review_findings_keeps_both_accepted_fields_in_full() {
    let note = "n".repeat(eliot_core::api::MAX_TASK_REASON_BYTES);
    let evidence = "e".repeat(eliot_core::api::MAX_TASK_REASON_BYTES);
    assert_eq!(
        review_findings(Some(&note), Some(&evidence), None),
        Some(format!("Note:\n{note}\n\nEvidence:\n{evidence}"))
    );
    assert_eq!(review_findings(Some(&note), None, None), Some(note.clone()));
    assert_eq!(
        review_findings(None, Some(&evidence), None),
        Some(evidence.clone())
    );
    assert_eq!(
        review_findings(Some(&note), Some(&note), None),
        Some(note.clone())
    );
    assert_eq!(review_findings(None, None, None), None);
    let finding = core::api::TaskReviewFinding {
        criterion_id: "C1".into(),
        file: "src/lib.rs".into(),
        substance: "drops result".into(),
    };
    assert_eq!(
        review_findings(Some(&note), Some(&evidence), Some(&finding)),
        Some(format!(
            "Note:\n{note}\n\nEvidence:\n{evidence}\n\nCriterion: C1\nFile: src/lib.rs\nFinding: drops result"
        ))
    );
}

#[test]
fn repeated_review_needs_the_same_finding_on_a_new_candidate() {
    fn retained(
        rev: i64,
        generation: i64,
        commit: &str,
        verdict: &str,
        finding: u8,
    ) -> tasks::SettledReviewFinding {
        tasks::SettledReviewFinding {
            subject: TaskVerdictSubject::CodeCandidate {
                task_id: "task".to_owned(),
                rev,
                r#gen: generation,
                base: "base".to_owned(),
                tree: format!("tree-{commit}"),
                commit: commit.to_owned(),
            },
            verdict_id: verdict.to_owned(),
            signature: vec![finding],
        }
    }

    let first = retained(1, 1, "a", "verdict-a", 1);
    assert!(same_finding_on_new_candidate(
        &first,
        &retained(1, 1, "b", "verdict-b", 1)
    ));
    assert!(same_finding_on_new_candidate(
        &first,
        &retained(1, 2, "b", "verdict-b", 1)
    ));
    assert!(!same_finding_on_new_candidate(
        &first,
        &retained(1, 1, "a", "verdict-b", 1)
    ));
    assert!(!same_finding_on_new_candidate(
        &first,
        &retained(1, 2, "a", "verdict-b", 1)
    ));
    let mut empty_recommit = retained(1, 2, "b", "verdict-b", 1);
    if let TaskVerdictSubject::CodeCandidate { tree, .. } = &mut empty_recommit.subject {
        *tree = "tree-a".to_owned();
    }
    assert!(!same_finding_on_new_candidate(&first, &empty_recommit));
    assert!(!same_finding_on_new_candidate(
        &first,
        &retained(1, 1, "b", "verdict-a", 1)
    ));
    assert!(!same_finding_on_new_candidate(
        &first,
        &retained(1, 1, "b", "verdict-b", 2)
    ));
    assert!(!same_finding_on_new_candidate(
        &first,
        &retained(2, 1, "b", "verdict-b", 1)
    ));
}

#[test]
fn settled_repeat_enters_analysis_before_counter_limit() {
    use eliot_core::api::{TaskMutationResponse, TaskReviewFinding};

    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut store = Store::open(&dir.join("eliot.db")).unwrap();
    let mut workflow = core::api::WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    store
        .bootstrap_definitions(Some(&workflow), None, false, None)
        .unwrap();
    let id = || ulid::Ulid::generate().to_string();
    let binding = json!({"route_id":"fixture","routes_rev":1,
        "harness":core::api::SUPPORTED_HARNESSES[0],"verified_version":"1","model":"fixture",
        "account_id":"fixture","process_profile_id":"fixture","process_profile_rev":"fixture"});
    let example = "Authorization: Bearer abcdefghijklmnop ";
    let note = format!(
        "{example}{}",
        "n".repeat(core::api::MAX_TASK_REASON_BYTES - example.len())
    );
    let evidence = "e".repeat(core::api::MAX_TASK_REASON_BYTES);

    for same_finding in [false, true] {
        let task = id();
        let executor = id();
        let first_verdict = id();
        let second_verdict = id();
        let tx = store.connection.transaction().unwrap();
        tx.execute(
            "INSERT INTO tasks(id,rev,status,gen,request,scope,kind,mode,review,depends,
                 budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,
                 created_at,updated_at,current_attempt_id)
             VALUES (?1,1,'ready',1,'{}','[]','change','direct',1,'[]',?1,1,1,0,?2,1,1,NULL)",
            params![task, tasks::initial_task_counters().unwrap()],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                 budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
             VALUES (?1,1,?2,1,'executor',1,'parked','spent','observed',0,?3,1,1)",
            params![task, executor, binding.to_string()],
        )
        .unwrap();
        tx.commit().unwrap();

        for (n, verdict_id, oid) in [(1_i64, &first_verdict, "a"), (2, &second_verdict, "b")] {
            let reviewer = id();
            let stop = CommandScope {
                task: task.clone(),
                rev: 1,
                r#gen: 1,
                attempt_id: reviewer.clone(),
                op_id: format!("verdict-stop-{verdict_id}"),
            };
            let author = CommandScope {
                task: task.clone(),
                rev: 1,
                r#gen: 1,
                attempt_id: executor.clone(),
                op_id: id(),
            };
            let scan = core::api::SecretScanKey {
                base: "0".repeat(40),
                tree: oid.repeat(40),
                tip: oid.repeat(40),
                command_digest: "1".repeat(64),
                environment_digest: "2".repeat(64),
                rules_digest: "3".repeat(64),
            };
            let subject = TaskVerdictSubject::CodeCandidate {
                task_id: task.clone(),
                rev: 1,
                r#gen: 1,
                base: scan.base.clone(),
                tree: scan.tree.clone(),
                commit: scan.tip.clone(),
            };
            let result = TaskResult::Change {
                scope: author,
                base: scan.base.clone(),
                tree: scan.tree.clone(),
                commit: scan.tip.clone(),
                workflow_rev: 1,
                check_run_id: None,
                check_run_ids: Some(vec![]),
                secret_scan: Some(Box::new(scan.clone())),
            };
            let verdict = RecordedVerdict {
                request: TaskVerdictRequest {
                    id: verdict_id.clone(),
                    kind: TaskVerdictKind::Review,
                    subject,
                    verdict: TaskVerdictDecision::Reject,
                    note: Some(note.clone()),
                    evidence: Some(evidence.clone()),
                    finding: None,
                    split_plan: None,
                    edit: None,
                },
                edit: None,
                finding: Some(TaskReviewFinding {
                    criterion_id: "C1".into(),
                    file: "src/lib.rs".into(),
                    substance: if n == 2 && !same_finding {
                        "different"
                    } else {
                        "drops receipt"
                    }
                    .into(),
                }),
                author_attempt_id: reviewer.clone(),
                independence: RouteIndependence::OtherFamily,
                gate: None,
                plan_pending_id: None,
                owner_approval: None,
            };
            let receipt = VerdictReceipt::Recorded {
                response: TaskMutationResponse {
                    id: verdict_id.clone(),
                    task_id: task.clone(),
                    rev: 1,
                    status: TaskStatus::Review,
                    held_reason: None,
                    plan_ready: false,
                    edit_disposition: None,
                },
                verdict: Box::new(verdict),
            };
            let serialized = serde_json::to_value(&receipt).unwrap();
            assert!(serialized["verdict"]["request"].get("finding").is_none());
            assert!(serialized["verdict"]["finding"].is_object());
            let tx = store.connection.transaction().unwrap();
            tx.execute(
                "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                     budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at,independence)
                 VALUES (?1,1,?2,1,'reviewer',?3,'stopped','released','observed',0,?4,1,1,'other_family')",
                params![task, reviewer, n, binding.to_string()],
            ).unwrap();
            tx.execute(
                "UPDATE tasks SET status='review',result=?2,current_attempt_id=?3 WHERE id=?1",
                params![task, encode_json(&result).unwrap(), reviewer],
            )
            .unwrap();
            let encoded_scan = encode_json(&scan).unwrap();
            tx.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,finished_at)
                 VALUES (?1,?2,1,1,?3,?4,'secret_scan',?5,'passed',?6,?5)",
                params![id(), task, executor, core::task_revision_digest(encoded_scan.as_bytes()), n, encoded_scan],
            ).unwrap();
            tasks::record_review_decision_tx(&tx, &task, false, false, n).unwrap();
            tasks::insert_task_admission_tx(
                &tx,
                verdict_id,
                &format!("attempt:{reviewer}:1"),
                "task.verdict",
                &[1_u8; 32],
                &task,
                &receipt,
                n,
            )
            .unwrap();
            let events = resolve_review_stop_tx(&tx, &stop, n).unwrap();
            let repeated = n == 2 && same_finding;
            let rejected = events
                .iter()
                .find(|e| e.kind == "task.review_rejected")
                .unwrap();
            assert_eq!(rejected.data["note"].as_str(), Some(note.as_str()));
            assert_eq!(rejected.data["evidence"].as_str(), Some(evidence.as_str()));
            assert_eq!(rejected.data["review_rejects"].as_i64(), Some(n));
            assert_eq!(
                rejected.data["repeated_review_verdict_id"].as_str(),
                repeated.then_some(first_verdict.as_str())
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|e| e.kind == "task.analysis_requested")
                    .count(),
                if repeated { 1 } else { 0 }
            );
            assert_eq!(
                load_task_execution_state_on(&tx, &task).unwrap().status,
                if repeated {
                    TaskStatus::Held
                } else {
                    TaskStatus::Ready
                }
            );
            if repeated {
                let packet: String = tx.query_row("SELECT evidence FROM task_analysis_subjects WHERE task_id=?1 AND closed_at IS NULL",
                    [&task], |row| row.get(0)).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&packet).unwrap()["stop"],
                    rejected.data
                );
            }
            assert!(resolve_review_stop_tx(&tx, &stop, n).unwrap().is_empty());
            tx.commit().unwrap();
        }
    }
    drop(store);
    temp.close().unwrap();
}

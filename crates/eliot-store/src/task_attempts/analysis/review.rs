//! Reviewer assignment, evidence, approval and stop settlement.

use super::*;

impl Store {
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
                    Some(key) => check_runs::clean_secret_scan_receipt_on(tx, key)?.is_some(),
                    None => false,
                };
                if !clean {
                    tasks::sync_task_wait_tx(tx, &scope.task, Some("review_scan_pending"), now)?;
                    return Ok(Vec::new());
                }
            }
            let author = review_author_route(tx, &review.author)?;
            let admission = admit_independent_attempt_tx(
                tx, &state, &author, choices, scope, Some(&review), now,
            )?;
            let mut events = admission.events;
            let Some(independence) = admission.value else {
                return Ok(events);
            };
            record_review_assignment_tx(tx, scope, subject, now)?;
            if independence == RouteIndependence::SameModel {
                events.push(insert_task_event(
                    tx, now, "x.user.notify", &scope.task,
                    json!({
                        "title":"Review assigned to the same model",
                        "message":"Swarm will run the reviewer in a fresh session using the author's model.",
                        "task_id":scope.task,"attempt_id":scope.attempt_id,"independence":independence,
                    }),
                )?);
            }
            events.push(insert_task_event(
                tx, now, "task.review_admitted", &scope.task, json!({"scope":scope,"subject":subject,"independence":independence}),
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
        let row: Option<(Option<String>, Option<String>)> = db!(self
            .connection
            .query_row(
                "SELECT json_extract(receipt,'$.verdict.request.note'),
                        json_extract(receipt,'$.verdict.request.evidence')
             FROM task_admissions WHERE task_id=?1 AND method='task.verdict'
               AND json_extract(receipt,'$.verdict.request.verdict')='reject'
               AND json_extract(receipt,'$.verdict.request.subject.rev')=?2
               AND json_extract(receipt,'$.verdict.request.subject.gen')=?3
             ORDER BY created_at DESC,id DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen - 1],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional());
        Ok(row.and_then(|(note, evidence)| review_findings(note.as_deref(), evidence.as_deref())))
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
    let (has_children, rejects): (bool, i64) = db!(tx.query_row(
        "SELECT json_array_length(children)>0, json_extract(counters,'$.review_rejects')
         FROM tasks WHERE id=?1",
        [&scope.task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let original = load_result_author_runtime(tx, &review.author)?;
    let findings = review_findings(
        verdict.request.note.as_deref(),
        verdict.request.evidence.as_deref(),
    )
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
        tasks::clear_task_plan_readiness_tx(tx, &scope.task)?;
    }
    let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
    let event = insert_task_event(
        tx,
        now,
        "task.review_rejected",
        &scope.task,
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
    runtime::load_task_runtime_intent_on(conn, &scope)
}

fn review_findings(note: Option<&str>, evidence: Option<&str>) -> Option<String> {
    match (note, evidence) {
        (Some(note), Some(evidence)) if note != evidence => {
            Some(format!("Note:\n{note}\n\nEvidence:\n{evidence}"))
        }
        (Some(text), _) | (_, Some(text)) => Some(text.to_owned()),
        (None, None) => None,
    }
}

#[test]
fn review_findings_keeps_both_accepted_fields_in_full() {
    let note = "n".repeat(eliot_core::api::MAX_TASK_REASON_BYTES);
    let evidence = "e".repeat(eliot_core::api::MAX_TASK_REASON_BYTES);
    assert_eq!(review_findings(Some(&note), Some(&evidence)),
        Some(format!("Note:\n{note}\n\nEvidence:\n{evidence}")));
    assert_eq!(review_findings(Some(&note), None), Some(note.clone()));
    assert_eq!(review_findings(None, Some(&evidence)), Some(evidence));
    assert_eq!(review_findings(Some(&note), Some(&note)), Some(note));
    assert_eq!(review_findings(None, None), None);
}

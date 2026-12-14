use super::*;

fn edit_task_execution_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    definition: &TaskDefinition,
    unmet_dependency: Option<String>,
) -> Result<core::TaskExecutionTransition> {
    let task_id = &request.task_id;
    let state = load_task_execution_state_on(tx, task_id)?;
    let active = matches!(state.status, TaskStatus::Claimed | TaskStatus::Running);
    let runtime = if state.status == TaskStatus::Held {
        let aggregate = definition.mode == TaskMode::Aggregate;
        let legacy_scope_repaired = !aggregate
            && state.held_reason.as_deref() == Some("infra")
            && super::tasks::legacy_task_scope_repaired_on(tx, task_id, &definition.scope)?;
        let resume = if !aggregate && state.held_edit_can_resume(legacy_scope_repaired) {
            task_held_resume_on(
                tx,
                &state,
                definition,
                format!("edit-resume-{}", request.id),
                "The Owner updated the Task. Read the new Task definition before continuing.",
            )?
            .map(Box::new)
        } else {
            None
        };
        Some(TaskEditRuntime::Held {
            aggregate,
            legacy_scope_repaired,
            resume,
            stop_op_id: format!("edit-stop-{}", request.id),
        })
    } else if active && unmet_dependency.is_none() {
        state
            .current_attempt
            .as_ref()
            .map(|attempt| {
                let latest: Option<String> = db!(tx
                    .query_row(
                        "SELECT state FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
                 ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1",
                        params![task_id, attempt.r#gen, attempt.id],
                        |row| row.get(0),
                    )
                    .optional());
                let op_id = || Ulid::generate().to_string();
                Ok::<_, Error>(match (attempt.status, latest.as_deref()) {
                    (AttemptStatus::Starting, Some("planned")) => {
                        TaskEditRuntime::ReplacePlanned { op_id: op_id() }
                    }
                    (AttemptStatus::Starting | AttemptStatus::Running, Some("applied")) => {
                        TaskEditRuntime::Existing { op_id: op_id() }
                    }
                    _ => TaskEditRuntime::AwaitStart,
                })
            })
            .transpose()?
    } else {
        None
    };
    reduce_task_execution(
        &state,
        &TaskExecutionEvent::Edit {
            expected_rev: request.expected_rev,
            unmet_dependency,
            runtime,
        },
    )
}

fn persist_task_edit_tx(
    tx: &Transaction<'_>,
    edited: &core::TaskExecutionTransition,
    previous_rev: i64,
    superseded_gate: Option<TaskGateView>,
    now: i64,
) -> Result<Vec<Event>> {
    let task_id = &edited.state.task_id;
    if let Some(attempt) = &edited.state.current_attempt
        && attempt.authorized_rev == edited.state.rev
    {
        authorize_edited_attempt_tx(tx, attempt, now)?;
    }
    analysis::supersede_task_analysis_tx(tx, task_id, previous_rev, now)?;
    let mut events = persist_task_execution_transition_tx(tx, edited, None, now)?;
    if edited.state.status == TaskStatus::Claimed
        && let Some(scope) = edited.intents.iter().find_map(|intent| match intent {
            TaskExecutionIntent::Start { scope } => Some(scope.clone()),
            _ => None,
        })
    {
        let (workflow_rev, workflow) = super::tasks::accepted_task_workflow(tx)?;
        if workflow.gate.claim != "owner" {
            return Ok(events);
        }
        let raw: Option<String> = db!(tx
            .query_row(
                "SELECT qualification_binding_json FROM task_attempt_custody
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            )
            .optional());
        let qualification: RouteQualificationBinding = raw
            .as_deref()
            .map(runtime::decode_runtime_json)
            .transpose()?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Retained Attempt qualification is missing",
                )
            })?;
        let summary = super::tasks::task_summary(tx, task_id)?;
        events.extend(admission_gate::open_retained_claim_gate_tx(
            tx,
            &summary,
            scope,
            qualification,
            superseded_gate,
            workflow_rev,
            now,
        )?);
    }
    Ok(events)
}

fn apply_task_edit_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    task: TaskSummary,
    now: i64,
) -> Result<(TaskMutationResponse, Vec<Event>)> {
    let superseded_gate = admission_gate::read_executor_gate_on(tx, &request.task_id)?
        .filter(|gate| gate.retained_start_scope.is_some())
        .map(|gate| gate.view);
    let (receipt, execution) = super::tasks::edit_task_definition_tx(
        tx,
        request,
        task,
        now,
        |definition, unmet_dependency| {
            edit_task_execution_tx(tx, request, definition, unmet_dependency)
        },
    )?;
    let events = persist_task_edit_tx(tx, &execution, request.expected_rev, superseded_gate, now)?;
    Ok((receipt, events))
}

pub(crate) fn verdict_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    if let Some(gate) = super::tasks::review_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    analysis::analysis_task_gate_on(conn, task)
}

pub(crate) fn decide_verdict_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<bool> {
    let Some(gate) =
        verdict_task_gate_on(tx, &request.task_id)?.filter(|gate| gate.id == request.gate_id)
    else {
        return Ok(false);
    };
    if gate.rev != request.expected_rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task Gate revision changed",
        ));
    }
    events.extend(match gate.subject {
        TaskGateSubject::AcceptReview { result, verdict_id } => {
            analysis::apply_review_gate_tx(tx, request, &result, verdict_id.as_deref(), now)?
        }
        TaskGateSubject::AnalysisVerdict {
            subject,
            verdict_id,
            analyst_attempt_id,
            ..
        } => analysis::apply_analysis_gate_tx(
            tx,
            request,
            &subject,
            &verdict_id,
            &analyst_attempt_id,
            now,
        )?,
        _ => return Ok(false),
    });
    Ok(true)
}

fn changes_task_dependencies_on(conn: &Connection, request: &TaskEditRequest) -> Result<bool> {
    let mut current = super::tasks::task_dependencies_on(conn, &request.task_id)?;
    let mut proposed = request.definition.depends.clone();
    current.sort_unstable();
    proposed.sort_unstable();
    Ok(current != proposed)
}

fn dependency_definition_digest(request: &TaskEditRequest) -> Result<String> {
    Ok(core::task_revision_digest(
        encode_json(&request.definition)?.as_bytes(),
    ))
}

fn pending_task_edit_response(task: &core::api::TaskSummary, id: &str) -> TaskMutationResponse {
    TaskMutationResponse {
        id: id.to_owned(),
        task_id: task.task_id.clone(),
        rev: task.rev,
        status: task.status,
        held_reason: task.held_reason.clone(),
        plan_ready: task.plan_ready,
        edit_disposition: Some(core::api::TaskEditDisposition::AcceptedPending),
    }
}

fn validate_deferred_task_edit_on(
    conn: &Transaction<'_>,
    request: &TaskEditRequest,
    task: &core::api::TaskSummary,
) -> Result<()> {
    request.validate()?;
    if task.rev != request.expected_rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task revision changed before edit",
        ));
    }
    if request.definition.mode != task.mode {
        return Err(Error::invalid_field(
            "definition.mode",
            "existing Task mode",
        ));
    }
    if request.definition.project_id != task.project_id {
        return Err(Error::invalid_field(
            "definition.project_id",
            "immutable registered Project ID",
        ));
    }
    super::tasks::check_dependencies(conn, &task.task_id, &request.definition.depends)
}

pub(crate) fn decide_dependency_gate_tx(
    tx: &Transaction<'_>,
    decision: &TaskGateDecisionRequest,
    fence: Option<&super::tasks::DelegatedTaskFence>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<bool> {
    let task = &decision.task_id;
    let Some(gate) =
        super::tasks::dependency_task_gate_on(tx, task)?.filter(|gate| gate.id == decision.gate_id)
    else {
        return Ok(false);
    };
    let stale_revision =
        || Error::new(ErrorCode::StaleRevision, "Dependency Gate revision changed");
    if gate.rev != decision.expected_rev || gate.task_id != *task {
        return Err(stale_revision());
    }
    let summary = task_summary(tx, task)?;
    if summary.rev != gate.rev {
        return Err(stale_revision());
    }
    let TaskGateSubject::Dependency {
        edit_id,
        definition_digest,
        depends,
    } = &gate.subject
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid persisted dependency Gate",
        ));
    };
    let stale = || {
        Error::new(
            ErrorCode::StaleSubject,
            "The pending dependency edit changed",
        )
    };
    let edit = super::tasks::pending_dependency_edit_on(tx, task, edit_id)?.ok_or_else(stale)?;
    if edit.task_id != *task
        || &edit.id != edit_id
        || edit.expected_rev != decision.expected_rev
        || &edit.definition.depends != depends
        || &dependency_definition_digest(&edit)? != definition_digest
        || !changes_task_dependencies_on(tx, &edit)?
    {
        return Err(stale());
    }
    let rejecting = decision.reject.is_some();
    if let Some(fence) = fence {
        let payload = serde_json::to_value(&edit).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Pending Task edit could not be encoded",
            )
        })?;
        let verified = fence.verify_tx(tx, super::tasks::TASK_GATE_DECIDE, &payload)?;
        if rejecting {
            verified.require_no_pending_transfer_tx(tx)?;
        } else {
            verified.require_fresh_tx(tx)?;
        }
    }
    let receipt = if rejecting {
        TaskMutationResponse {
            id: edit.id,
            task_id: summary.task_id,
            rev: summary.rev,
            status: summary.status,
            held_reason: summary.held_reason,
            plan_ready: summary.plan_ready,
            edit_disposition: Some(core::api::TaskEditDisposition::Rejected),
        }
    } else {
        if owner_control::integration_owns_control(
            tx,
            task,
            summary.status,
            summary.held_reason.as_deref(),
        )? {
            validate_deferred_task_edit_on(tx, &edit, &summary)?;
            super::tasks::approve_deferred_dependency_edit_tx(tx, task, edit_id, now)?;
            events.extend(super::tasks::settle_held_integration_tx(tx, task, now)?);
            return Ok(true);
        }
        let (mut receipt, _gate_events) = apply_task_edit_tx(tx, &edit, summary, now)?;
        receipt.edit_disposition = Some(core::api::TaskEditDisposition::AppliedRevision);
        receipt
    };
    super::tasks::finish_dependency_edit_tx(tx, task, &receipt)?;
    super::tasks::sync_dependency_gate_closed_tx(tx, task, now)?;
    Ok(true)
}

pub(crate) fn task_held_resume_on(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    definition: &TaskDefinition,
    operation: String,
    text: &str,
) -> Result<Option<(TaskAttempt, core::TaskCheckContinuation)>> {
    if state.current_attempt.as_ref().is_some_and(|attempt| {
        !matches!(
            attempt.status,
            AttemptStatus::Parked | AttemptStatus::Stopped
        ) && !(attempt.status == AttemptStatus::Lost
            && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
    }) {
        return Ok(None);
    }
    let blocked: bool = db!(tx.query_row(
        "SELECT provider_wait_scope IS NOT NULL OR EXISTS(SELECT 1 FROM json_each(?2) dep
             WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done'))
         FROM tasks WHERE id=?1",
        params![state.task_id, encode_json(&definition.depends)?],
        |row| row.get(0),
    ));
    if blocked {
        return Ok(None);
    }
    let raw: Option<String> = db!(tx.query_row(
        "SELECT i.scope_json FROM task_attempts a
         JOIN task_custody_with_workspace c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN task_runtime_intents i ON i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
         WHERE a.task_id=?1 AND a.gen=?2 AND a.role='executor' AND a.status='parked'
           AND a.native_work='observed' AND c.stop_proof_json IS NOT NULL
           AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND c.workspace_ready=1
           AND i.kind='start' AND i.state NOT IN ('sending','unknown')
           AND NOT EXISTS(SELECT 1 FROM task_runtime_intents p WHERE p.attempt_id=a.attempt_id
             AND (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned')))
         ORDER BY a.n DESC,i.created_at DESC LIMIT 1",
        params![state.task_id, state.r#gen],
        |row| row.get(0),
    ).optional());
    let Some(raw) = raw else { return Ok(None) };
    let scope: CommandScope = runtime::decode_runtime_json(&raw)?;
    let Some(runtime) = runtime::load_task_runtime_intent_on(tx, &scope)? else {
        return Ok(None);
    };
    match task_account_blocker_on(tx, &runtime.attempt.route_binding, Some(&scope)) {
        Ok(None) => {}
        Ok(Some(_)) => return Ok(None),
        Err(error) if error.code == ErrorCode::SourceIntegrity => return Ok(None),
        Err(error) => return Err(error),
    }
    let continuation = task_check_continuation_on(tx, &state.task_id, operation, text.to_owned())?;
    Ok(Some((runtime.attempt, continuation)))
}

impl Store {
    /// Reuse an already completed first turn only when the same running
    /// Attempt still owns the exact recorded native session and turn.
    pub fn record_task_resume(
        &mut self,
        scope: &CommandScope,
        native_scope: &str,
        native_ref: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(intent) = runtime::load_task_runtime_intent_on(tx, scope)? else {
                return Ok(Change::without_events(false));
            };
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if intent.dispatch_state != TaskDispatchState::Applied
                || intent.intent_kind != TaskIntentKind::Start
                || intent.attempt.status != AttemptStatus::Starting
                || task_source_runtime_on(tx, scope)?.as_ref() != Some(scope)
                || state.rev != scope.rev
                || scope.validate_for(&intent.attempt).is_err()
                || intent.native_scope.as_deref() != Some(native_scope)
                || intent.native_ref.as_deref() != Some(native_ref)
                || intent.process_identity.is_none()
                || intent.turn_id.is_none()
                || intent.initial_turn_state != Some(TaskDispatchState::Applied)
                || state.status != TaskStatus::Running
            {
                return Ok(Change::without_events(false));
            }
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ResumeApplied {
                    scope: scope.clone(),
                },
            )?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            // No new input receipt or native terminal will arrive for this retained turn.
            events.extend(detector::recover_report_tx(
                tx,
                scope,
                intent.turn_id.as_deref(),
                now,
            )?);
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    pub fn edit_task(
        &mut self,
        principal: &str,
        request: &TaskEditRequest,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        self.edit_task_with_dependency_gate(
            principal,
            request,
            (scope_admission, None),
            secrets,
            now,
        )
    }

    pub(crate) fn edit_task_with_dependency_gate(
        &mut self,
        principal: &str,
        request: &TaskEditRequest,
        (scope_admission, replay): (Result<()>, Option<(bool, Option<&str>)>),
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        use super::tasks::TaskAdmissionOutcome;
        let intent = request.field_intent.as_deref();
        if intent.is_some() {
            if principal != "owner" || self.delegated_task_fence().is_some() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task field intent requires the local Owner",
                ));
            }
            request.validate()?;
        }
        let fingerprint = intent
            .map(core::api::TaskFieldEditIntent::fingerprint)
            .transpose()?;
        // A replay uses the original canonical full definition. Its separately
        // witnessed fingerprint restores the receipt, not an executable patch.
        let replay_gate = replay.map(|(gate, _)| gate);
        let receipt_fingerprint = fingerprint
            .as_deref()
            .or_else(|| replay.and_then(|(_, value)| value));
        let canonical_request = intent.map(|_| {
            let mut full = request.clone();
            full.field_intent = None;
            full
        });
        let admission = self.task_admission(
            principal,
            &request.id,
            "task.edit",
            canonical_request.as_ref().unwrap_or(request),
            secrets,
            now,
        )?;
        self.ensure_committed_reads()?;
        if intent.is_none()
            && let Some(value) = admission.replay_on(&self.connection)?
        {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| {
            // Both clients may have seen NotFound; the existing admission
            // transaction has the final word before any second effect.
            if let (Some(intent), Some(fingerprint)) = (intent, &fingerprint)
                && let Some(receipt) = super::tasks::task_edit_receipt_on(tx, &request.id)?
            {
                receipt.require_field_intent(&request.task_id, fingerprint)?;
                let value = receipt.response.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task edit receipt has no mutation response",
                    )
                })?;
                if value.id != request.id || value.task_id != request.task_id {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task edit response does not match its receipt",
                    ));
                }
                intent.validate_retained_response(&value, Some(request.definition.mode))?;
                if request.validate_response(&value).is_err() {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Original field edit already admitted; read its matching receipt",
                    )
                    .with_where(core::api::TASK_FIELD_EDIT_REPLAY));
                }
                return Ok(Change::without_events(value));
            }
            admission.commit_with(tx, |tx, payload| {
                scope_admission?;
                let task = if let Some(intent) = intent {
                    let (task, mut projected) =
                        super::tasks::task_definition_on(tx, &request.task_id)?;
                    if task.rev == request.expected_rev {
                        if projected.project_id.is_empty() {
                            projected.project_id.clone_from(&task.project_id);
                        }
                        intent.fields.clone().apply(&mut projected);
                        if projected != request.definition {
                            return Err(Error::invalid_field(
                                "definition",
                                "the original fields applied to the exact Task revision",
                            ));
                        }
                    }
                    task
                } else {
                    task_summary(tx, &request.task_id)?
                };
                // Editing a running definition reauthorizes the same Attempt.
                // It cannot move that writer or override an immutable launch pin.
                if request.definition.class.unwrap_or_default()
                    != tasks::task_class_on(tx, &task.task_id)?
                    && (task.r#gen > 0
                        || tasks::task_launch_binding_on(tx, &task.task_id)?
                            .is_some_and(|binding| binding.route.is_some()))
                {
                    return Err(Error::invalid_field(
                        "definition.class",
                        "the existing class after executor claim or a pinned launch",
                    ));
                }
                let integrating = owner_control::integration_owns_control(
                    tx,
                    &task.task_id,
                    task.status,
                    task.held_reason.as_deref(),
                )?;
                let dependency_policy = if principal == "owner" && replay_gate != Some(false) {
                    let (revision, workflow) = super::tasks::accepted_task_workflow(tx)?;
                    (workflow.gate.dependency == "owner"
                        && changes_task_dependencies_on(tx, request)?)
                    .then_some(revision)
                } else {
                    None
                };
                if (integrating || replay_gate != Some(false))
                    && let Some(existing) =
                        super::tasks::task_pending_edit_id_tx(tx, &task.task_id)?
                {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        format!("edit_pending: pending_edit_id={existing}, rev={}", task.rev),
                    )
                    .with_where("task.edit.edit_pending"));
                }
                let mut events = Vec::new();
                let (response, mut receipt, event_kind) =
                    if integrating || dependency_policy.is_some() {
                        if integrating {
                            validate_deferred_task_edit_on(tx, request, &task)?;
                        } else {
                            super::tasks::validate_task_edit_on(tx, request, &task)?;
                        }
                        let response = pending_task_edit_response(&task, &request.id);
                        let mut receipt = json!({"response":response, "request":payload});
                        if let Some(workflow_rev) = dependency_policy {
                            let policy_rev = db!(tx.query_row(
                                "SELECT COALESCE(policy_rev,0) FROM tasks WHERE id=?1",
                                [&task.task_id],
                                |row| row.get(0),
                            ));
                            let view = core::api::TaskGateView {
                                id: request.id.clone(),
                                task_id: task.task_id,
                                rev: task.rev,
                                r#gen: task.r#gen,
                                workflow_rev,
                                policy_rev,
                                subject: core::api::TaskGateSubject::Dependency {
                                    edit_id: request.id.clone(),
                                    definition_digest: dependency_definition_digest(request)?,
                                    depends: request.definition.depends.clone(),
                                },
                                state: core::api::TaskGateState::Open,
                            };
                            events.push(super::tasks::bind_dependency_gate_tx(tx, &view, now)?);
                            receipt["gate"] = json!(view);
                        } else {
                            super::tasks::append_task_pending_tx(
                                tx,
                                &task.task_id,
                                &json!({"kind":"edit","id":request.id}),
                                now,
                            )?;
                        }
                        (response, receipt, "task.edit_pending")
                    } else {
                        let (response, gate_events) = apply_task_edit_tx(tx, request, task, now)?;
                        events.extend(gate_events);
                        let receipt = json!(response);
                        (response, receipt, "task.edited")
                    };
                if let Some(fingerprint) = receipt_fingerprint {
                    if receipt.get("response").is_none() {
                        receipt = json!({"response":receipt});
                    }
                    receipt["field_intent_v1"] = json!(fingerprint);
                }
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    response,
                    receipt,
                    event_kind,
                    events,
                    requeue: false,
                })
            })
        })
    }

    pub fn cancel_task(
        &mut self,
        principal: &str,
        request: &TaskCancelRequest,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can cancel a Task",
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task cancel encoding failed"))?;
        if policy.contains_native_value(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task cancellation contains a credential",
            ));
        }
        let digest = canonical::digest(&payload)?;
        let delegation = self.delegated_task_fence();
        super::tasks::RemoteFence::refuse_unfenced(principal)?;
        self.ensure_committed_reads()?;
        if delegation.is_none()
            && let Some(value) = super::tasks::replay::<TaskMutationResponse>(
                &self.connection,
                &request.id,
                principal,
                "task.cancel",
                &digest,
            )?
        {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| {
            let verified_scope = delegation
                .as_ref()
                .map(|fence| fence.verify_tx(tx, "task.cancel", &payload))
                .transpose()?;
            let replayed = if let Some(fence) = &delegation {
                fence.replay::<TaskMutationResponse>(tx, &request.id, "task.cancel", &digest)?
            } else {
                super::tasks::replay::<TaskMutationResponse>(
                    tx,
                    &request.id,
                    principal,
                    "task.cancel",
                    &digest,
                )?
            };
            if let Some(value) = replayed {
                return Ok(Change::without_events(value));
            }
            if let Some(verified) = &verified_scope {
                verified.require_fresh_tx(tx)?;
            }
            if super::command_binding(tx, &request.id)?.is_some()
                || super::write_exists(tx, &request.id)?
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task operation id is already bound to another mutation",
                ));
            }
            super::ensure_no_digest_id(
                tx,
                &request.id,
                "Task operation id is bound to a completion digest",
            )?;
            validate_id_age(&request.id, now)?;
            let receipt_principal = delegation
                .as_ref()
                .map_or(principal, |fence| fence.receipt_principal("task.cancel"));
            let verified_delegation = delegation.as_ref().zip(verified_scope);
            // Like other Task operations, reserve the ID for every write path.
            super::insert_write_tx(
                tx,
                &request.id,
                receipt_principal,
                "task.cancel",
                &digest,
                "null",
                now,
            )?;
            let control = match verified_delegation {
                Some(_) => None,
                None => {
                    super::tasks::task_control_context(tx, principal, "task.cancel", &payload)?
                }
            };
            let audit = |value: &TaskMutationResponse, pending: bool| {
                verified_delegation
                    .as_ref()
                    .map(|(fence, scope)| {
                        let outcome = json!({"task_id": &value.task_id, "status": value.status, "pending": pending});
                        fence.audit_tx(tx, now, &request.id, "task.cancel", &scope.primary_project, outcome)
                    })
                    .transpose()
            };
            let state = load_task_execution_state_on(tx, &request.task_id)?;
            if state.rev != request.expected_rev {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    "Task revision changed before cancellation",
                ));
            }
            let task = &request.task_id;
            let mut events = owner_control::cancel_tx(tx, &state, &request.id, &request.reason, now)?;
            let summary = task_summary(tx, task)?;
            if summary.status == TaskStatus::Cancelled {
                adoption::remove_pending_adoption_tx(tx, task)?;
            }
            let value = TaskMutationResponse {
                id: request.id.clone(),
                task_id: task.clone(),
                rev: summary.rev,
                status: summary.status,
                held_reason: summary.held_reason,
                plan_ready: summary.plan_ready,
                edit_disposition: None,
            };
            super::tasks::insert_task_admission_tx(
                tx,
                &request.id,
                receipt_principal,
                "task.cancel",
                &digest,
                &request.task_id,
                &value,
                now,
            )?;
            super::tasks::record_task_control_tx(
                tx,
                control,
                principal,
                "task.cancel",
                &digest,
                payload,
                policy,
                &value,
                &events,
                now,
                None,
                None,
            )?;
            events.extend(audit(&value, value.status != TaskStatus::Cancelled)?);
            Ok(Change { value, events })
        })
    }
}

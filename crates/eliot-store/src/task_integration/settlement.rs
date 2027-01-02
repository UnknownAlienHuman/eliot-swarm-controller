use super::*;

// Retain the failed publication before projecting each member’s repair wait.
pub(super) fn apply_publication_outcome_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    outcome: IntegrationTaskOutcome,
    now: i64,
) -> Result<core::TaskExecutionState> {
    let transition =
        reduce_task_execution(state, &TaskExecutionEvent::IntegrationSettled { outcome })?;
    if outcome == IntegrationTaskOutcome::Blocked {
        crate::task_attempts::retain_infra_failure_tx(
            tx,
            &state.task_id,
            state.rev,
            crate::tasks::InfraRetryKind::Integration,
            now,
        )?;
    }
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    Ok(transition.state)
}

pub(super) fn reject_for_rework_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    id: &str,
    source: &CommandScope,
    detail: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &state.task_id;
    let (_, definition) = crate::tasks::task_definition_on(tx, task)?;
    set_integration_task_result_tx(tx, task, None)?;
    let event = insert_task_event(
        tx,
        now,
        "task.step_rejected",
        task,
        json!({"task_id":task,"step_id":id,"detail":detail}),
    )?;
    let instruction = crate::task_attempts::rework_instructions_on(tx, source)?
        .ok_or_else(|| stale("Rejected integration lost its executor handover"))?;
    let resume = crate::task_attempts::task_held_resume_on(
        tx,
        state,
        &definition,
        format!("rebuild-rejected-{id}"),
        &instruction,
    )?;
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::IntegrationChecksRejected { resume },
    )?;
    let mut events = crate::task_attempts::persist_task_result_transition_tx(tx, &transition, now)?;
    set_publication_result_tx(tx, task, 0, None, now)?;
    events.push(event);
    Ok(events)
}

pub(super) fn settle_integration_tx(
    tx: &Transaction<'_>,
    id: &str,
    outcome: IntegrationOutcome,
    observed_oid: Option<&str>,
    detail: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    use IntegrationOutcome::*;
    let mut step = read_step(tx, id)?;
    match (outcome, step.phase) {
        (Conflict, IntegrationPhase::MergeTestSending)
            if step.rebuild.is_none()
                && observed_oid.is_some_and(|oid| {
                    core::api::is_git_oid(oid)
                        && oid.len() == step.candidate.base.len()
                        && oid != step.candidate.base
                }) => {}
        (Red, IntegrationPhase::PushPlanned) => {}
        (Red, IntegrationPhase::MergeTestSending)
            if step
                .rebuild
                .as_ref()
                .is_some_and(|r| observed_oid == Some(&r.base)) => {}
        (
            Published | NotSent | Unknown | OriginUnreadable | AccessUnknown,
            IntegrationPhase::PushSending | IntegrationPhase::PushUnknown,
        )
        | (
            LeaseLost,
            IntegrationPhase::PushPlanned
            | IntegrationPhase::PushSending
            | IntegrationPhase::PushUnknown,
        )
        | (
            Unexpected | Rejected,
            IntegrationPhase::MergeTestPlanned
            | IntegrationPhase::MergeTestSending
            | IntegrationPhase::SquashPlanned
            | IntegrationPhase::SquashSending
            | IntegrationPhase::PushPlanned
            | IntegrationPhase::BranchPlanned
            | IntegrationPhase::PrPlanned,
        ) => {}
        _ => {
            return Err(stale(
                "Publication outcome does not match its journal state",
            ));
        }
    }
    // A controller pass can find the interruption already committed. Only
    // the original frozen run with settled custody can be replaced.
    if outcome == Unexpected
        && step
            .rebuild
            .as_ref()
            .is_some_and(|r| observed_oid == Some(&r.base))
        && !integration_control_pending(tx, &step.candidate.author.task)?
    {
        if !matches!(step.check_work(tx)?, TaskCheckStep::Missing(_)) {
            return Ok(Vec::new());
        }
        if let Some(events) = discard_changed_train_tx(tx, &step, now)? {
            return Ok(events);
        }
        if let Some(event) = retry_rebuild_check(tx, &mut step, now)? {
            return Ok(vec![event]);
        }
    }
    let task = &step.candidate.author.task;
    if matches!(outcome, Red | Rejected)
        && step
            .candidate
            .train
            .as_ref()
            .is_some_and(|t| t.members.len() > 1)
    {
        return release_train_tx(tx, &step, true, detail, now);
    }
    let state = load_task_execution_state_on(tx, task)?;
    if state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen {
        return Err(stale(
            "Publication no longer matches Task revision and generation",
        ));
    }
    if matches!(outcome, Unknown | OriginUnreadable | AccessUnknown) {
        if state.status == TaskStatus::Held {
            observe_held_push_tx(tx, params![id, observed_oid, now, outcome == AccessUnknown])?;
            if outcome == AccessUnknown {
                sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
            }
            return Ok(Vec::new());
        }
        if outcome == OriginUnreadable {
            advance(
                tx,
                StepFrom::MainPending,
                "unknown",
                "outcome='remote_unreadable'",
                params![id],
            )?;
            sync_task_wait_tx(tx, task, Some("integration_origin_unreadable"), now)?;
            return Ok(Vec::new());
        }
    }
    if outcome == NotSent && observed_oid != Some(step.candidate.base.as_str())
        || outcome == Published
            && (!observed_oid.is_some_and(core::api::is_git_oid)
                || !step.new_oid.as_deref().is_some_and(core::api::is_git_oid))
    {
        return Err(stale(
            "Publication readback does not identify the required Git objects",
        ));
    }
    let (phase, name, event_kind, result) = match outcome {
        Published => (
            "done",
            "published",
            "task.step_merged",
            IntegrationTaskOutcome::Published,
        ),
        LeaseLost => (
            "failed",
            "lease_lost",
            "task.step_lease_lost",
            IntegrationTaskOutcome::LeaseLost,
        ),
        Unknown | OriginUnreadable => (
            "unknown",
            "unknown",
            "task.step_unknown",
            IntegrationTaskOutcome::Unknown,
        ),
        AccessUnknown => (
            "unknown",
            "access_unknown",
            "task.step_unknown",
            IntegrationTaskOutcome::Unknown,
        ),
        Unexpected => (
            "failed",
            "unexpected",
            "task.step_unexpected",
            IntegrationTaskOutcome::Blocked,
        ),
        Conflict | Red | Rejected => {
            let reason = match outcome {
                Conflict => "conflict",
                Red => "red",
                _ => "rejected",
            };
            (
                "failed",
                reason,
                "task.step_rejected",
                IntegrationTaskOutcome::Rejected,
            )
        }
        NotSent => (
            "failed",
            "not_sent",
            "task.integration_not_sent",
            IntegrationTaskOutcome::Blocked,
        ),
    };
    let from = if step.phase.effect_pending() {
        StepFrom::MainPending
    } else {
        StepFrom::Unsent
    };
    advance(
        tx,
        from,
        phase,
        "outcome=?2,observed_oid=?3,updated_at=?4",
        params![id, name, observed_oid, now],
    )?;
    if matches!(
        step.phase,
        IntegrationPhase::PushSending | IntegrationPhase::PushUnknown
    ) && let Some(train) = &step.candidate.train
    {
        let events = settle_train_tx(tx, &step, train, result, event_kind, now)?;
        if outcome == AccessUnknown {
            sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
        }
        return Ok(events);
    }
    if !matches!(
        outcome,
        Published | Unknown | OriginUnreadable | AccessUnknown
    ) && integration_control_pending(tx, task)?
    {
        return finish_cancelled_preparation(tx, &step, now);
    }
    // Only rework discards the Candidate. A retry after NotSent or
    // Unexpected revalidates the same approval at normal admission.
    if matches!(outcome, Conflict | Red | Rejected) {
        let mut gate_events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
        if outcome == Red {
            for run in &step.rebuild_checks {
                if let Some(prior) = crate::check_runs::prior_matching_check_failure_on(tx, run)? {
                    let scope = &step.candidate.author;
                    set_integration_task_result_tx(tx, task, None)?;
                    let finding = crate::task_attempts::rework_instructions_on(tx, scope)?;
                    let event = insert_task_event(
                        tx,
                        now,
                        "task.step_rejected",
                        task,
                        json!({"task_id":task,"step_id":id,"check_run_id":run,"prior_check_run_id":prior,"detail":finding}),
                    )?;
                    let transition = reduce_task_execution(
                        &state,
                        &TaskExecutionEvent::IntegrationChecksRepeated,
                    )?;
                    apply_task_execution_state_tx(tx, &transition.state, now)?;
                    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
                    set_publication_result_tx(tx, task, 0, None, now)?;
                    gate_events.extend(crate::task_attempts::enter_task_analysis_tx(
                        tx, scope, &event, now,
                    )?);
                    gate_events.push(event);
                    return Ok(gate_events);
                }
            }
        }
        gate_events.extend(reject_for_rework_tx(
            tx,
            &state,
            id,
            &step.candidate.author,
            detail.unwrap_or_default(),
            now,
        )?);
        supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
        return Ok(gate_events);
    }
    let mut data = json!({"task_id":task,"step_id":id});
    if let Some(detail) = detail {
        data["detail"] = json!(detail);
    }
    let event = insert_task_event(tx, now, event_kind, task, data)?;
    let status = apply_publication_outcome_tx(tx, &state, result, now)?.status;
    if outcome == AccessUnknown {
        sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
    }
    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
    let ticket = if status == TaskStatus::Queued {
        event.seq
    } else {
        0
    };
    let merged = (outcome == Published)
        .then_some(step.new_oid.as_deref())
        .flatten();
    set_publication_result_tx(tx, task, ticket, merged, now)?;
    let mut events = vec![event];
    if outcome == Published {
        events.extend(settle_deferred_integration_controls_tx(
            tx, task, true, now,
        )?);
    }
    Ok(events)
}

pub(super) fn push_evidence(
    conn: &Connection,
    step: &TaskIntegrationStep,
    observed_at: Option<i64>,
    now: i64,
) -> Result<Value> {
    let mut admissions = verify_admission(conn, &step.candidate, &step.transport)?;
    admissions["merge_forge_step"] = json!(verify_forge_predecessor(conn, step)?);
    if let Some(ci) = external_ci_policy_on(conn, step)? {
        let timestamp = Some(
            observed_at
                .filter(|observed| {
                    now >= *observed && now.saturating_sub(*observed) < EXTERNAL_CI_POLL_MS
                })
                .ok_or_else(|| {
                    ci_stale("External CI requires a current exact readback")
                        .with_where("publication.admission.refresh_ci")
                })?,
        );
        let checks = passing_external_ci_on(
            conn,
            &step.candidate.author,
            &ci.scope,
            &ci.requirements,
            timestamp,
        )?;
        admissions["ci_check_runs"] =
            json!(checks.iter().map(|check| &check.id).collect::<Vec<_>>());
        admissions["merge_ci_receipts"] = json!(checks);
    }
    Ok(admissions)
}

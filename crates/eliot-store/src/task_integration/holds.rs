//! Publication admission for a queued Candidate or a provably unsent Step.
use super::*;

impl Store {
    /// Restore settled local checks once. Any stale rebuild falls through to
    /// the migration's ordinary unsent retry without retaining partial changes.
    pub(crate) fn migrate_interrupted_rebuilds_tx(tx: &Transaction<'_>, now: i64) -> Result<()> {
        let candidates = {
            let mut statement = db!(tx.prepare(
                "SELECT s.id,t.id,c.id FROM integration_steps s JOIN tasks t ON t.id=s.task_id
                 JOIN json_each(s.admissions,'$.check_runs') r
                 JOIN check_runs c ON c.id=r.value AND c.task_id=t.id AND c.rev=t.rev AND c.gen=t.gen
                 WHERE s.kind='merge_test' AND s.state='failed' AND s.outcome='unexpected'
                   AND t.status='held' AND t.held_reason='integration_unexpected'
                   AND s.sender_started=0 AND s.sender_armed=0 AND s.sender_process IS NULL
                   AND s.rev=t.rev AND s.gen=t.gen AND s.updated_at=t.updated_at
                   AND c.detector_fingerprint='integration' AND c.status='error' AND c.reason=?1
                   AND json_extract(c.local_receipt,'$.cleanup_pending')=0
                   AND json_extract(c.local_receipt,'$.completed.Error')=?1
                   AND NOT EXISTS (SELECT 1 FROM integration_steps newer
                       WHERE newer.task_id=s.task_id AND newer.rev=s.rev AND newer.gen=s.gen AND newer.id>s.id)
                 ORDER BY s.updated_at,s.id",
            ));
            let rows = db!(
                statement.query_map([crate::check_runs::CHECK_INTERRUPTED], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
            );
            db!(rows.collect::<rusqlite::Result<Vec<_>>>())
        };
        for (id, task, interrupted) in candidates {
            db!(tx.execute_batch("SAVEPOINT rebuild"));
            let recovered = (|| -> Result<()> {
                let state = load_task_execution_state_on(tx, &task)?;
                let active = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps active, integration_steps original
                     WHERE original.id=?1 AND active.common_dir=original.common_dir AND active.kind<>'cleanup'
                       AND active.state IN ('planned','sending','unknown')
                       AND NOT (active.kind='push_main' AND active.state='planned' AND active.outcome IS 'gate_wait'))",
                    [&id], |row| row.get::<_, bool>(0),
                ));
                if active
                    || state.status != TaskStatus::Held
                    || integration_control_pending(tx, &task)?
                {
                    return Ok(());
                }
                let transition =
                    reduce_task_execution(&state, &TaskExecutionEvent::IntegrationChecksRecovered)?;
                apply_task_execution_state_tx(tx, &transition.state, now)?;
                reopen_rebuild_tx(tx, &id)?;
                let mut step = read_step(tx, &id)?;
                // Entering Held cleared the ticket. Restore a train's frozen
                // head before verifying its prefix, or give a solo retry the
                // recovery event's ticket below.
                if let Some(head) = step
                    .candidate
                    .train
                    .as_ref()
                    .and_then(|t| t.members.first())
                {
                    set_publication_result_tx(tx, &task, head.ticket, None)?;
                }
                verify_admission(tx, &step.candidate, &step.transport)?;
                restore_unsent_rebuild_checks_tx(
                    tx,
                    &rebuild_scope(&step),
                    &step.rebuild_checks,
                    &interrupted,
                )?;
                let event = retry_rebuild_check(tx, &mut step, &interrupted, now)?
                    .ok_or_else(|| stale("The interrupted rebuild check has no settled custody"))?;
                if step.candidate.train.is_none() {
                    set_publication_result_tx(tx, &task, event.seq, None)?;
                }
                Ok(())
            })();
            if let Err(error) = recovered {
                if !matches!(
                    error.code,
                    ErrorCode::StaleSubject
                        | ErrorCode::NotAllowed
                        | ErrorCode::NotFound
                        | ErrorCode::Unsupported
                        | ErrorCode::SourceIntegrity
                ) {
                    return Err(error);
                }
                db!(tx.execute_batch("ROLLBACK TO rebuild"));
            }
            db!(tx.execute_batch("RELEASE rebuild"));
        }
        Ok(())
    }

    pub fn hold_unsent_publication(
        &mut self,
        id: &str,
        reason: &str,
        error: &Error,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| hold_publication_tx(tx, &read_step(tx, id)?, reason, error, now))
    }

    /// Last-resort projection for a worker that could not even decode its Step.
    /// Only journal columns can prove absence of a sender in that case.
    pub fn record_publication_failure(
        &mut self,
        id: &str,
        reason: Option<&str>,
        error: &Error,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let row = db!(tx.query_row(
                "SELECT s.task_id,
                    (s.state='planned' OR (s.state='sending' AND s.kind IN ('merge_test','squash')))
                    AND s.sender_started=0 AND s.sender_armed=0 AND s.sender_process IS NULL
                    AND s.outcome IS NOT 'remote_unreadable' AND s.outcome IS NOT 'gate_wait'
                    AND NOT EXISTS (SELECT 1 FROM check_runs c WHERE c.task_id=s.task_id
                        AND c.rev=s.rev AND c.gen=s.gen AND c.status='running')
                 FROM integration_steps s JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen
                 WHERE s.id=?1 AND s.kind<>'cleanup' AND s.state IN ('planned','sending','unknown')",
                [id], |row| Ok((row.get::<_,String>(0)?, row.get::<_,bool>(1)?))
            ).optional());
            let Some((task, unsent)) = row else { return Ok(Vec::new()) };
            if !unsent {
                sync_task_wait_tx(tx, &task, Some("integration_readback"), now)?;
                return Ok(Vec::new());
            }
            let Some(reason) = reason else { return Ok(Vec::new()) };
            let decode_error = match read_step(tx,id) {
                Ok(step) => {
                    if matches!(reason, "integration_target_access" | "integration_origin_unreadable") {
                        sync_task_wait_tx(tx, &task, Some(reason), now)?;
                        return Ok(Vec::new());
                    }
                    return hold_publication_tx(tx, &step, reason, error, now);
                }
                Err(error) if error.code == ErrorCode::SourceIntegrity => error,
                Err(error) => return Err(error),
            };
            let mut events: Vec<_> = supersede_gate_tx(tx, &task, now)?.into_iter().collect();
            record_push_outcome_tx(tx, params![id, "failed", "integration_preflight", Option::<String>::None, now])?;
            crate::check_runs::close_external_ci_tx(tx, &task, id, now, false)?;
            if integration_control_pending(tx, &task)? {
                events.extend(settle_deferred_integration_controls_tx(tx, &task, false, now)?);
            } else {
                events.push(block_task_tx(tx, &task, Some(id), "integration_preflight", &decode_error, now)?);
            }
            Ok(events)
        })
    }

    /// A hint can outlive its ticket. Even an unreadable candidate must still
    /// be the drained head in this transaction before recording a verdict.
    /// None means this same head retains a remote wait. A stale hint returns
    /// an empty event list so the worker immediately re-reads the FIFO.
    pub fn wait_for_publication_preflight(
        &mut self,
        task: &str,
        attempted: Option<(&TaskPublicationCandidate, i64)>,
        ticket: Option<i64>,
        reason: &str,
        error: &Error,
        now: i64,
    ) -> Result<Option<Vec<Event>>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(head) = queued_publication_ticket_on(tx, task)? else {
                return Ok(Some(Vec::new()));
            };
            if ticket.is_some_and(|ticket| ticket != head) {
                return Ok(Some(Vec::new()));
            }
            // Settings may have changed while the worker verified the checkout
            // or resolved the helper. A failure belongs to that attempt only.
            match (attempted, current_candidate(tx, task)) {
                (Some((expected, attempted_rev)), Ok(current)) if expected == &current => {
                    if integration_control_pending(tx, task)? {
                        return Ok(Some(Vec::new()));
                    }
                    let (revision, workflow) = accepted_task_workflow(tx)?;
                    if current.workflow_rev < revision {
                        let event = recheck_workflow_tx(tx, &current, revision, &workflow, now)?;
                        return Ok(Some(vec![event]));
                    }
                    if crate::projects::publication_revision(
                        tx,
                        &task_summary(tx, task)?.project_id,
                    )?
                    .is_some_and(|since| attempted_rev < since)
                    {
                        return Ok(Some(Vec::new()));
                    }
                }
                (None, Err(current)) if current.code == error.code => {}
                _ => return Ok(Some(Vec::new())),
            }
            if matches!(
                reason,
                "integration_target_access" | "integration_origin_unreadable"
            ) {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
                return Ok(None);
            }
            Ok(Some(vec![block_task_tx(
                tx, task, None, reason, error, now,
            )?]))
        })
    }
}

pub(super) fn readmit_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if integration_control_pending(tx, task)?
        || crate::tasks::task_has_open_integration_tx(tx, task)?
        || crate::tasks::task_infra_custody_open_on(tx, task)?
    {
        return Ok(());
    }
    let state = load_task_execution_state_on(tx, task)?;
    if Store::publication_resume_target_on(tx, &state)? != TaskStatus::Queued {
        crate::tasks::record_publication_inputs_tx(tx, task)?;
        return Ok(());
    }
    let transition = reduce_task_execution(&state, &TaskExecutionEvent::PublicationInputsChanged)?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    let event = insert_task_event(
        tx,
        now,
        "task.publication_requeued",
        task,
        json!({"task_id":task}),
    )?;
    set_publication_result_tx(tx, task, event.seq, None)?;
    events.push(event);
    let candidate = current_candidate(tx, task)?;
    let (revision, workflow) = accepted_task_workflow(tx)?;
    if candidate.workflow_rev < revision {
        events.push(recheck_workflow_tx(
            tx, &candidate, revision, &workflow, now,
        )?);
    }
    Ok(())
}

fn recheck_workflow_tx(
    tx: &Transaction<'_>,
    candidate: &TaskPublicationCandidate,
    revision: i64,
    workflow: &core::api::WorkflowDefinition,
    now: i64,
) -> Result<Event> {
    let scope = &candidate.author;
    let task = &scope.task;
    let state = load_task_execution_state_on(tx, task)?;
    let author = crate::task_attempts::load_task_attempt_on(tx, task, scope.attempt_id.clone())?
        .ok_or_else(|| stale("Missing Candidate author"))?;
    scope.validate_for(&author)?;
    let mut transition =
        reduce_task_execution(&state, &TaskExecutionEvent::PublicationRecheck { author })?;
    let previous = crate::definitions::workflow_at_revision(tx, candidate.workflow_rev)?;
    let review = if previous.as_ref().is_some_and(|old| {
        old.review == workflow.review && old.gate.accept_review == workflow.gate.accept_review
    }) {
        publication_review_on(tx, candidate)?.map(|evidence| evidence.receipt)
    } else {
        None
    };
    let (result, complete) =
        match crate::check_runs::recheck_change_tx(tx, task, revision, previous.as_ref(), workflow)
        {
            Ok(result) => result,
            // An unsupported command or an incompatible bound Goal check still
            // needs a corrected definition. Never fall back to the old evidence.
            Err(error) if error.code == ErrorCode::Unsupported => {
                return block_task_tx(tx, task, None, "integration_preflight", &error, now);
            }
            Err(error) => return Err(error),
        };
    crate::tasks::store_recheck_tx(tx, scope, revision, &result, review.as_ref())?;
    if complete {
        // No worker will settle a final run. Apply the normal green transition
        // here so a policy-only edit can still require a new review.
        let outcome =
            if review.is_none() && (workflow.checks.is_empty() || task_summary(tx, task)?.review) {
                core::TaskCheckTransition::GreenReview
            } else {
                core::TaskCheckTransition::GreenQueue
            };
        transition = reduce_task_execution(
            &transition.state,
            &TaskExecutionEvent::ChecksSettled {
                scope: scope.clone(),
                outcome,
                continuation: None,
            },
        )?;
    }
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    if !complete {
        sync_task_wait_tx(tx, task, Some("integration_workflow_changed"), now)?;
    }
    insert_task_event(
        tx,
        now,
        "task.workflow_recheck",
        task,
        json!({
            "scope":scope,"previous_workflow_rev":candidate.workflow_rev,
            "workflow_rev":revision,"carried_review":review,
        }),
    )
}

pub(super) fn block_task_tx(
    tx: &Transaction<'_>,
    task: &str,
    step: Option<&str>,
    reason: &str,
    error: &Error,
    now: i64,
) -> Result<Event> {
    let state = load_task_execution_state_on(tx, task)?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::PublicationBlocked {
            reason: reason.to_owned(),
        },
    )?;
    let (workflow_rev, registration_rev, candidate_workflow_rev, publication_rev) =
        crate::tasks::record_publication_inputs_tx(tx, task)?;
    // The state transition materializes the Owner wait from this same event.
    let event = insert_task_event(
        tx,
        now,
        "task.publication_blocked",
        task,
        json!({"task_id":task,"step_id":step,"reason":reason,"rev":state.rev,"gen":state.r#gen,
               "error_code":error.code,"error_message":error.message,"error_where":error.failure_where,
               "workflow_rev":workflow_rev,"registration_rev":registration_rev,
               "candidate_workflow_rev":candidate_workflow_rev,"publication_rev":publication_rev}),
    )?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    Ok(event)
}

pub(super) fn hold_publication_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    reason: &str,
    error: &Error,
    now: i64,
) -> Result<Vec<Event>> {
    if step.phase.effect_pending()
        || step.sender_started
        || step.sender_armed
        || step.sender_process.is_some()
    {
        return Err(stale("An authorized sender requires publication readback"));
    }
    let task = &step.candidate.author.task;
    let summary = task_summary(tx, task)?;
    if summary.rev != step.candidate.author.rev || summary.r#gen != step.candidate.author.r#gen {
        return Err(stale("Publication verdict has a stale Task subject"));
    }
    if step.phase == IntegrationPhase::PushPlanned {
        crate::check_runs::close_external_ci_tx(
            tx,
            task,
            &step.id,
            now,
            reason == "integration_ci_deadline",
        )?;
    }
    if let Some(events) = cancel_preparation_tx(tx, step, now)? {
        return Ok(events);
    }
    if step.rebuild.is_some()
        && matches!(
            integration_check_work_on(tx, &rebuild_scope(step), &step.rebuild_checks, step.candidate.workflow_rev)?,
            TaskCheckStep::Run(run) if run.running
        )
    {
        // Local custody must be reconciled by the check worker.
        sync_task_wait_tx(tx, task, Some("integration_preparing"), now)?;
        return Ok(Vec::new());
    }
    // A changed FIFO prefix also invalidates a train with the same workflow.
    if reason == "integration_workflow_changed"
        || step.candidate.workflow_rev < accepted_task_workflow(tx)?.0
        || crate::projects::publication_revision(tx, &summary.project_id)?
            .is_some_and(|since| step.transport.registration_revision < since)
    {
        return requalify_tx(tx, &step.id, "queued", now);
    }
    let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
    if step.origin_wait_expired {
        // This is the pre-send origin wait only. No sender ever owned the Step.
        let state = load_task_execution_state_on(tx, task)?;
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::ReconciledStep,
            },
        )?;
        apply_task_execution_state_tx(tx, &transition.state, now)?;
    }
    record_push_outcome_tx(
        tx,
        params![step.id, "failed", reason, Option::<String>::None, now],
    )?;
    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
    if reason == "integration_ci_deadline" {
        settlement::apply_publication_outcome_tx(
            tx,
            &load_task_execution_state_on(tx, task)?,
            IntegrationTaskOutcome::RetryExhausted,
            now,
        )?;
        events.push(insert_task_event(
            tx,
            now,
            "task.integration_ci_deadline",
            task,
            json!({"task_id":task,"step_id":step.id,"error_code":error.code,"error_message":error.message}),
        )?);
    } else {
        events.push(block_task_tx(tx, task, Some(&step.id), reason, error, now)?);
    }
    Ok(events)
}

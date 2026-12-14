//! Terminal verdicts for a queued Candidate or a provably unsent Step.
use super::*;

const CHANGED_INPUTS: &str = "SELECT t.id,e.seq FROM tasks t
             JOIN events e ON e.seq=(
                SELECT seq FROM events WHERE kind='task.publication_blocked'
                 AND json_extract(data,'$.task_id')=t.id ORDER BY seq DESC LIMIT 1)
             JOIN project_registrations p ON p.id=t.project_id
             WHERE t.status='held' AND t.held_reason GLOB 'integration_*'
               AND t.held_reason=json_extract(e.data,'$.reason')
               AND t.rev=json_extract(e.data,'$.rev') AND t.gen=json_extract(e.data,'$.gen')
               AND ((t.held_reason IN ('integration_preflight','integration_target_configuration')
                     AND json_type(e.data,'$.publication_rev') IS NULL)
                 OR COALESCE(json_extract(e.data,'$.publication_rev'),json_extract(e.data,'$.registration_rev'))
                    IS NOT COALESCE(p.publication_since,p.revision)
                 OR json_extract(e.data,'$.workflow_rev') IS NOT
                    (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow'))";

impl Store {
    /// Reopen a rebuild that an older release held after resolving the
    /// interrupted local check. An edited, superseded or occupied subject stays held.
    pub fn recover_held_rebuilds(&mut self, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let candidates = {
            let mut statement = db!(self.connection.prepare_cached(
                "SELECT s.id,t.id,c.id FROM integration_steps s JOIN tasks t ON t.id=s.task_id
                 JOIN json_each(s.admissions,'$.check_runs') r
                 JOIN check_runs c ON c.id=r.value AND c.task_id=t.id AND c.rev=t.rev AND c.gen=t.gen
                 WHERE s.kind='merge_test' AND s.state='failed' AND s.outcome='unexpected'
                   AND t.status='held' AND t.held_reason='integration_unexpected'
                   AND s.rev=t.rev AND s.gen=t.gen AND s.updated_at=t.updated_at
                   AND c.detector_fingerprint='integration' AND c.status='error' AND c.reason=?1
                   AND json_extract(c.local_receipt,'$.cleanup_pending')=0
                   AND json_extract(c.local_receipt,'$.completed.Error')=?1
                   AND NOT EXISTS (SELECT 1 FROM integration_steps newer
                       WHERE newer.task_id=s.task_id AND newer.rev=s.rev AND newer.gen=s.gen AND newer.id>s.id)
                   AND NOT EXISTS (SELECT 1 FROM integration_steps active WHERE active.common_dir=s.common_dir
                       AND active.kind<>'cleanup' AND active.state IN ('planned','sending','unknown')
                       AND NOT (active.kind='push_main' AND active.state='planned' AND active.outcome IS 'gate_wait'))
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
        let mut events = Vec::new();
        for (id, task, interrupted) in candidates {
            let recovered = self.task_write(|tx| {
                let state = load_task_execution_state_on(tx, &task)?;
                let active = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps active, integration_steps original
                     WHERE original.id=?1 AND active.common_dir=original.common_dir AND active.kind<>'cleanup'
                       AND active.state IN ('planned','sending','unknown')
                       AND NOT (active.kind='push_main' AND active.state='planned' AND active.outcome IS 'gate_wait'))",
                    [&id], |row| row.get::<_, bool>(0),
                ));
                if active || integration_control_pending(tx, &task)? {
                    return Ok(None);
                }
                let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationChecksRecovered)?;
                apply_task_execution_state_tx(tx, &transition.state, now)?;
                reopen_rebuild_tx(tx, &id)?;
                let mut step = read_step(tx, &id)?;
                // Entering Held cleared the ticket. Restore a train's frozen
                // head before verifying its prefix, or give a solo retry the
                // recovery event's ticket below.
                if let Some(head) = step.candidate.train.as_ref().and_then(|t| t.members.first()) {
                    set_publication_result_tx(tx, &task, head.ticket, None)?;
                }
                verify_admission(tx, &step.candidate, &step.transport)?;
                restore_unsent_rebuild_checks_tx(tx, &rebuild_scope(&step), &step.rebuild_checks, &interrupted)?;
                let event = retry_rebuild_check(tx, &mut step, &interrupted, now)?
                    .ok_or_else(|| stale("The interrupted rebuild check has no settled custody"))?;
                if step.candidate.train.is_none() {
                    set_publication_result_tx(tx, &task, event.seq, None)?;
                }
                Ok(Some(event))
            });
            match recovered {
                Ok(Some(event)) => events.push(event),
                Ok(None) => {}
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::StaleSubject
                            | ErrorCode::NotAllowed
                            | ErrorCode::NotFound
                            | ErrorCode::Unsupported
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(events)
    }

    /// Legacy preflight verdicts recorded the registration at failure, which
    /// could already be newer than the attempted admission. Retry once.
    pub fn changed_publication_inputs(&self) -> Result<Vec<(String, i64)>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self
            .connection
            .prepare_cached(&format!("{CHANGED_INPUTS} ORDER BY e.seq")));
        let rows = db!(statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))));
        Ok(db!(rows.collect::<rusqlite::Result<Vec<_>>>()))
    }

    pub(crate) fn pending_publication_recheck_on(
        conn: &Connection,
        task: &str,
    ) -> Result<Option<i64>> {
        Ok(db!(conn
            .query_row(&format!("{CHANGED_INPUTS} AND t.id=?1"), [task], |row| row
                .get(1))
            .optional()))
    }

    pub fn recheck_publication_inputs(
        &mut self,
        task: &str,
        seq: i64,
        now: i64,
    ) -> Result<Option<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            if Self::pending_publication_recheck_on(tx, task)? != Some(seq)
                || integration_control_pending(tx, task)?
                || crate::tasks::task_has_open_integration_tx(tx, task)?
                || crate::tasks::task_infra_custody_open_on(tx, task)?
            {
                return Ok(None);
            }
            let state = load_task_execution_state_on(tx, task)?;
            if Self::publication_resume_target_on(tx, &state)? != TaskStatus::Queued {
                // Record the inputs just checked so this Task does not retry
                // the same missing evidence on every scheduler pass.
                let reason = state
                    .held_reason
                    .as_deref()
                    .ok_or_else(|| stale("Missing publication hold"))?;
                return blocked_event_tx(tx, &state, None, reason, now).map(Some);
            }
            let transition =
                reduce_task_execution(&state, &TaskExecutionEvent::PublicationInputsChanged)?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = insert_task_event(
                tx,
                now,
                "task.publication_requeued",
                task,
                json!({"task_id":task,"verdict_seq":seq}),
            )?;
            set_publication_result_tx(tx, task, event.seq, None)?;
            Ok(Some(event))
        })
    }

    pub fn hold_unsent_publication(
        &mut self,
        id: &str,
        reason: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| hold_publication_tx(tx, &read_step(tx, id)?, reason, now))
    }

    /// Last-resort projection for a worker that could not even decode its Step.
    /// Only journal columns can prove absence of a sender in that case.
    pub fn record_publication_failure(
        &mut self,
        id: &str,
        reason: &str,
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
            if let Ok(step) = read_step(tx,id) {
                if matches!(reason, "integration_workflow_changed" | "integration_registration_changed") {
                    return requalify_tx(tx, id, "queued", now);
                }
                if matches!(reason, "integration_target_access" | "integration_origin_unreadable") {
                    sync_task_wait_tx(tx, &task, Some(reason), now)?;
                    return Ok(Vec::new());
                }
                return hold_publication_tx(tx, &step, reason, now);
            }
            let mut events: Vec<_> = supersede_gate_tx(tx, &task, now)?.into_iter().collect();
            record_push_outcome_tx(tx, params![id, "failed", "unexpected", Option::<String>::None, now])?;
            crate::check_runs::close_external_ci_tx(tx, &task, id, now, false)?;
            if integration_control_pending(tx, &task)? {
                events.extend(settle_deferred_integration_controls_tx(tx, &task, false, now)?);
            } else {
                events.push(block_task_tx(tx, &task, Some(id), "integration_unexpected", now)?);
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
                    if reason == "integration_workflow_changed"
                        || crate::projects::publication_revision(
                            tx,
                            &task_summary(tx, task)?.project_id,
                        )?
                        .is_some_and(|since| attempted_rev < since)
                    {
                        let (revision, workflow) = accepted_task_workflow(tx)?;
                        if current.workflow_rev < revision {
                            let event =
                                recheck_workflow_tx(tx, &current, revision, &workflow, now)?;
                            return Ok(Some(vec![event]));
                        }
                        // Re-freeze only the target. Keep the checks and ticket.
                        return Ok(Some(Vec::new()));
                    }
                }
                (None, Err(_)) => {}
                _ => return Ok(Some(Vec::new())),
            }
            if matches!(
                reason,
                "integration_target_access" | "integration_origin_unreadable"
            ) {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
                return Ok(None);
            }
            Ok(Some(vec![block_task_tx(tx, task, None, reason, now)?]))
        })
    }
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
                return block_task_tx(tx, task, None, "integration_preflight", now);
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
    now: i64,
) -> Result<Event> {
    let state = load_task_execution_state_on(tx, task)?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::PublicationBlocked {
            reason: reason.to_owned(),
        },
    )?;
    // The wait projection reads this verdict's input revisions.
    let event = blocked_event_tx(tx, &state, step, reason, now)?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    Ok(event)
}

fn blocked_event_tx(
    tx: &Transaction<'_>,
    state: &eliot_core::TaskExecutionState,
    step: Option<&str>,
    reason: &str,
    now: i64,
) -> Result<Event> {
    let task = &state.task_id;
    let (workflow_rev, registration_rev, candidate_workflow_rev, publication_rev) = db!(tx.query_row(
        "SELECT (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow'),
            p.revision,json_extract(t.result,'$.workflow_rev'),COALESCE(p.publication_since,p.revision)
         FROM tasks t LEFT JOIN project_registrations p ON p.id=t.project_id WHERE t.id=?1",
        [task],
        |row| Ok((
            row.get::<_, Option<i64>>(0)?,
            row.get::<_, Option<i64>>(1)?,
            row.get::<_, Option<i64>>(2)?,
            row.get::<_, Option<i64>>(3)?
        ))
    ));
    insert_task_event(
        tx,
        now,
        "task.publication_blocked",
        task,
        json!({"task_id":task,"step_id":step,"reason":reason,"rev":state.rev,"gen":state.r#gen,
               "workflow_rev":workflow_rev,"registration_rev":registration_rev,
               "candidate_workflow_rev":candidate_workflow_rev,"publication_rev":publication_rev}),
    )
}

pub(super) fn hold_publication_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    reason: &str,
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
    if crate::projects::publication_revision(tx, &summary.project_id)?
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
    events.push(block_task_tx(tx, task, Some(&step.id), reason, now)?);
    Ok(events)
}

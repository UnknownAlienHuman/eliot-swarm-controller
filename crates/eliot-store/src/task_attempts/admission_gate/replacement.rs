//! Executor replacement proposals, custody, gate decisions and reconciliation.

use super::*;

struct PriorExecutor {
    route: AcceptedRouteBinding,
    custody: String,
    quarantined: bool,
}

struct PriorExecutorRow {
    route: String,
    status: String,
    native_work: String,
    workspace: String,
    stop: Option<String>,
    pending_operation: Option<String>,
    workspace_identity: Option<String>,
}

impl Store {
    pub(crate) fn project_task_replacement_wait_on(
        conn: &Connection,
        task: &str,
        wait: &mut core::api::OwnerWait,
    ) -> Result<()> {
        let summary = task_summary(conn, task)?;
        wait.owner_action = None;
        let inspect = format!("Read swarm task get --task-id {task} --section detail for custody.");
        let Some(proposal) = replacement_context_on(conn, task)? else {
            wait.next_step = format!(
                "Swarm is waiting for a current replacement proposal and a drained analyst Attempt. {inspect}"
            );
            return Ok(());
        };
        let attempt = &proposal.prior_attempt_id;
        if prior_executor_on(conn, task, attempt)?.is_none() {
            let blocker = match prior_executor_row_on(conn, task, attempt)? {
                Some(row) => match row.pending_operation {
                    Some(operation) => format!(
                        "Executor Attempt {attempt} has {operation}. Swarm will reconcile that operation."
                    ),
                    None => format!(
                        "Executor Attempt {attempt} is {} and lacks settled stop proof or confirmed absence. Swarm will recheck its custody.",
                        row.status
                    ),
                },
                None => format!(
                    "Executor Attempt {attempt} has no retained custody record for replacement."
                ),
            };
            wait.next_step = format!("{blocker} {inspect}");
            return Ok(());
        }
        let routes = selected_routes_for_task_on(conn, task, &summary.project_id)?;
        let Some((_, route)) = routes.first() else {
            wait.next_step = "Swarm is waiting for an eligible replacement route.".to_owned();
            wait.owner_action =
                Some("Use swarm routes edit to configure an eligible executor route.".to_owned());
            return Ok(());
        };
        if task_route_on_hold(conn, route)? {
            wait.next_step = format!(
                "Replacement route {} has a provider hold. Swarm will recheck it when the hold clears.",
                route.id
            );
        } else {
            wait.next_step = format!(
                "Swarm will reconcile the replacement on route {}. Read swarm task gate --task-id {task} once the gate opens.",
                route.id
            );
        }
        Ok(())
    }
}

pub(super) fn replacement_context_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<ReplacementProposal>> {
    let summary = tasks::task_summary(conn, task)?;
    // While the provider owns continuation its live evidence can change:
    // a repaired source invalidates even a pending fallback Gate.
    if summary.held_reason.as_deref() != Some("provider") {
        if let Some(gate) = read_executor_gate_on(conn, task)?
            && let Some(replacement) = gate.replacement
        {
            return Ok(Some(replacement.proposal));
        }
        if let Some(replacement) = pending_replacement_on(conn, task)?
            && replacement.view.rev == summary.rev
        {
            return Ok(Some(replacement.proposal));
        }
    }
    if summary.status != TaskStatus::Held || summary.mode != TaskMode::Direct {
        return Ok(None);
    }
    match summary.held_reason.as_deref() {
        Some("provider" | REPLACE_WAIT) => {
            // The admission itself is the durable request until a Gate exists.
            // A new revision or generation cannot inherit the Owner's choice.
            if summary.held_reason.as_deref() == Some(REPLACE_WAIT)
                && let Some((id, prior_attempt_id, route_id)) = db!(conn.query_row(
                    "SELECT id,json_extract(receipt,'$.prior_attempt_id'),json_extract(receipt,'$.route_id')
                     FROM task_admissions WHERE task_id=?1 AND method='task.move'
                       AND json_extract(receipt,'$.response.rev')=?2 AND json_extract(receipt,'$.gen')=?3
                     ORDER BY control_seq DESC LIMIT 1",
                    params![task, summary.rev, summary.r#gen],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                ).optional())
            {
                return Ok(Some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::OwnerMove { id, route_id },
                }));
            }
            if let Some((verdict_id, prior_attempt_id)) =
                analysis::replacement_proposal_on(conn, task)?
            {
                return Ok(Some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::Analysis { verdict_id },
                }));
            }
            let Some(prior) = load_task_execution_state_on(conn, task)?
                .current_attempt
                .filter(|a| a.role == AttemptRole::Executor && a.r#gen == summary.r#gen)
            else {
                return Ok(None);
            };
            let prior_attempt_id = prior.id;
            if let Some(refusal) = tasks::task_cyber_policy_wait_on(conn, task)? {
                let hop = !refusal.r#final && refusal.attempt_id == prior_attempt_id;
                return Ok(hop.then_some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::CyberPolicy {
                        refusal_seq: refusal.seq,
                    },
                }));
            }
            // A local refusal is not a provider failure. The repaired
            // profile itself can be the first permitted choice.
            if matches!(
                (prior.status, prior.native_work),
                (AttemptStatus::Parked, NativeWorkEvidence::Observed)
                    | (AttemptStatus::Lost, NativeWorkEvidence::ConfirmedAbsent)
            ) && (summary.held_reason.as_deref() == Some(REPLACE_WAIT)
                || !definitions::route_current(conn, &prior.route_binding)?)
            {
                return Ok(Some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::RouteChanged,
                }));
            }
            if summary.held_reason.as_deref() != Some("provider") {
                return Ok(None);
            }
            let Some((hold_scope, _)) =
                provider_holds::task_route_hold_on(conn, &prior.route_binding, None)?
            else {
                return Ok(None);
            };
            Ok(Some(ReplacementProposal {
                prior_attempt_id,
                reason: ReplacementReason::Provider { hold_scope },
            }))
        }
        _ => Ok(None),
    }
}

fn prior_executor_row_on(
    conn: &Connection,
    task: &str,
    attempt: &str,
) -> Result<Option<PriorExecutorRow>> {
    Ok(db!(conn.query_row(
        "SELECT a.route_binding_json,a.status,a.native_work,c.workspace_state,c.stop_proof_json,
                (SELECT i.kind || ' operation ' || i.op_id || ' in state ' || i.state
                 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id
                   AND (i.state IN ('sending','unknown') OR (i.kind='stop' AND i.state='planned'))
                 ORDER BY i.updated_at DESC,i.op_id LIMIT 1),
                c.workspace_json
         FROM task_attempts a JOIN task_custody_with_workspace c USING(task_id,gen,attempt_id)
         WHERE a.task_id=?1 AND a.attempt_id=?2 AND a.role='executor'",
        params![task,attempt], |r| Ok(PriorExecutorRow {
            route:r.get(0)?,status:r.get(1)?,native_work:r.get(2)?,workspace:r.get(3)?,
            stop:r.get(4)?,pending_operation:r.get(5)?,workspace_identity:r.get(6)?,
        }),
    ).optional()))
}

fn prior_executor_on(
    conn: &Connection,
    task: &str,
    attempt: &str,
) -> Result<Option<PriorExecutor>> {
    let Some(PriorExecutorRow {
        route,
        status,
        native_work,
        workspace,
        stop,
        pending_operation,
        workspace_identity,
    }) = prior_executor_row_on(conn, task, attempt)?
    else {
        return Ok(None);
    };
    // The gate digest includes the serialized string. Re-encode the typed
    // projection in the original field order, omitting absent optional fields.
    let workspace_identity = workspace_identity
        .as_deref()
        .map(decode_runtime_json::<TaskWorkspaceReadback>)
        .transpose()?
        .as_ref()
        .map(encode_json)
        .transpose()?;
    let unresolved = pending_operation.is_some();
    let settled = !unresolved
        && (matches!(status.as_str(), "stopped" | "parked") && stop.is_some()
            || status == "lost" && native_work == "confirmed_absent");
    let quarantined = !settled
        && status == "lost"
        && workspace_identity.is_some()
        && matches!(workspace.as_str(), "reserved" | "unknown" | "ready");
    if !settled && !quarantined {
        return Ok(None);
    }
    Ok(Some(PriorExecutor {
        route: decode_runtime_json(&route)?,
        custody: encode_json(&(
            status,
            native_work,
            workspace,
            workspace_identity,
            stop,
            unresolved,
        ))?,
        quarantined,
    }))
}

fn replacement_basis_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    proposal: &ReplacementProposal,
    route: &AcceptedRouteBinding,
) -> Result<Option<(String, bool)>> {
    let Some(prior) = prior_executor_on(conn, &task.task_id, &proposal.prior_attempt_id)? else {
        return Ok(None);
    };
    let applies = match &proposal.reason {
        ReplacementReason::OwnerMove { .. } | ReplacementReason::RouteChanged => !prior.quarantined,
        ReplacementReason::Provider { hold_scope } => {
            // Once authorized, the replacement owns continuation. A short
            // cooldown expiring between Gate, claim and Start must not strand
            // the successor waiting for the original Hold to reappear.
            task.held_reason.as_deref() != Some("provider")
                || ((prior.quarantined || definitions::route_current(conn, &prior.route)?)
                    && provider_holds::task_route_hold_on(conn, &prior.route, None)?
                        .is_some_and(|(scope, _)| &scope == hold_scope))
        }
        ReplacementReason::CyberPolicy { refusal_seq } => {
            tasks::latest_task_cyber_policy_refusal_on(conn, &task.task_id)?.is_some_and(
                |refusal| {
                    refusal.seq == *refusal_seq
                        && !refusal.r#final
                        && refusal.attempt_id == proposal.prior_attempt_id
                },
            )
        }
        ReplacementReason::Analysis { verdict_id } => db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND rev=?2
               AND gen=(SELECT gen FROM task_attempts WHERE task_id=?1 AND attempt_id=?3)
               AND executor_attempt_id=?3 AND json_extract(verdict,'$.request.id')=?4
               AND json_extract(verdict,'$.request.verdict') IN ('replace','restart_clean'))",
            params![
                task.task_id,
                task.rev,
                proposal.prior_attempt_id,
                verdict_id
            ],
            |row| row.get::<_, bool>(0),
        )),
    };
    if !applies {
        return Ok(None);
    }
    let Some(route_basis) = route_basis_on(conn, task, route, Some(proposal))? else {
        return Ok(None);
    };
    let basis = encode_json(&(task.rev, task.r#gen, proposal, prior.custody, route_basis))?;
    Ok(Some((
        core::task_revision_digest(basis.as_bytes()),
        prior.quarantined,
    )))
}

pub(super) fn replacement_current_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    workflow_rev: i64,
    replacement: &ReplacementAuthority,
) -> Result<bool> {
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &replacement.view.subject else {
        return Ok(false);
    };
    if task.rev != replacement.view.rev
        || task.r#gen != replacement.view.r#gen
        || workflow_rev != replacement.view.workflow_rev
        || task_gate_policy_revision(conn, &task.task_id)? != replacement.view.policy_rev
    {
        return Ok(false);
    }
    Ok(
        replacement_basis_on(conn, task, &replacement.proposal, route_binding)?.is_some_and(
            |(basis, quarantined)| {
                basis == replacement.basis && quarantined == replacement.quarantined
            },
        ),
    )
}

pub(super) fn approved_replacement_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<ReplacementAuthority>> {
    Ok(pending_replacement_on(conn, task)?
        .filter(|replacement| replacement.view.state == TaskGateState::Approved))
}

fn pending_replacement_on(conn: &Connection, task: &str) -> Result<Option<ReplacementAuthority>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT json_extract(counters,'$.executor_replacement') FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    ));
    raw.as_deref().map(decode_runtime_json).transpose()
}

pub(super) fn persist_replacement_authority_tx(
    tx: &Transaction<'_>,
    task: &str,
    authority: Option<&ReplacementAuthority>,
) -> Result<()> {
    let raw = authority.map(encode_json).transpose()?;
    set_executor_replacement_authority_tx(tx, task, raw.as_deref())
}

pub(crate) fn refresh_replacement_for_claim_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    input: &TaskClaimInput,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<ReplacementAuthority>> {
    let Some(mut replacement) = approved_replacement_on(tx, &task.task_id)? else {
        if let Some(event) = analysis::recover_legacy_replacement_tx(tx, task, now)? {
            events.push(event);
        }
        return Ok(None);
    };
    if task.rev != replacement.view.rev {
        persist_replacement_authority_tx(tx, &task.task_id, None)?;
        events.push(task_gate_event(
            tx,
            &replacement.view,
            "task.gate_superseded",
            now,
        )?);
        return Ok(None);
    }
    let (revision, workflow) = tasks::accepted_task_workflow(tx)?;
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &replacement.view.subject else {
        return Err(missing_route());
    };
    let approved_route_scope = route_binding.scope()?;
    let scoped_route = input
        .route_binding
        .as_ref()
        .map(AcceptedRouteBinding::scope)
        .transpose()?;
    if replacement_current_on(tx, task, revision, &replacement)?
        && scoped_route
            .as_ref()
            .is_none_or(|scope| scope == &approved_route_scope)
        && (workflow.gate.replace_executor == "auto" || replacement.decision_id.is_some())
    {
        return Ok(Some(replacement));
    }
    if let Some(gate) = read_executor_gate_on(tx, &task.task_id)? {
        write_claim_gate_tx(tx, &task.task_id, None)?;
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
    }
    events.push(task_gate_event(
        tx,
        &replacement.view,
        "task.gate_superseded",
        now,
    )?);
    replacement.view.state = TaskGateState::Superseded;
    persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    state.status = TaskStatus::Held;
    state.held_reason = Some(REPLACE_WAIT.to_owned());
    tasks::apply_task_execution_state_tx(tx, &state, now)?;
    Ok(None)
}

pub(crate) fn consume_replacement_gate_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    persist_replacement_authority_tx(tx, task, None)
}

pub(super) fn decide_replacement_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    gate: &mut ExecutorGate,
    request: &TaskGateDecisionRequest,
    workflow_rev: i64,
    workflow: &core::api::WorkflowDefinition,
    now: i64,
) -> Result<Vec<Event>> {
    let replacement = gate.replacement.as_mut().ok_or_else(missing_route)?;
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &gate.view.subject else {
        return Err(missing_route());
    };
    if !replacement_has_decision_wait(task, replacement)
        || workflow.gate.replace_executor != "owner"
        || !replacement_current_on(tx, task, workflow_rev, replacement)?
        || (request.reject.is_none() && !replacement_route_can_approve_on(tx, route_binding)?)
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Replacement Gate basis or prior custody changed",
        ));
    }
    gate.view.state = if request.reject.is_some() {
        TaskGateState::Rejected
    } else {
        TaskGateState::Approved
    };
    gate.decision_id = Some(request.id.clone());
    replacement.view = gate.view.clone();
    replacement.decision_id = gate.decision_id.clone();
    let events = if request.reject.is_some() {
        let mut state = load_task_execution_state_on(tx, &task.task_id)?;
        state.held_reason = Some(
            match replacement.proposal.reason {
                ReplacementReason::Provider { .. } | ReplacementReason::CyberPolicy { .. } => {
                    "provider"
                }
                ReplacementReason::Analysis { .. } => "analysis",
                ReplacementReason::OwnerMove { .. } | ReplacementReason::RouteChanged => {
                    REPLACE_WAIT
                }
            }
            .to_owned(),
        );
        tasks::apply_task_execution_state_tx(tx, &state, now)?;
        tasks::sync_task_wait_tx(tx, &task.task_id, Some("replacement_gate_rejected"), now)?;
        write_replacement_gate_tx(tx, &task.task_id, gate)?;
        Vec::new()
    } else {
        let events = authorize_replacement_tx(tx, task, replacement, now)?;
        persist_replacement_authority_tx(tx, &task.task_id, Some(replacement))?;
        set_task_gate_wait_tx(tx, &task.task_id, "replace_executor", None, None)?;
        events
    };
    Ok(events)
}

pub(super) fn replacement_has_decision_wait(
    task: &core::api::TaskSummary,
    replacement: &ReplacementAuthority,
) -> bool {
    task.status == TaskStatus::Held
        && (task.held_reason.as_deref() == Some(REPLACE_WAIT)
            || (replacement.proposal.reason.uses_fallback()
                && task.held_reason.as_deref() == Some("provider")))
}

pub(super) fn replacement_route_can_approve_on(
    conn: &Connection,
    route: &AcceptedRouteBinding,
) -> Result<bool> {
    Ok(definitions::route_current(conn, route)?
        && provider_holds::task_route_hold_on(conn, route, None)?.is_none())
}

fn authorize_replacement_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    replacement: &ReplacementAuthority,
    now: i64,
) -> Result<Vec<Event>> {
    if let ReplacementReason::Analysis { verdict_id } = &replacement.proposal.reason
        && let Some((pending, _)) = analysis::replacement_proposal_on(tx, &task.task_id)?
    {
        if &pending != verdict_id {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Replacement verdict changed",
            ));
        }
        return analysis::apply_replacement_proposal_tx(tx, &task.task_id, verdict_id, now);
    }
    if replacement.proposal.reason.uses_fallback() {
        // The Hold still protects the source route. The new executor is
        // neither waiting for that Hold nor probing it.
        tasks::set_provider_wait_tx(tx, &task.task_id, None)?;
    }
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    state.status = TaskStatus::Ready;
    state.held_reason = None;
    tasks::apply_task_execution_state_tx(tx, &state, now)?;
    tasks::sync_task_wait_tx(tx, &task.task_id, None, now)?;
    Ok(Vec::new())
}

fn write_replacement_gate_tx(tx: &Transaction<'_>, task: &str, gate: &ExecutorGate) -> Result<()> {
    set_task_gate_wait_tx(
        tx,
        task,
        "replace_executor",
        Some(&encode_json(gate)?),
        None,
    )
}

pub(crate) fn supersede_provider_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let mut events = Vec::new();
    if let Some(gate) = read_executor_gate_on(tx, task)?
        && gate.replacement.as_ref().is_some_and(|replacement| {
            matches!(
                replacement.proposal.reason,
                ReplacementReason::Provider { .. }
            )
        })
    {
        set_task_gate_wait_tx(tx, task, "replace_executor", None, None)?;
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
    }
    if let Some(replacement) = pending_replacement_on(tx, task)?
        && matches!(
            replacement.proposal.reason,
            ReplacementReason::Provider { .. }
        )
    {
        persist_replacement_authority_tx(tx, task, None)?;
        if replacement.view.state != TaskGateState::Superseded {
            events.push(task_gate_event(
                tx,
                &replacement.view,
                "task.gate_superseded",
                now,
            )?);
        }
    }
    Ok(events)
}

impl Store {
    pub fn task_replacement_disk_wait_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT t.id FROM tasks t
             WHERE t.status='held' AND t.held_reason=?1
               AND json_extract(t.counters,'$.wait.value.reason')=?2 ORDER BY t.id"
        ));
        let rows = db!(statement
            .query_map(params![REPLACE_WAIT, TASK_REPLACEMENT_DISK_WAIT], |row| row
                .get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn task_replacement_candidate(&self, task: &str) -> Result<Option<TaskClaimCandidate>> {
        self.ensure_committed_reads()?;
        let summary = tasks::task_summary(&self.connection, task)?;
        if summary.status != TaskStatus::Held
            || !matches!(
                summary.held_reason.as_deref(),
                Some("provider" | REPLACE_WAIT | "analysis")
            )
        {
            return Ok(None);
        }
        let Some(proposal) = replacement_context_on(&self.connection, task)? else {
            return Ok(None);
        };
        let retrying_disk = db!(self.connection.query_row(
            "SELECT json_extract(counters,'$.wait.value.reason') IS ?2 FROM tasks WHERE id=?1",
            params![task, TASK_REPLACEMENT_DISK_WAIT],
            |row| row.get::<_, bool>(0),
        ));
        if !retrying_disk
            && read_executor_gate_on(&self.connection, task)?.is_none()
            && (prior_executor_on(&self.connection, task, &proposal.prior_attempt_id)?.is_none()
                || (matches!(proposal.reason, ReplacementReason::OwnerMove { .. })
                    && selected_routes_for_task_on(&self.connection, task, &summary.project_id)?
                        .is_empty()))
        {
            return Ok(None);
        }
        Ok(Some(TaskClaimCandidate {
            task_id: summary.task_id,
            project_id: summary.project_id,
            rev: summary.rev,
        }))
    }

    pub fn reconcile_task_replacement(
        &mut self,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let mut task = super::super::tasks::task_summary(tx, &input.task_id)?;
            if task.rev != input.expected_rev || task.status != TaskStatus::Held {
                return Ok(Vec::new());
            }
            let proposal = match task.held_reason.as_deref() {
                Some("provider" | REPLACE_WAIT | "analysis") => replacement_context_on(tx, &task.task_id)?,
                // Older releases parked a refused resume in a route wait.
                // An unsent external adoption still needs its original session.
                Some(reason) if core::TaskRouteWait::from_reason(reason).is_some() =>
                    providers::retained_route_wait_on(tx, &task.task_id)?
                        .filter(|intent| intent.retained_resume)
                        .map(|intent| ReplacementProposal {
                            prior_attempt_id: intent.attempt.id,
                            reason: ReplacementReason::RouteChanged,
                        }),
                _ => None,
            };
            let Some(proposal) = proposal else {
                return Ok(Vec::new());
            };
            let mut events = Vec::new();
            if proposal.reason == ReplacementReason::RouteChanged
                && task.held_reason.as_deref() != Some(REPLACE_WAIT)
            {
                if prior_executor_on(tx, &task.task_id, &proposal.prior_attempt_id)?
                    .is_none_or(|prior| prior.quarantined)
                {
                    return Ok(Vec::new());
                }
                let mut state = load_task_execution_state_on(tx, &task.task_id)?;
                events = retire_executor_admission_tx(tx, &task.task_id, now)?;
                state.held_reason = Some(REPLACE_WAIT.into());
                tasks::apply_task_execution_state_tx(tx, &state, now)?;
                task.held_reason = state.held_reason;
            }
            if task.held_reason.as_deref() == Some(REPLACE_WAIT)
                && let Some(blocker) = input
                    .external_blockers
                    .iter()
                    .find(|blocker| blocker.reason == ClaimBlockerReason::DiskReserve)
            {
                let wait = core::api::OwnerWait {
                    reason: TASK_REPLACEMENT_DISK_WAIT.into(),
                    next_step: format!(
                        "{} Swarm will recheck disk space before opening a replacement Gate.",
                        blocker
                            .detail
                            .as_deref()
                            .unwrap_or("The workspace or Store is below its disk reserve.")
                    ),
                    next_at_ms: None,
                    owner_action: None,
                };
                crate::tasks::sync_task_notice_tx(
                    tx,
                    &format!("task:{}", task.task_id),
                    Some(&wait),
                    now,
                )?;
                return Ok(events);
            }
            let (workflow_rev, workflow) = super::super::tasks::accepted_task_workflow(tx)?;
            if let Some(route) = &input.route_binding
                && !executor_choice_current_on(tx, &task.task_id, &task.project_id, input, route)?
            {
                return Ok(events);
            }
            let prior = read_executor_gate_on(tx, &task.task_id)?;
            if let Some(gate) = &prior
                && gate
                    .replacement
                    .as_ref()
                    .is_some_and(|p| p.proposal == proposal)
                && replacement_current_on(
                    tx,
                    &task,
                    workflow_rev,
                    gate.replacement.as_ref().ok_or_else(missing_route)?,
                )?
                && input.route_binding.as_ref().is_none_or(|binding|
                    matches!(&gate.view.subject, TaskGateSubject::ReplaceExecutor { route_binding, .. } if binding == route_binding))
            {
                if task.held_reason.as_deref() == Some(REPLACE_WAIT) {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some(REPLACE_WAIT),
                        now,
                    )?;
                }
                return Ok(events);
            }
            if let Some(gate) = prior {
                set_task_gate_wait_tx(tx, &task.task_id, "replace_executor", None, None)?;
                events.push(task_gate_event(
                    tx,
                    &gate.view,
                    "task.gate_superseded",
                    now,
                )?);
                if let Some(mut replacement) = gate.replacement {
                    replacement.view.state = TaskGateState::Superseded;
                    persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
                }
            }
            let Some(route) = &input.route_binding else {
                let cause = match &proposal.reason {
                    ReplacementReason::Analysis { verdict_id } => Some(format!("Analyst verdict {verdict_id}")),
                    ReplacementReason::RouteChanged => Some("The changed route or profile".into()),
                    _ => None,
                };
                if let Some(cause) = cause {
                    let wait = core::api::OwnerWait {
                        reason: "replacement_route".into(),
                        next_step: format!(
                            "{cause} requires a replacement for Attempt {}. No eligible route is available. Swarm will recheck the Task class, Holds and capacity.",
                            proposal.prior_attempt_id
                        ),
                        next_at_ms: None,
                        owner_action: (input.prior_routes.is_empty() || proposal.reason == ReplacementReason::RouteChanged).then(||
                            "In Settings > Routing, add an available Project-allowed profile with a matching route to this Task's class.".into()
                        ),
                    };
                    tasks::sync_task_notice_tx(tx, &format!("task:{}", task.task_id), Some(&wait), now)?;
                } else if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            };
            let Some((basis, quarantined)) = replacement_basis_on(tx, &task, &proposal, route)?
            else {
                if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            };
            if !replacement_route_can_approve_on(tx, route)? {
                if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            }
            let reason = match &proposal.reason {
                ReplacementReason::RouteChanged => "route_changed",
                ReplacementReason::OwnerMove { .. } => "owner_move",
                ReplacementReason::Provider { .. } => "route_unavailable",
                ReplacementReason::CyberPolicy { .. } => "cyber_policy",
                ReplacementReason::Analysis { .. } => "analysis_verdict",
            };
            let mut view = open_task_gate_on(
                tx,
                &task,
                workflow_rev,
                TaskGateSubject::ReplaceExecutor {
                    prior_attempt_id: proposal.prior_attempt_id.clone(),
                    reason: reason.into(),
                    route_binding: route.clone(),
                },
            )?;
            let owner = workflow.gate.replace_executor == "owner";
            if !owner {
                view.state = TaskGateState::Approved;
            }
            let replacement = ReplacementAuthority {
                view: view.clone(),
                basis: basis.clone(),
                proposal,
                decision_id: None,
                quarantined,
            };
            if owner {
                if task.held_reason.as_deref() != Some("provider") {
                    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
                    state.held_reason = Some(REPLACE_WAIT.to_owned());
                    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
                }
                super::super::tasks::sync_task_wait_tx(tx, &task.task_id, Some(REPLACE_WAIT), now)?;
                persist_replacement_authority_tx(tx, &task.task_id, None)?;
                write_replacement_gate_tx(
                    tx,
                    &task.task_id,
                    &ExecutorGate {
                        view: view.clone(),
                        basis,
                        decision_id: None,
                        replacement: Some(replacement),
                        replacement_gate_id: None,
                        retained_start_scope: None,
                    },
                )?;
            } else {
                events.extend(authorize_replacement_tx(tx, &task, &replacement, now)?);
                persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
            }
            events.push(task_gate_event(
                tx,
                &view,
                if owner {
                    "task.gate_opened"
                } else {
                    "task.gate_auto_approved"
                },
                now,
            )?);
            Ok(events)
        })
    }
}

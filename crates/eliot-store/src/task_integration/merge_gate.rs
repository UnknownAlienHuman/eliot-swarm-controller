//! Owner decisions for one frozen main-publication Step.

use super::*;
use crate::task_attempts::{
    decide_dependency_gate_tx, decide_verdict_gate_tx, persist_task_execution_transition_tx,
    task_held_resume_on, verdict_task_gate_on,
};
use crate::tasks::{
    TASK_GATE_DECIDE, TaskAdmission, TaskAdmissionOutcome, dependency_task_gate_on,
    set_task_merge_gate_tx,
};
use eliot_core::api::{
    TaskGateDecisionRequest, TaskGateGetResponse, TaskGateState, TaskGateSubject, TaskGateView,
    TaskMutationResponse,
};

pub(super) const MERGE_HOLD: &str = "gate:merge";

#[derive(Serialize, Deserialize)]
pub(super) struct MergeGate {
    #[serde(flatten)]
    pub(super) view: TaskGateView,
    basis: String,
    scan: SecretScanKey,
    origin_tree: String,
    hardened_receipt: Option<String>,
    decision_id: Option<String>,
}

impl Store {
    pub fn task_gate(&self, task: &str) -> Result<TaskGateGetResponse> {
        self.ensure_committed_reads()?;
        task_summary(&self.connection, task)?;
        Ok(TaskGateGetResponse {
            gate: task_gate_view_on(&self.connection, task)?,
        })
    }

    pub fn publication_owner_tree_required(&self) -> Result<bool> {
        self.ensure_committed_reads()?;
        workflow_asks_owner(&self.connection).map(|(_, owner)| owner)
    }

    pub fn refresh_task_publication_gate(
        &mut self,
        step: &TaskIntegrationStep,
        now: i64,
    ) -> Result<Vec<Event>> {
        let task = &step.candidate.author.task;
        if current_merge_gate(&self.connection, task)?.is_none() {
            return Ok(Vec::new());
        }
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(gate) = current_merge_gate(tx, task)? else {
                return Ok(Vec::new());
            };
            if gate_scope_current(tx, &gate)? {
                return Ok(Vec::new());
            }
            Ok(supersede_gate_tx(tx, task, now)?.into_iter().collect())
        })
    }

    pub fn decide_task_gate(
        &mut self,
        principal: &str,
        request: &TaskGateDecisionRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Gate decisions require Owner authority",
            ));
        }
        let admission = TaskAdmission::prepare(
            principal,
            &request.id,
            TASK_GATE_DECIDE,
            request,
            secrets,
            now,
        )?;
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, _| {
                let mut events = Vec::new();
                if !decide_verdict_gate_tx(tx, request, now, &mut events)?
                    && !decide_dependency_gate_tx(tx, request, now)?
                {
                    let mut gate = current_merge_gate(tx, &request.task_id)?
                        .filter(|gate| {
                            gate.view.id == request.gate_id
                                && gate.view.rev == request.expected_rev
                                && gate.view.state == TaskGateState::Open
                        })
                        .ok_or_else(|| stale("Merge Gate changed. Read the current Task Gate."))?;
                    let TaskGateSubject::Merge { step_id, .. } = &gate.view.subject else {
                        return Err(stale("The retained Merge Gate has an invalid subject"));
                    };
                    let step = read_step(tx, step_id)?;
                    if step.phase != IntegrationPhase::PushPlanned
                        || budget_workflow(tx)?.1.gate.merge != "owner"
                    {
                        return Err(stale("Merge Gate no longer authorizes this Step"));
                    }
                    let evidence =
                        push_evidence(tx, &step, &gate.scan, CiReadback::Retained, true)?;
                    if gate.basis
                        != gate_basis(
                            tx,
                            &step,
                            &evidence,
                            &gate.origin_tree,
                            gate.hardened_receipt.as_deref(),
                        )?
                    {
                        return Err(stale(
                            "Merge Gate evidence changed. Read the current Task Gate.",
                        ));
                    }
                    let task = &request.task_id;
                    let mut state = load_task_execution_state_on(tx, task)?;
                    if state.status != TaskStatus::Held
                        || state.held_reason.as_deref() != Some(MERGE_HOLD)
                    {
                        return Err(stale("Task is no longer waiting for this Gate"));
                    }
                    if let Some(reason) = &request.reject {
                        let definition = db!(tx.query_row(
                            "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
                            params![task, state.rev],
                            |row| row.get::<_, String>(0),
                        ));
                        let resume = task_held_resume_on(
                            tx,
                            &state,
                            &decode_step(&definition)?,
                            format!("merge-rejected-{}", request.id),
                            &format!("The Owner rejected publication of the Candidate: {reason}"),
                        )?;
                        let transition = reduce_task_execution(
                            &state,
                            &TaskExecutionEvent::MergeGateRejected { resume },
                        )?;
                        persist_task_execution_transition_tx(tx, &transition, None, now)?;
                        clear_gate_tx(tx, task)?;
                        reject_main_step_tx(tx, &step.id, now)?;
                        set_publication_result_tx(tx, task, 0, None)?;
                        sync_task_wait_tx(tx, task, None, now)?;
                    } else {
                        gate.view.state = TaskGateState::Approved;
                        gate.decision_id = Some(request.id.clone());
                        write_gate_tx(tx, task, &gate)?;
                        state.status = TaskStatus::Integrating;
                        state.held_reason = None;
                        apply_task_execution_state_tx(tx, &state, now)?;
                        sync_task_wait_tx(tx, task, Some("integration_preparing"), now)?;
                    }
                }
                let summary = task_summary(tx, &request.task_id)?;
                let response = TaskMutationResponse {
                    id: request.id.clone(),
                    task_id: summary.task_id,
                    rev: summary.rev,
                    status: summary.status,
                    budget_root_id: summary.budget_root_id,
                    held_reason: summary.held_reason,
                    plan_ready: summary.plan_ready,
                    edit_disposition: None,
                };
                Ok(TaskAdmissionOutcome {
                    task_id: request.task_id.clone(),
                    receipt: json!(response),
                    response,
                    event_kind: if request.reject.is_some() {
                        "task.gate_rejected"
                    } else {
                        "task.gate_approved"
                    },
                    events,
                    requeue: false,
                })
            })
        })
        .map_err(|mut error| {
            // A stale subject here has rolled back the decision transaction.
            // Keep publication readback errors outside this classification.
            if error.code == ErrorCode::StaleSubject {
                error.code = ErrorCode::Conflict;
                if error.failure_where.is_none() {
                    return error.with_where("task.gate.basis");
                }
            }
            error
        })
    }
}

pub(in crate::task_integration) fn workflow_asks_owner(conn: &Connection) -> Result<(i64, bool)> {
    let (revision, workflow) = budget_workflow(conn)?;
    match workflow.gate.merge.as_str() {
        "owner" => Ok((revision, true)),
        "auto" => Ok((revision, false)),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid retained merge Gate mode",
        )),
    }
}

fn gate_scope_current(conn: &Connection, gate: &MergeGate) -> Result<bool> {
    let (workflow, owner) = workflow_asks_owner(conn)?;
    let task = &gate.view.task_id;
    let proposal = &gate.view;
    let state = task_summary(conn, task)?;
    let TaskGateSubject::Merge { step_id, .. } = &proposal.subject else {
        return Ok(false);
    };
    if !owner
        || workflow != proposal.workflow_rev
        || proposal.policy_rev != policy_revision(conn, task)?
        || state.rev != proposal.rev
        || state.r#gen != proposal.r#gen
    {
        return Ok(false);
    }
    let step = match read_step(conn, step_id) {
        Ok(step) => step,
        Err(error) if error.code == ErrorCode::StaleSubject => return Ok(false),
        Err(error) => return Err(error),
    };
    if step.phase != IntegrationPhase::PushPlanned {
        return Ok(false);
    }
    match push_evidence(conn, &step, &gate.scan, CiReadback::Retained, true) {
        Ok(evidence) => Ok(gate.basis
            == gate_basis(
                conn,
                &step,
                &evidence,
                &gate.origin_tree,
                gate.hardened_receipt.as_deref(),
            )?),
        // CI can be temporarily unavailable on the same exact subject. The
        // worker keeps probing and neither a decision nor sending can pass
        // the evidence guards until a positive readback is available.
        Err(error)
            if error.failure_where.as_deref() == Some("publication.admission.external_ci") =>
        {
            Ok(true)
        }
        Err(error) if error.code == ErrorCode::StaleSubject => Ok(false),
        Err(error) => Err(error),
    }
}

/// Committed Gate binding read by the owner Inbox and the typed Task read.
pub(crate) fn task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    let Some(gate) = current_merge_gate(conn, task)? else {
        return Ok(None);
    };
    Ok(gate_scope_current(conn, &gate)?.then_some(gate.view))
}

pub(crate) fn task_gate_view_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    if let Some(gate) = task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    if let Some(gate) = verdict_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    dependency_task_gate_on(conn, task)
}

fn current_merge_gate(conn: &Connection, task: &str) -> Result<Option<MergeGate>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT gate_wait FROM tasks WHERE id=?1 AND json_extract(gate_wait,'$.subject.kind')='merge'",
        [task], |row| row.get(0),
    ).optional());
    raw.as_deref().map(decode_step).transpose()
}

fn write_gate_tx(tx: &Transaction<'_>, task: &str, gate: &MergeGate) -> Result<()> {
    set_task_merge_gate_tx(tx, task, Some(&encode_json(gate)?))
}

fn clear_gate_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    set_task_merge_gate_tx(tx, task, None)
}

/// An unsent Step has lost its basis, or the accepted workflow now uses auto.
/// Return it to the integration state for the existing settlement reducer.
pub(super) fn supersede_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Option<Event>> {
    let Some(gate) = current_merge_gate(tx, task)? else {
        return Ok(None);
    };
    clear_gate_tx(tx, task)?;
    let mut state = load_task_execution_state_on(tx, task)?;
    if state.status == TaskStatus::Held && state.held_reason.as_deref() == Some(MERGE_HOLD) {
        state.status = TaskStatus::Integrating;
        state.held_reason = None;
        apply_task_execution_state_tx(tx, &state, now)?;
    }
    gate_event(tx, &gate.view, "task.gate_superseded", now).map(Some)
}

fn gate_event(tx: &Transaction<'_>, gate: &TaskGateView, kind: &str, now: i64) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        kind,
        "task",
        None,
        None,
        json!({"task_id":gate.task_id,"gate_id":gate.id,"rev":gate.rev,"gen":gate.r#gen,"subject":gate.subject}),
    )
}

fn policy_revision(conn: &Connection, task: &str) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(policy_rev,0) FROM tasks WHERE id=?1",
        [task],
        |r| r.get(0)
    )))
}

fn gate_basis(
    conn: &Connection,
    step: &TaskIntegrationStep,
    evidence: &Value,
    origin_tree: &str,
    hardened_receipt: Option<&str>,
) -> Result<String> {
    Ok(core::task_revision_digest(
        encode_json(&(
            &step.id,
            &step.candidate,
            &step.transport,
            &step.new_oid,
            policy_revision(conn, &step.candidate.author.task)?,
            evidence,
            origin_tree,
            hardened_receipt,
        ))?
        .as_bytes(),
    ))
}

pub(super) enum OwnerGateAdmission {
    Approved(Value),
    Waiting(Vec<Event>),
}

pub(super) fn admit_owner_gate_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    evidence: &Value,
    scan: &SecretScanKey,
    origin_tree: &str,
    hardened_receipt: Option<&str>,
    now: i64,
) -> Result<OwnerGateAdmission> {
    let task = &step.candidate.author.task;
    let basis = gate_basis(tx, step, evidence, origin_tree, hardened_receipt)?;
    if let Some(gate) = current_merge_gate(tx, task)?.filter(|gate| gate.basis == basis) {
        if gate.view.state == TaskGateState::Approved {
            let current = load_task_execution_state_on(tx, task)?;
            if current.status != TaskStatus::Integrating {
                return Err(stale("The approved Gate has no active integration"));
            }
            let decision = gate
                .decision_id
                .ok_or_else(|| stale("Approved merge Gate has no decision id"))?;
            clear_gate_tx(tx, task)?;
            return Ok(OwnerGateAdmission::Approved(
                json!({"gate":gate.view,"decision_id":decision}),
            ));
        }
        // Push the next routine probe to the back of the existing worker scan.
        postpone_main_gate_probe_tx(tx, &step.id, now)?;
        sync_task_wait_tx(tx, task, Some(MERGE_HOLD), now)?;
        return Ok(OwnerGateAdmission::Waiting(Vec::new()));
    }
    let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
    let workflow_rev = evidence["workflow_rev"]
        .as_i64()
        .ok_or_else(|| stale("Publication admission has no workflow revision"))?;
    let candidate = &step.candidate;
    let view = TaskGateView {
        id: ulid::Ulid::generate().to_string(),
        task_id: task.clone(),
        rev: candidate.author.rev,
        r#gen: candidate.author.r#gen,
        workflow_rev,
        policy_rev: policy_revision(tx, task)?,
        subject: TaskGateSubject::Merge {
            step_id: step.id.clone(),
            base: candidate.base.clone(),
            tree: candidate.tree.clone(),
            candidate: candidate.commit.clone(),
            outgoing: outgoing_on(step)?.to_owned(),
            registration_rev: step.transport.registration_revision,
        },
        state: TaskGateState::Open,
    };
    let gate = MergeGate {
        view,
        basis,
        scan: scan.clone(),
        origin_tree: origin_tree.to_owned(),
        hardened_receipt: hardened_receipt.map(str::to_owned),
        decision_id: None,
    };
    let mut state = load_task_execution_state_on(tx, task)?;
    if state.status != TaskStatus::Integrating {
        return Err(stale("Task is no longer preparing main publication"));
    }
    state.status = TaskStatus::Held;
    state.held_reason = Some(MERGE_HOLD.to_owned());
    apply_task_execution_state_tx(tx, &state, now)?;
    write_gate_tx(tx, task, &gate)?;
    postpone_main_gate_probe_tx(tx, &step.id, now)?;
    sync_task_wait_tx(tx, task, Some(MERGE_HOLD), now)?;
    events.push(gate_event(tx, &gate.view, "task.gate_opened", now)?);
    Ok(OwnerGateAdmission::Waiting(events))
}

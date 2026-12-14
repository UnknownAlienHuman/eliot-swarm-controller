//! Owner decisions for one frozen main-publication Step.

use super::*;
use crate::task_attempts::{persist_task_execution_transition_tx, task_held_resume_on};
use crate::tasks::{
    open_task_gate_on, require_open_task_gate, set_task_merge_gate_tx, task_gate_event,
    task_gate_policy_revision,
};
use eliot_core::api::{TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView};

pub(super) const MERGE_HOLD: &str = "gate:merge";

const INVALIDATED_GATES: &str = "SELECT s.common_dir,s.id FROM integration_steps s
    JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen
    LEFT JOIN project_registrations p ON p.id=t.project_id
    WHERE s.kind='push_main' AND s.state='planned' AND s.outcome='gate_wait'
      AND (t.pending_edit_id IS NOT NULL OR json_array_length(t.pending)>0
        OR json_extract(t.gate_wait,'$.workflow_rev') IS NOT
            (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow')
        OR json_extract(t.gate_wait,'$.policy_rev') IS NOT COALESCE(t.policy_rev,0)
        OR (json_extract(t.gate_wait,'$.subject.registration_rev')
            BETWEEN COALESCE(p.publication_since,p.revision) AND p.revision) IS NOT TRUE)";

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
    pub fn invalidated_merge_gates(&self) -> Result<Vec<(String, String)>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "{INVALIDATED_GATES} ORDER BY s.common_dir,s.updated_at,s.id"
        )));
        let rows = db!(statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))));
        Ok(db!(rows.collect::<rusqlite::Result<Vec<_>>>()))
    }

    /// Never claim the send slot to retire an unsent proposal. Recheck after
    /// each writer handoff so a concurrent decision or cancellation wins.
    pub fn requalify_invalidated_merge_gate(&mut self, id: &str, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let invalidated = db!(tx.query_row(
                &format!("SELECT EXISTS({INVALIDATED_GATES} AND s.id=?1)"),
                [id],
                |row| row.get::<_, bool>(0),
            ));
            if !invalidated {
                return Ok(Vec::new());
            }
            requalify_tx(tx, id, "queued", now)
        })
    }

    /// Resolve only an acknowledged current Owner merge decision to an
    /// existing planned push. This read cannot dispatch or settle the Step.
    pub fn approved_merge_gate_wake_step(
        &self,
        event: &Event,
    ) -> Result<Option<(String, SecretScanKey)>> {
        if event.kind != "task.gate_approved" || event.source != "daemon" {
            return Ok(None);
        }
        self.ensure_committed_reads()?;
        let _snapshot = self.begin_projection()?;
        let tx = &self.connection;
        let data: Option<String> = db!(tx
            .query_row(
                "SELECT data FROM events WHERE seq=?1 AND ts=?2
             AND kind='task.gate_approved' AND family='task' AND source='daemon'",
                params![event.seq, event.ts],
                |row| row.get(0),
            )
            .optional());
        let Some(raw) = data else { return Ok(None) };
        let stored: Value = decode_step(&raw)?;
        if event.data != stored {
            return Ok(None);
        }
        let (Some(task), Some(gate_id), Some(decision_id), Some(rev)) = (
            stored["task_id"].as_str(),
            stored["gate_id"].as_str(),
            stored["id"].as_str(),
            stored["rev"].as_i64(),
        ) else {
            return Ok(None);
        };
        if stored["status"] != "integrating" || !stored["held_reason"].is_null() {
            return Ok(None);
        }
        let acknowledged = db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_admissions
             WHERE id=?1 AND task_id=?2 AND principal='owner' AND method='task.gate.decide'
             AND control_seq IS NOT NULL AND control_record IS NULL)",
            params![decision_id, task],
            |row| row.get::<_, bool>(0),
        ));
        if !acknowledged {
            return Ok(None);
        }
        approved_merge_decision_step_on(tx, task, gate_id, decision_id, rev)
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

    pub(crate) fn merge_task_gate_on(
        conn: &Connection,
        task: &str,
    ) -> Result<Option<TaskGateView>> {
        task_gate_on(conn, task)
    }

    pub(crate) fn cleanup_task_gate_on(
        conn: &Connection,
        task: &str,
        workspace: Option<&str>,
    ) -> Result<Option<TaskGateView>> {
        task_cleanup_gate_on(conn, task, workspace)
    }

    pub(crate) fn decide_cleanup_task_gate_tx(
        tx: &Transaction<'_>,
        request: &TaskGateDecisionRequest,
        now: i64,
    ) -> Result<bool> {
        cleanup::decide_cleanup_gate_tx(tx, request, now)
    }

    pub(crate) fn decide_merge_task_gate_tx(
        tx: &Transaction<'_>,
        request: &TaskGateDecisionRequest,
        now: i64,
    ) -> Result<bool> {
        let Some(mut gate) = current_merge_gate(tx, &request.task_id)? else {
            return Ok(false);
        };
        require_open_task_gate(request, &gate.view)?;
        let TaskGateSubject::Merge { step_id, .. } = &gate.view.subject else {
            return Err(stale("Retained merge Gate has a different subject"));
        };
        let step = read_step(tx, step_id)?;
        if step.phase != IntegrationPhase::PushPlanned
            || accepted_task_workflow(tx)?.1.gate.merge != "owner"
        {
            return Err(stale("Merge Gate no longer authorizes this Step"));
        }
        let evidence = push_evidence(tx, &step, &gate.scan, CiReadback::Retained, true)?;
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
        if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some(MERGE_HOLD) {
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
            let transition =
                reduce_task_execution(&state, &TaskExecutionEvent::MergeGateRejected { resume })?;
            persist_task_execution_transition_tx(tx, &transition, None, now)?;
            clear_gate_tx(tx, task)?;
            reject_main_step_tx(tx, &step.id, now)?;
            set_publication_result_tx(tx, task, 0, None, now)?;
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
        Ok(true)
    }
}

pub(in crate::task_integration) fn workflow_asks_owner(conn: &Connection) -> Result<(i64, bool)> {
    let (revision, workflow) = accepted_task_workflow(conn)?;
    match workflow.gate.merge.as_str() {
        "owner" => Ok((revision, true)),
        "auto" => Ok((revision, false)),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid retained merge Gate mode",
        )),
    }
}

fn approved_merge_decision_step_on(
    conn: &Connection,
    task: &str,
    gate_id: &str,
    decision_id: &str,
    revision: i64,
) -> Result<Option<(String, SecretScanKey)>> {
    let Some(gate) = current_merge_gate(conn, task)? else {
        return Ok(None);
    };
    let TaskGateSubject::Merge { step_id, .. } = &gate.view.subject else {
        return Ok(None);
    };
    let state = task_summary(conn, task)?;
    if gate.view.task_id != task
        || gate.view.id != gate_id
        || gate.view.rev != revision
        || gate.view.state != TaskGateState::Approved
        || gate.decision_id.as_deref() != Some(decision_id)
        || state.status != TaskStatus::Integrating
        || state.held_reason.is_some()
        || !gate_scope_matches(conn, &gate, true)?
    {
        return Ok(None);
    }
    Ok(Some((step_id.clone(), gate.scan)))
}

fn gate_scope_current(conn: &Connection, gate: &MergeGate) -> Result<bool> {
    gate_scope_matches(conn, gate, false)
}

fn gate_scope_matches(conn: &Connection, gate: &MergeGate, wake_only: bool) -> Result<bool> {
    let (workflow, owner) = workflow_asks_owner(conn)?;
    let task = &gate.view.task_id;
    let proposal = &gate.view;
    let state = task_summary(conn, task)?;
    let TaskGateSubject::Merge { step_id, .. } = &proposal.subject else {
        return Ok(false);
    };
    if !owner
        || workflow != proposal.workflow_rev
        || proposal.policy_rev != task_gate_policy_revision(conn, task)?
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
    if wake_only
        && (db!(conn.query_row(
            "SELECT outcome IS 'gate_wait' FROM integration_steps WHERE id=?1",
            [step_id],
            |row| row.get::<_, bool>(0)
        )) || step.origin_wait_expired
            || step.transport.hardened.is_some()
            || step.sender_armed
            || step.sender_process.is_some()
            || external_ci_policy_on(conn, &step)?.is_some())
    {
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
            if !wake_only
                && error.failure_where.as_deref() == Some("publication.admission.external_ci") =>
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
    task_gate_event(tx, &gate.view, "task.gate_superseded", now).map(Some)
}

fn gate_basis(
    conn: &Connection,
    step: &TaskIntegrationStep,
    evidence: &Value,
    origin_tree: &str,
    hardened_receipt: Option<&str>,
) -> Result<String> {
    // A fresh observation has a new local CheckRun id. Bind the decision
    // to the ordered remote run, repository and producer identities instead.
    // The actual send still records and verifies every fresh CheckRun id.
    let mut evidence = evidence.clone();
    if let Some(fields) = evidence.as_object_mut()
        && let Some(receipts) = fields
            .get_mut("merge_ci_receipts")
            .and_then(Value::as_array_mut)
    {
        for receipt in receipts {
            if let Some(fields) = receipt.as_object_mut() {
                fields.remove("id");
            }
        }
        fields.remove("ci_check_runs");
    }
    Ok(core::task_revision_digest(
        encode_json(&(
            &step.id,
            &step.candidate,
            &step.transport,
            &step.new_oid,
            task_gate_policy_revision(conn, &step.candidate.author.task)?,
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
    qualified: &TaskPushTarget<'_>,
    now: i64,
) -> Result<OwnerGateAdmission> {
    let task = &step.candidate.author.task;
    let origin_tree = qualified
        .origin_tree
        .ok_or_else(|| stale("Merge Gate has no origin tree"))?;
    let hardened_receipt = qualified.hardened_receipt;
    let basis = gate_basis(tx, step, evidence, origin_tree, hardened_receipt)?;
    let gate = current_merge_gate(tx, task)?.filter(|gate| gate.basis == basis);
    if let Some(expected) = qualified.expected_merge_decision
        && gate.as_ref().is_none_or(|gate| {
            gate.view.state != TaskGateState::Approved
                || gate.decision_id.as_deref() != Some(expected)
        })
    {
        return Err(stale(
            "Triggered merge approval no longer authorizes this Step",
        ));
    }
    if let Some(gate) = gate {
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
        // Leave the exact unsent proposal parked until a decision or invalidation.
        postpone_main_gate_probe_tx(tx, &step.id, now)?;
        sync_task_wait_tx(tx, task, Some(MERGE_HOLD), now)?;
        return Ok(OwnerGateAdmission::Waiting(Vec::new()));
    }
    let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
    let workflow_rev = evidence["workflow_rev"]
        .as_i64()
        .ok_or_else(|| stale("Publication admission has no workflow revision"))?;
    let candidate = &step.candidate;
    let summary = task_summary(tx, task)?;
    if summary.rev != candidate.author.rev || summary.r#gen != candidate.author.r#gen {
        return Err(stale("Task changed before the merge Gate opened"));
    }
    let view = open_task_gate_on(
        tx,
        &summary,
        workflow_rev,
        TaskGateSubject::Merge {
            step_id: step.id.clone(),
            base: candidate.base.clone(),
            tree: candidate.tree.clone(),
            candidate: candidate.commit.clone(),
            outgoing: outgoing_on(step)?.to_owned(),
            registration_rev: step.transport.registration_revision,
        },
    )?;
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
    events.push(task_gate_event(tx, &gate.view, "task.gate_opened", now)?);
    Ok(OwnerGateAdmission::Waiting(events))
}

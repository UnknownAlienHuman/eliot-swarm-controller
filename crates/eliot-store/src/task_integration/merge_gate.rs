//! A merge decision admits a reviewed change to FIFO, not a particular push.
use super::*;
use crate::task_attempts::{persist_task_execution_transition_tx, task_held_resume_on};
use crate::tasks::{
    open_task_gate_on, require_open_task_gate, set_task_merge_gate_tx, task_gate_event,
    task_gate_policy_revision,
};
use eliot_core::api::{TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView};

pub(super) const MERGE_HOLD: &str = "gate:merge";

#[derive(Serialize, Deserialize)]
struct MergeGate {
    #[serde(flatten)]
    view: TaskGateView,
    decision_id: Option<String>,
}

fn subject(candidate: &TaskPublicationCandidate, registration_rev: i64) -> TaskGateSubject {
    // Keep the existing wire shape. The operation being approved produced
    // the Candidate; there is no outgoing train or push intent yet.
    TaskGateSubject::Merge {
        step_id: candidate.author.op_id.clone(),
        base: candidate.base.clone(),
        tree: candidate.tree.clone(),
        candidate: candidate.commit.clone(),
        outgoing: candidate.commit.clone(),
        registration_rev,
    }
}

fn matches_candidate(
    conn: &Connection,
    gate: &TaskGateView,
    candidate: &TaskPublicationCandidate,
) -> Result<bool> {
    let task = &candidate.author.task;
    let summary = task_summary(conn, task)?;
    let Some(registration) = crate::projects::publication_revision(conn, &summary.project_id)?
    else {
        return Ok(false);
    };
    Ok(gate.task_id == *task
        && gate.rev == candidate.author.rev
        && gate.r#gen == candidate.author.r#gen
        && gate.workflow_rev == candidate.workflow_rev
        && gate.policy_rev == task_gate_policy_revision(conn, task)?
        && gate.subject == subject(candidate, registration))
}

fn approved_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
) -> Result<Option<MergeGate>> {
    let Some(gate) = current_merge_gate(conn, &candidate.author.task)? else {
        return Ok(None);
    };
    Ok((gate.view.state == TaskGateState::Approved
        && gate.decision_id.is_some()
        && matches_candidate(conn, &gate.view, candidate)?)
    .then_some(gate))
}

pub(super) fn decision_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
    mode: &str,
) -> Result<Value> {
    if mode == "auto" {
        return Ok(json!("auto"));
    }
    if mode == "owner"
        && let Some(gate) = approved_on(conn, candidate)?
    {
        return Ok(json!({"gate":gate.view,"decision_id":gate.decision_id}));
    }
    Err(stale("Candidate needs a current Owner merge decision")
        .with_where("publication.admission.workflow"))
}

impl Store {
    /// All drained Candidates are eligible for a decision, even while a
    /// different Task owns the repository. Old parked pushes never resume
    /// as sends: retire them with their pending controls before requeuing.
    pub fn refresh_merge_gates(&mut self, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let mut events = Vec::new();
        let parked = {
            let mut statement = db!(self.connection.prepare_cached(
                "SELECT s.task_id,s.id FROM integration_steps s
                 JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen
                 WHERE s.kind='push_main' AND s.state='planned' AND s.outcome='gate_wait'
                   AND s.sender_started=0 AND s.sender_armed=0 AND s.sender_process IS NULL"
            ));
            let rows = db!(statement.query_map([], |row| Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?
            ))));
            db!(rows.collect::<rusqlite::Result<Vec<_>>>())
        };
        for (task, id) in parked {
            let result = self.task_write(|tx| {
                let mut events: Vec<_> = supersede_gate_tx(tx, &task, now)?.into_iter().collect();
                events.extend(requalify_tx(tx, &id, "queued", now)?);
                Ok(events)
            });
            events.extend(self.gate_refresh_result(&task, Some(&id), result, now)?);
        }
        let (rev, Some(workflow)) = crate::definitions::workflow_head(&self.connection)? else {
            return Ok(events);
        };
        let owner = workflow.gate.merge == "owner";
        let tasks = {
            let mut statement = db!(self.connection.prepare_cached(
                "SELECT t.id,t.pending FROM tasks t
                 JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
                 WHERE ((t.status='queued' AND t.queue_ticket>0 AND (?1 OR t.gate_wait IS NOT NULL))
                    OR (t.status='held' AND t.held_reason='gate:merge'))
                   AND a.status IN ('parked','stopped') AND t.kind='change'
                   AND t.pending_edit_id IS NULL
                 ORDER BY t.queue_ticket"
            ));
            let tasks = db!(statement.query_map([owner], |row| Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?
            ))));
            db!(tasks.collect::<rusqlite::Result<Vec<_>>>())
        };
        for (task, pending) in tasks {
            let result = self.task_write(|tx| {
                if !crate::tasks::decode::<Vec<Value>>(&pending)?.is_empty() {
                    return Ok(Vec::new());
                }
                let candidate = current_candidate(tx, &task)?;
                refresh_gate_tx(tx, &candidate, owner && candidate.workflow_rev == rev, now)
            });
            events.extend(self.gate_refresh_result(&task, None, result, now)?);
        }
        Ok(events)
    }

    // The writer is still held, but the failed Task's transaction rolled back.
    // Never turn a Store failure into a verdict about a Candidate.
    fn gate_refresh_result(
        &mut self,
        task: &str,
        parked: Option<&str>,
        result: Result<Vec<Event>>,
        now: i64,
    ) -> Result<Vec<Event>> {
        let error = match result {
            Err(e) if matches!(e.code, ErrorCode::SourceIntegrity | ErrorCode::StaleSubject) => e,
            other => return other,
        };
        self.task_write(|tx| {
            let mut state = match load_task_execution_state_on(tx, task) {
                Ok(state) => state,
                // Do not rewrite an Attempt we cannot decode. Its Task can
                // still carry the diagnostic without running the reducer.
                Err(e) if e.code == ErrorCode::SourceIntegrity => {
                    let mut wait = task_owner_wait_on(tx, task, "integration_preflight")?;
                    wait.next_step = format!("{}\n\n{}", e.message, wait.next_step);
                    crate::tasks::sync_task_notice_tx(
                        tx,
                        &format!("task:{task}"),
                        Some(&wait),
                        now,
                    )?;
                    return Ok(Vec::new());
                }
                Err(e) => return Err(e),
            };
            clear_gate_tx(tx, task)?;
            if state.held_reason.as_deref() == Some(MERGE_HOLD) {
                state.status = TaskStatus::Queued;
                state.held_reason = None;
                apply_task_execution_state_tx(tx, &state, now)?;
            }
            block_unreadable_tx(tx, task, parked, &error, now)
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
        if task_gate_on(tx, &request.task_id)?.as_ref() != Some(&gate.view) {
            return Err(stale(
                "Merge decision no longer matches the queued Candidate",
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
            persist_task_execution_transition_tx(tx, &transition, now)?;
            clear_gate_tx(tx, task)?;
            set_publication_result_tx(tx, task, 0, None, now)?;
            sync_task_wait_tx(tx, task, None, now)?;
        } else {
            gate.view.state = TaskGateState::Approved;
            gate.decision_id = Some(request.id.clone());
            write_gate_tx(tx, task, &gate)?;
            state.status = TaskStatus::Queued;
            state.held_reason = None;
            apply_task_execution_state_tx(tx, &state, now)?;
        }
        Ok(true)
    }
}

pub(super) fn refresh_gate_tx(
    tx: &Transaction<'_>,
    candidate: &TaskPublicationCandidate,
    owner: bool,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &candidate.author.task;
    let summary = task_summary(tx, task)?;
    let registration = crate::projects::publication_revision(tx, &summary.project_id)?;
    let mut events = Vec::new();
    if let Some(gate) = current_merge_gate(tx, task)? {
        if owner
            && matches_candidate(tx, &gate.view, candidate)?
            && matches!(
                (summary.status, gate.view.state, gate.decision_id.as_ref()),
                (TaskStatus::Held, TaskGateState::Open, None)
                    | (TaskStatus::Queued, TaskGateState::Approved, Some(_))
            )
        {
            return Ok(events);
        }
        clear_gate_tx(tx, task)?;
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
    }
    if let Some(registration) = registration.filter(|_| owner) {
        let view = open_task_gate_on(
            tx,
            &summary,
            candidate.workflow_rev,
            subject(candidate, registration),
        )?;
        let gate = MergeGate {
            view,
            decision_id: None,
        };
        write_gate_tx(tx, task, &gate)?;
        let mut state = load_task_execution_state_on(tx, task)?;
        state.status = TaskStatus::Held;
        state.held_reason = Some(MERGE_HOLD.to_owned());
        apply_task_execution_state_tx(tx, &state, now)?;
        events.push(task_gate_event(tx, &gate.view, "task.gate_opened", now)?);
    } else if summary.status == TaskStatus::Held {
        let mut state = load_task_execution_state_on(tx, task)?;
        state.status = TaskStatus::Queued;
        state.held_reason = None;
        apply_task_execution_state_tx(tx, &state, now)?;
        let event = insert_task_event(
            tx,
            now,
            "task.publication_requeued",
            task,
            json!({"task_id": task}),
        )?;
        crate::tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
        events.push(event);
    }
    Ok(events)
}

pub(crate) fn task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    let Some(gate) = current_merge_gate(conn, task)? else {
        return Ok(None);
    };
    let summary = task_summary(conn, task)?;
    let (revision, workflow) = accepted_task_workflow(conn)?;
    if workflow.gate.merge != "owner"
        || revision != gate.view.workflow_rev
        || !matches!(summary.status, TaskStatus::Queued | TaskStatus::Integrating)
            && summary.held_reason.as_deref() != Some(MERGE_HOLD)
        || integration_control_pending(conn, task)?
    {
        return Ok(None);
    }
    let candidate = current_candidate(conn, task)?;
    Ok(matches_candidate(conn, &gate.view, &candidate)?.then_some(gate.view))
}

fn current_merge_gate(conn: &Connection, task: &str) -> Result<Option<MergeGate>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT gate_wait FROM tasks WHERE id=?1 AND gate_wait IS NOT NULL
         AND CASE WHEN json_valid(gate_wait) THEN json_extract(gate_wait,'$.subject.kind')='merge' ELSE 1 END",
        [task], |row| row.get(0),
    ).optional());
    let Some(raw) = raw else { return Ok(None) };
    let mut gate: MergeGate = serde_json::from_str(&raw)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Invalid retained merge Gate"))?;
    if gate.view.workflow_rev < 0 {
        gate.view.workflow_rev = !gate.view.workflow_rev;
    }
    Ok(Some(gate))
}

fn write_gate_tx(tx: &Transaction<'_>, task: &str, gate: &MergeGate) -> Result<()> {
    // A rollback reader expects Step evidence. Use the source scan, never
    // invent an origin observation or a push digest. Encode Candidate workflow
    // revisions in the negative range so it supersedes the Gate *before*
    // looking up the producing operation as a (nonexistent) push Step.
    let Some(TaskResult::Change {
        secret_scan,
        base,
        tree,
        commit,
        ..
    }) = task_result_on(tx, task)?
    else {
        return Err(stale("Merge Gate has no source Candidate"));
    };
    let mut stored = json!(gate);
    stored["workflow_rev"] = json!(!gate.view.workflow_rev);
    stored["basis"] = json!("candidate");
    stored["origin_tree"] = json!("");
    stored["scan"] = json!(secret_scan.unwrap_or_else(|| Box::new(SecretScanKey {
        base,
        tree,
        tip: commit,
        command_digest: String::new(),
        environment_digest: String::new(),
        rules_digest: String::new(),
    })));
    set_task_merge_gate_tx(tx, task, Some(&encode_json(&stored)?))
}

fn clear_gate_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    set_task_merge_gate_tx(tx, task, None)
}

/// A standalone rebuild replaces the Task result, unlike a train. Move the
/// current binding in the same transaction as its checked patch proof. The
/// original Gate event and the Owner's decision ID stay unchanged.
pub(super) fn carry_approval_tx(
    tx: &Transaction<'_>,
    source: &TaskPublicationCandidate,
) -> Result<()> {
    if let Some(mut gate) = approved_on(tx, source)?
        && let TaskGateSubject::Merge {
            registration_rev, ..
        } = gate.view.subject
    {
        let task = &source.author.task;
        gate.view.subject = subject(&current_candidate(tx, task)?, registration_rev);
        write_gate_tx(tx, task, &gate)?;
    }
    Ok(())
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

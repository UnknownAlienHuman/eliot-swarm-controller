//! Commits stall evidence against the exact turn and its last native fact.

use super::*;
use eliot_core::{
    AttemptRole, AttemptStatus, CommandScope,
    api::{OwnerWait, TaskStatus},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeTurnProgress {
    pub turn_id: String,
    pub native_seq: i64,
    subject: TurnSubject,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TurnSubject {
    Agent {
        command_id: Option<String>,
        native_scope: Option<String>,
        native_ref: Option<String>,
    },
    Task(CommandScope),
}

impl NativeTurnProgress {
    pub fn task_scope(&self) -> Option<&CommandScope> {
        match &self.subject {
            TurnSubject::Task(scope) => Some(scope),
            TurnSubject::Agent { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnStallEvidence {
    pub process: ProcessIdentity,
    pub quiet_ms: u64,
    pub cpu_time_ns: u64,
    pub read_bytes: u64,
    pub written_bytes: u64,
}

impl TurnStallEvidence {
    pub(super) fn event_data(&self) -> Value {
        json!({
            "reason": core::limits::NATIVE_PROGRESS_STALLED_REASON,
            "process": self.process,
            "quiet_ms": self.quiet_ms,
            "cpu_time_ns": self.cpu_time_ns,
            "read_bytes": self.read_bytes,
            "written_bytes": self.written_bytes,
        })
    }
}

impl Store {
    pub fn agent_turn_progress(
        &self,
        agent_id: &str,
        generation: i64,
    ) -> Result<Option<NativeTurnProgress>> {
        let Some(agent) = self
            .get_agent(agent_id)?
            .filter(|agent| agent.generation == generation)
        else {
            return Ok(None);
        };
        agent_turn_progress_on(&self.connection, &agent)
    }

    pub fn task_turn_progress(&self, runtime: &CommandScope) -> Result<Option<NativeTurnProgress>> {
        self.ensure_committed_reads()?;
        task_turn_progress_on(&self.connection, runtime)
    }

    pub fn record_agent_turn_stall(
        &mut self,
        agent_id: &str,
        generation: i64,
        turn: NativeTurnProgress,
        evidence: TurnStallEvidence,
        now: i64,
    ) -> Result<Vec<Event>> {
        let TurnSubject::Agent { command_id, .. } = &turn.subject else {
            return Ok(Vec::new());
        };
        let binding = ActiveTurnRecovery {
            command_id: command_id.clone(),
            turn_id: turn.turn_id.clone(),
            source_event_seq: turn.native_seq,
            view_projection_gap: false,
        };
        // The progress comparison also fences the native subject captured
        // by the reader. Load the current Agent only inside the transaction.
        self.settle_bound_turn(
            agent_id,
            |agent| agent.generation == generation,
            &binding,
            RecoveredTurn::Stalled(turn, evidence),
            now,
        )
    }

    pub fn record_task_turn_stall(
        &mut self,
        runtime: &CommandScope,
        turn: &NativeTurnProgress,
        evidence: TurnStallEvidence,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(scope) = turn.task_scope() else {
                return Ok(Vec::new());
            };
            if task_turn_progress_on(tx, runtime)?.as_ref() != Some(turn) {
                return Ok(Vec::new());
            }
            let mut data = evidence.event_data();
            data["turn_id"] = json!(turn.turn_id);
            data["source_event_seq"] = json!(turn.native_seq);
            let event = insert_task_native_event(
                tx,
                EventInsert {
                    ts: now,
                    kind: "turn.unknown",
                    family: Some("turn"),
                    agent: None,
                    generation: Some(runtime.r#gen),
                    source: "daemon",
                    native_id: None,
                    cursor: None,
                    payload_digest: None,
                    subject: None,
                    cause: None,
                    data,
                },
                scope,
                &runtime.op_id,
                scope.rev == task_attempts::load_task_execution_state_on(tx, &scope.task)?.rev,
            )?;
            record_stall_wait(
                tx,
                &task_stall_subject(&runtime.op_id, &turn.turn_id),
                &scope.task,
                event.seq,
                &evidence,
                now,
            )?;
            Ok(vec![event])
        })
    }
}

pub(super) fn agent_turn_progress_on(
    conn: &Connection,
    agent: &Agent,
) -> Result<Option<NativeTurnProgress>> {
    let Some(turn_id) = agent
        .active_turn
        .as_ref()
        .filter(|_| !agent.observe_only && agent.state == AgentState::Busy)
    else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    conn.query_row(
        "SELECT turn.start_command_id, activity.seq
         FROM turns AS turn
         JOIN source_owners AS owner ON owner.agent=turn.agent AND owner.generation=turn.generation
             AND owner.family='turn'
         JOIN source_state AS source ON source.agent=turn.agent AND source.generation=turn.generation
             AND source.source=owner.source AND source.state='open' AND source.health='ok'
         JOIN events AS activity ON activity.seq=(
             SELECT e.seq FROM events e INDEXED BY events_agent
             WHERE e.agent=?1 AND e.generation=?2 AND e.native_id IS NOT NULL
                 AND e.family IN ('turn','message','tool','request')
                 AND json_extract(e.data,'$.turn_id')=?3
             ORDER BY e.seq DESC LIMIT 1
         )
         WHERE turn.agent=?1 AND turn.generation=?2 AND turn.turn_id=?3 AND turn.state='running'",
        params![agent_num, agent.generation, turn_id],
        |row| Ok(NativeTurnProgress {
            turn_id: turn_id.clone(),
            native_seq: row.get(1)?,
            subject: TurnSubject::Agent {
                command_id: row.get(0)?,
                native_scope: agent.native_scope.clone(),
                native_ref: agent.native_ref.clone(),
            },
        }),
    )
    .optional()
    .map_err(sql_error!())
}

fn task_turn_progress_on(
    conn: &Connection,
    runtime: &CommandScope,
) -> Result<Option<NativeTurnProgress>> {
    if task_attempts::task_source_runtime_on(conn, runtime)?.as_ref() != Some(runtime) {
        return Ok(None);
    }
    let open: Option<(String, String, i64)> = conn
        .query_row(
            "WITH started AS MATERIALIZED (
             SELECT json_extract(data,'$.turn_id') AS turn_id,
                    json_extract(data,'$.scope') AS scope,
                    json_extract(data,'$.scope.op_id') AS op_id, task_rev, seq
             FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4
                 AND family IN ('turn','message','tool','request') AND kind='turn.started'
                 AND source='runtime' AND current=1
             ORDER BY seq DESC LIMIT 1
         )
         SELECT turn_id, scope, (
             SELECT seq FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4
                 AND family IN ('turn','message','tool','request') AND native_id IS NOT NULL
                 AND seq>=started.seq AND task_rev=started.task_rev
                 AND json_extract(data,'$.scope.op_id')=started.op_id
                 AND json_extract(data,'$.turn_id')=started.turn_id
             ORDER BY seq DESC LIMIT 1
         ) FROM started WHERE NOT EXISTS (
             SELECT 1 FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4
                 AND family IN ('turn','message','tool','request')
                 AND kind IN ('turn.completed','turn.unknown') AND seq>started.seq
                 AND json_extract(data,'$.turn_id')=started.turn_id
                 AND task_rev=started.task_rev AND json_extract(data,'$.scope.op_id')=started.op_id
         )",
            params![
                runtime.task,
                runtime.r#gen,
                runtime.attempt_id,
                runtime.op_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((turn_id, scope, native_seq)) = open else {
        return Ok(None);
    };
    let scope: CommandScope = tasks::decode(&scope)?;
    match task_attempts::require_current_task_scope_on(conn, &scope) {
        Ok(()) => {}
        Err(error) if error.code == ErrorCode::StaleRevision => {
            if !retained_running_turn_on(conn, runtime, &scope)? {
                return Ok(None);
            }
        }
        Err(error) if error.code == ErrorCode::StaleGeneration => return Ok(None),
        Err(error) => return Err(error),
    }
    Ok(Some(NativeTurnProgress {
        turn_id,
        native_seq,
        subject: TurnSubject::Task(scope),
    }))
}

/// A retained native turn remains observable after an edit advances the Task
/// revision. This predicate is local to progress/stall observation: business
/// input and result admission continue using the strict current-scope check.
fn retained_running_turn_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
) -> Result<bool> {
    if scope.task != runtime.task
        || scope.r#gen != runtime.r#gen
        || scope.attempt_id != runtime.attempt_id
    {
        return Ok(false);
    }
    // A turn may have been started after a committed revision_changed intent.
    // Its scope is authenticated against this retained runtime by the same
    // validator used for native source batches; its op_id need not be the
    // runtime's original start op_id.
    match task_attempts::require_task_source_scope_on(conn, runtime, scope) {
        Ok(()) => {}
        Err(error) if error.code == ErrorCode::SourceIntegrity => return Ok(false),
        Err(error) => return Err(error),
    }
    let state = task_attempts::load_task_execution_state_on(conn, &runtime.task)?;
    let Some(attempt) = state.current_attempt.as_ref() else {
        return Ok(false);
    };
    Ok(state.status == TaskStatus::Running
        && state.r#gen == scope.r#gen
        && attempt.role == AttemptRole::Executor
        && attempt.status == AttemptStatus::Running
        && attempt.authorized_rev == state.rev
        && scope.rev < attempt.authorized_rev
        && scope.validate_owner(attempt).is_ok())
}

pub(super) fn record_stall_wait(
    tx: &Transaction<'_>,
    subject: &str,
    execution: &str,
    event_seq: i64,
    evidence: &TurnStallEvidence,
    now: i64,
) -> Result<()> {
    let wait = OwnerWait {
        reason: core::limits::NATIVE_PROGRESS_STALLED_REASON.into(),
        next_step: format!(
            "{execution} had no native events or CPU or I/O growth for {} seconds in the family rooted at PID {} (event {event_seq}). Swarm will accept a terminal for the same turn or reconcile its exit.",
            evidence.quiet_ms / 1000,
            evidence.process.pid,
        ),
        next_at_ms: None,
        owner_action: None,
    };
    coordination::sync_owner_wait_tx(tx, subject, Some(&wait), now)
}

pub(crate) fn agent_stall_subject(agent: i64, generation: i64, turn_id: &str) -> String {
    format!("turn-stall:agent:a{agent}:{generation}:{turn_id}")
}

pub(crate) fn task_stall_subject(runtime: &str, turn_id: &str) -> String {
    format!("turn-stall:task:{runtime}:{turn_id}")
}

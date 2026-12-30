//! Commits stall evidence against the exact Agent turn.

use super::*;
use eliot_core::api::OwnerWait;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeTurnProgress {
    pub turn_id: String,
    pub native_seq: i64,
    command_id: Option<String>,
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

    pub fn record_agent_turn_stall(
        &mut self,
        agent_id: &str,
        generation: i64,
        turn: NativeTurnProgress,
        evidence: TurnStallEvidence,
        now: i64,
    ) -> Result<Vec<Event>> {
        let binding = ActiveTurnRecovery {
            command_id: turn.command_id.clone(),
            turn_id: turn.turn_id.clone(),
            source_event_seq: turn.native_seq,
        };
        self.settle_bound_turn(
            agent_id,
            |agent| agent.generation == generation,
            &binding,
            RecoveredTurn::Stalled(turn, evidence),
            now,
        )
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
        |row| {
            Ok(NativeTurnProgress {
                turn_id: turn_id.clone(),
                native_seq: row.get(1)?,
                command_id: row.get(0)?,
            })
        },
    )
    .optional()
    .map_err(sql_error!())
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

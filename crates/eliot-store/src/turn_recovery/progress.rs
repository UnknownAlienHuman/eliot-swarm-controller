//! Commits stall evidence against the exact Agent turn.

use super::*;
use eliot_core::api::OwnerWait;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeTurnProgress {
    pub turn_id: String,
    pub native_seq: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnStallEvidence {
    pub process: ProcessIdentity,
    pub cpu_time_ns: u64,
    pub read_bytes: u64,
    pub written_bytes: u64,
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
        self.task_write(|tx| {
            let num = parse_agent_id(agent_id)?;
            let Some(agent) = load_agent_by_num(tx, num)? else {
                return Ok(vec![]);
            };
            if agent.generation != generation
                || agent_turn_progress_on(tx, &agent)?.as_ref() != Some(&turn)
            {
                return Ok(vec![]);
            }
            record_stall_wait(
                tx,
                &agent_stall_subject(num, generation, &turn.turn_id),
                agent_id,
                turn.native_seq,
                &evidence,
                now,
            )?;
            Ok(vec![])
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
        "SELECT activity.seq
         FROM turns AS turn
         JOIN source_owners AS owner ON owner.agent=turn.agent AND owner.generation=turn.generation
             AND owner.family='turn'
         JOIN source_state AS source ON source.agent=turn.agent AND source.generation=turn.generation
             AND source.source=owner.source AND source.state='open' AND source.health='ok'
         JOIN events AS activity ON activity.seq=(
             SELECT e.seq FROM events e INDEXED BY events_agent
             WHERE e.agent=?1 AND e.generation=?2 AND (
                 (e.kind='git.changed' AND e.ts>turn.started_at)
                 OR (e.native_id IS NOT NULL AND e.family IN ('turn','message','tool','request')
                     AND json_extract(e.data,'$.turn_id')=?3))
             ORDER BY e.seq DESC LIMIT 1
         )
         WHERE turn.agent=?1 AND turn.generation=?2 AND turn.turn_id=?3 AND turn.state='running'",
        params![agent_num, agent.generation, turn_id],
        |row| {
            Ok(NativeTurnProgress {
                turn_id: turn_id.clone(),
                native_seq: row.get(0)?,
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
        // No running counter here: the same text is not written again at every sample.
        next_step: format!(
            "{execution} has no native events, worktree changes or CPU or I/O growth in the family rooted at PID {} (event {event_seq}). Swarm will accept a terminal for the same turn or reconcile its exit.",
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

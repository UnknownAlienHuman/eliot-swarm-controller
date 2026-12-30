use super::native_events::{persist_effects, verified_native_event_cause_tx};
use super::*;

mod progress;
pub(super) use progress::agent_stall_subject;
pub use progress::{NativeTurnProgress, TurnStallEvidence};

#[derive(Debug, PartialEq, Eq)]
pub struct ActiveTurnRecovery {
    /// The bound send; `None` for a self-started native turn with no send,
    /// which reads back through the session's start command.
    pub command_id: Option<String>,
    pub turn_id: String,
    source_event_seq: i64,
}

/// The daemon monitor's readback result for one active turn.
#[derive(Debug)]
pub enum RecoveredTurn {
    /// A proven native terminal in `turn.completed` data shape.
    Terminal(Value),
    Interrupted,
}

impl Store {
    pub fn active_turn_recovery(&self, agent: &Agent) -> Result<Option<ActiveTurnRecovery>> {
        active_turn_recovery(&self.connection, agent)
    }

    /// Recheck the turn, native subject, and source episode in the same
    /// transaction that applies the normal reducer and terminal effects.
    pub fn settle_recovered_turn(
        &mut self,
        captured: &Agent,
        binding: &ActiveTurnRecovery,
        outcome: RecoveredTurn,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(agent) = load_agent_by_num(tx, parse_agent_id(&captured.id)?)? else {
                return Ok(Vec::new());
            };
            if agent.generation != captured.generation
                || active_turn_recovery(tx, &agent)?.as_ref() != Some(binding)
            {
                return Ok(Vec::new());
            }
            let mut data = match outcome {
                RecoveredTurn::Terminal(terminal) => terminal,
                RecoveredTurn::Interrupted => {
                    json!({"status":"interrupted","outcome":"interrupted"})
                }
            };
            if let Some(command_id) = &binding.command_id {
                data["command_id"] = json!(command_id);
            }
            data["turn_id"] = json!(binding.turn_id);
            data["source_event_seq"] = json!(binding.source_event_seq);
            // Size the final reply after adding the exact recovery bindings.
            core::limits::bound_terminal_text(&mut data, MAX_EVENT_BYTES);
            if encode_json(&data)?.len() > MAX_EVENT_BYTES
                && let Some(fields) = data.as_object_mut()
            {
                fields.remove("native_error");
                core::limits::bound_terminal_text(&mut data, MAX_EVENT_BYTES);
            }
            let native = NativeEvent {
                kind: "turn.completed".to_owned(),
                native_id: format!("snapshot:{}", binding.source_event_seq),
                data,
                ts: None,
            };
            let mut events = Vec::new();
            apply_session_event(tx, &agent, &native, now, &mut events)?;
            events.sort_by_key(|event| event.seq);
            Ok(events)
        })
    }
}

pub(crate) fn apply_session_event(
    tx: &Transaction<'_>,
    agent: &Agent,
    native: &NativeEvent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    let turn_id = native.data["turn_id"].as_str().unwrap_or_default();
    let (next, effects) = core::apply(agent, native, now)?;
    let cause =
        verified_native_event_cause_tx(tx, agent, agent_num, agent.generation, native, &effects)?;
    let mut event = DaemonEventInput::new(
        now,
        &native.kind,
        "turn",
        Some(agent_num),
        Some(agent.generation),
        native.data.clone(),
    );
    event.cause = cause.clone();

    if native.kind == "turn.completed" {
        super::native_events::settle_unfinished_tools_tx(
            tx, agent, agent_num, turn_id, now, events,
        )?;
    }
    let terminal = insert_daemon_event_input(tx, event)?;
    let terminal_seq = terminal.seq;
    events.push(terminal);
    let (commands, provider_events) = persist_effects(
        tx,
        &effects,
        agent_num,
        agent.generation,
        now,
        native,
        &next,
    )?;
    if let Some(event) = super::source_batches::provider_response_route_event_tx(
        tx,
        &next,
        native,
        "readback",
        terminal_seq,
        now,
    )? {
        events.push(event);
    }
    for command in commands {
        events.push(insert_daemon_command_event(
            tx,
            now,
            &command.kind(),
            Some(agent_num),
            Some(agent.generation),
            &command.command_id,
            command.data,
        )?);
    }
    for mut event in provider_events {
        if let (None, Some(cause)) = (&event.cause, &cause) {
            annotate_new_event_cause_tx(tx, &mut event, cause.clone())?;
        }
        events.push(event);
    }
    update_agent_projection(tx, &next)?;

    Ok(())
}

fn active_turn_recovery(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<ActiveTurnRecovery>> {
    let Some(turn_id) = agent.active_turn.as_deref().filter(|_| {
        !agent.observe_only && matches!(agent.state, AgentState::Busy | AgentState::Waiting)
    }) else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    // A source can fail between send dispatch and the committed turn.started.
    // Bind the window to that same send, never to an unrelated historical gap.
    let command: Option<(Option<String>, i64, bool)> = connection
        .query_row(
            "SELECT COALESCE(json_extract(start.data, '$.command_id'), (
                 SELECT turn.start_command_id FROM turns turn
                 WHERE turn.agent = start.agent AND turn.generation = start.generation
                   AND turn.turn_id = json_extract(start.data, '$.turn_id')
             )), COALESCE((
                 SELECT dispatch.seq FROM events dispatch
                 WHERE dispatch.agent = start.agent AND dispatch.generation = start.generation
                 AND dispatch.seq < start.seq AND dispatch.kind = 'command.dispatched'
                 AND json_extract(dispatch.data, '$.command_id') = json_extract(start.data, '$.command_id')
                 ORDER BY dispatch.seq DESC LIMIT 1
             ), start.seq), json_extract(start.data, '$.native_trigger') IS NOT NULL
             FROM events start
             WHERE start.agent = ?1 AND start.generation = ?2 AND start.kind = 'turn.started'
             AND json_extract(start.data, '$.turn_id') = ?3
             ORDER BY start.seq DESC LIMIT 1",
            params![agent_num, agent.generation, turn_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((command_id, start_seq, self_started)) = command else {
        return Ok(None);
    };
    if command_id.is_none() && !self_started {
        return Ok(None);
    }
    // Turn or source loss starts recovery. A gap naming only `message` is
    // coverage-only (one unpersisted message): the turn's outcome still
    // arrives on its healthy source, so it never starts outcome settlement.
    let trigger: Option<i64> = connection
        .query_row(
            "SELECT e.seq
             FROM events e INDEXED BY events_agent
             JOIN source_state s ON s.agent = e.agent AND s.generation = e.generation
                 AND s.source = json_extract(e.data, '$.source')
             WHERE e.agent = ?1 AND e.generation = ?2 AND e.seq > ?3
             AND s.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
             AND (e.kind = 'source.gap' OR (e.kind = 'source.closed' AND s.state = 'closed')
                 OR (e.kind = 'source.health'
                 AND s.health IN ('stale', 'error')
                 AND json_extract(e.data, '$.health') IN ('stale', 'error')))
             AND EXISTS (
                 SELECT 1 FROM source_owners o
                 WHERE o.agent = s.agent AND o.generation = s.generation AND o.source = s.source
                 AND o.family IN ('session', 'turn', 'message', 'tool', 'request')
                 AND (e.kind != 'source.gap' OR (o.family != 'message'
                     AND o.family IN (SELECT value FROM json_each(e.data, '$.families'))))
             )
             AND NOT EXISTS (
                 SELECT 1 FROM events ok INDEXED BY events_agent
                 WHERE ok.agent = e.agent AND ok.seq > e.seq AND ok.generation = e.generation
                 AND ok.kind = 'source.health' AND json_extract(ok.data, '$.source') = s.source
                 AND json_extract(ok.data, '$.health') = 'ok'
             )
             ORDER BY (e.kind = 'source.gap') DESC, e.seq DESC LIMIT 1",
            params![agent_num, agent.generation, start_seq],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    Ok(trigger.map(|source_event_seq| ActiveTurnRecovery {
        command_id,
        turn_id: turn_id.to_owned(),
        source_event_seq,
    }))
}

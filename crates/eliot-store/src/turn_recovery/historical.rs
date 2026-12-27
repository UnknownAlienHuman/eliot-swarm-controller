use super::*;
use crate::native_events::settle_acknowledged_interrupts_tx;
use eliot_core::api::TurnResolveStatus;

pub type HistoricalTurnCursor = (i64, i64, String);

/// A probe may read only the native subject recorded by this generation.
#[derive(Clone, Debug)]
pub struct HistoricalTurn {
    pub agent: Agent,
    pub generation: i64,
    pub turn_id: String,
    pub native_scope: String,
    pub native_ref: String,
    pub profile: Value,
    pub command_id: Option<String>,
    pub retained_terminal: Option<(i64, TurnResolveStatus)>,
}

impl Store {
    pub fn historical_unknown_turn(
        &self,
        agent: &str,
        generation: i64,
        turn: &str,
    ) -> Result<Option<HistoricalTurn>> {
        binding(&self.connection, parse_agent_id(agent)?, generation, turn)
    }

    /// Page indexed wake hints, not the history itself. A late native event
    /// can change the binding or prove a terminal without updating the Agent.
    pub fn historical_unknown_turn_keys(
        &self,
        after: Option<&HistoricalTurnCursor>,
    ) -> Result<Vec<(HistoricalTurnCursor, [i64; 4])>> {
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT t.agent,t.generation,t.turn_id,a.generation,a.updated_at,
                    COALESCE((SELECT MAX(last_store_seq) FROM source_state
                        WHERE agent=t.agent AND generation=t.generation
                          AND source IN ('stream','transcript')),0),
                    COALESCE((SELECT e.seq FROM events e INDEXED BY owner_inbox_turn_events
                        WHERE e.agent=t.agent AND e.generation=t.generation
                          AND json_type(e.data,'$.turn_id')='text'
                          AND CAST(json_extract(e.data,'$.turn_id') AS TEXT)=t.turn_id
                        ORDER BY e.seq DESC LIMIT 1),0)
                 FROM turns t INDEXED BY owner_inbox_unknown_turns
                 CROSS JOIN agents a ON a.id=t.agent
                 WHERE t.state='unknown' AND (t.agent,t.generation,t.turn_id) > (?1,?2,?3)
                   AND (t.generation<a.generation OR
                        (t.generation=a.generation AND a.active_turn IS NOT t.turn_id))
                 ORDER BY t.agent,t.generation,t.turn_id LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let after = after.cloned().unwrap_or_default();
        statement
            .query_map(
                params![after.0, after.1, after.2, MAX_PAGE_ENTRIES as i64],
                |r| {
                    Ok((
                        (r.get(0)?, r.get(1)?, r.get(2)?),
                        [r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?],
                    ))
                },
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    pub fn historical_unknown_turn_at(
        &self,
        key: &HistoricalTurnCursor,
    ) -> Result<Option<HistoricalTurn>> {
        binding(&self.connection, key.0, key.1, &key.2)
    }

    /// Settle the captured historical turn and any interrupt acknowledged for
    /// that exact turn. Agent state and custody remain independent.
    pub fn settle_historical_turn(
        &mut self,
        captured: &HistoricalTurn,
        status: TurnResolveStatus,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let num = parse_agent_id(&captured.agent.id)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let Some(current) = binding(&tx, num, captured.generation, &captured.turn_id)? else {
                return Ok(Vec::new());
            };
            if current.native_ref != captured.native_ref
                || current.native_scope != captured.native_scope
                || current.profile != captured.profile
                || current.command_id != captured.command_id
                || current
                    .retained_terminal
                    .is_some_and(|(_, value)| value != status)
                || captured.retained_terminal.is_some()
                    && current.retained_terminal != captured.retained_terminal
            {
                return Ok(Vec::new());
            }
            let outcome = match status {
                TurnResolveStatus::Completed => TurnOutcome::Success,
                TurnResolveStatus::Failed => TurnOutcome::Failure,
                TurnResolveStatus::Interrupted => TurnOutcome::Interrupted,
            };
            let updated = resolve_historical_unknown_turn(
                &tx,
                status.as_str(),
                outcome.as_str(),
                now,
                num,
                captured.generation,
                &captured.turn_id,
            )
            .map_err(sql_error!())?;
            if updated == 0 {
                return Ok(Vec::new());
            }
            let mut data = json!({
                "turn_id":captured.turn_id, "command_id":captured.command_id,
                "status":status.as_str(), "outcome":outcome.as_str(), "resolution_source":"native",
                "evidence":"native_history",
            });
            if let Some((seq, _)) = current.retained_terminal {
                data["native_event_seq"] = json!(seq);
                data["evidence"] = json!("retained_native_terminal");
            }
            let mut events = vec![insert_daemon_event(
                &tx,
                now,
                "turn.resolved",
                "turn",
                Some(num),
                Some(captured.generation),
                data,
            )?];
            for receipt in settle_acknowledged_interrupts_tx(
                &tx,
                num,
                captured.generation,
                &captured.turn_id,
                outcome,
                now,
            )? {
                events.push(receipt.commit(&tx, num, captured.generation, now)?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn binding(
    db: &Connection,
    num: i64,
    generation: i64,
    turn: &str,
) -> Result<Option<HistoricalTurn>> {
    let Some(agent) = load_agent_by_num(db, num)? else {
        return Ok(None);
    };
    if generation > agent.generation
        || (generation == agent.generation && agent.active_turn.as_deref() == Some(turn))
        || load_turn(db, num, generation, turn)?.is_none_or(|turn| turn.state != TurnState::Unknown)
    {
        return Ok(None);
    }
    // A generation's native rows are few: seek them instead of walking the
    // Agent's whole history for two session rows.
    let mut statement = db
        .prepare_cached(
            "SELECT DISTINCT json_extract(data,'$.native_scope'),json_extract(data,'$.native_ref')
         FROM events INDEXED BY events_native
         WHERE agent=?1 AND generation=?2 AND kind='session.ready' AND source='stream'
           AND native_id IS NOT NULL
           AND json_type(data,'$.native_scope')='text' AND json_type(data,'$.native_ref')='text'
         LIMIT 2",
        )
        .map_err(sql_error!())?;
    let subjects = statement
        .query_map(params![num, generation], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let [(scope, reference)] = subjects.as_slice() else {
        return Ok(None);
    };
    // The turn-endpoint index seeks this turn's start rows directly instead
    // of walking the Agent's whole history.
    let mut starts = db
        .prepare_cached(
            "SELECT DISTINCT json_extract(data,'$.command_id') FROM events INDEXED BY attention_turn_endpoints
         WHERE agent=?1 AND generation=?2 AND kind='turn.started'
           AND (source='stream' OR (?4 AND source='transcript'))
           AND native_id IS NOT NULL AND json_extract(data,'$.turn_id')=?3
         LIMIT 2",
        )
        .map_err(sql_error!())?;
    let start = starts
        .query_map(params![num, generation, turn, agent.observe_only], |r| {
            r.get::<_, Option<String>>(0)
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let [command_id] = start.as_slice() else {
        return Ok(None);
    };
    let mut terminals = db
        .prepare_cached(
            "SELECT seq,json_extract(data,'$.status'),json_extract(data,'$.outcome')
         FROM events INDEXED BY attention_turn_endpoints
         WHERE agent=?1 AND generation=?2 AND kind='turn.completed'
           AND (source='stream' OR (?5 AND source='transcript'))
           AND native_id IS NOT NULL AND json_extract(data,'$.turn_id')=?3
           AND json_extract(data,'$.command_id') IS ?4
         LIMIT 2",
        )
        .map_err(sql_error!())?;
    let rows = terminals
        .query_map(
            params![num, generation, turn, command_id, agent.observe_only],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let retained_terminal = match rows.as_slice() {
        [] => None,
        [(seq, status, outcome)] => {
            let status = match (status.as_deref(), outcome.as_deref()) {
                (Some("completed"), Some("success")) => TurnResolveStatus::Completed,
                (Some("failed"), Some("failure")) => TurnResolveStatus::Failed,
                (Some("interrupted" | "interrupted_by_owner"), Some("interrupted")) => {
                    TurnResolveStatus::Interrupted
                }
                _ => return Ok(None),
            };
            Some((*seq, status))
        }
        _ => return Ok(None),
    };
    let snapshot = db.query_row(
        "SELECT json_extract(args,'$.profile_snapshot') FROM commands
         WHERE target=?1 AND generation=?2 AND verb IN ('launch','resume','attach') AND state='applied'
           AND json_type(args,'$.profile_snapshot')='object'
         ORDER BY rowid DESC LIMIT 1",
        params![num,generation],|r|r.get::<_,String>(0),
    ).optional().map_err(sql_error!())?;
    let profile = match snapshot {
        Some(snapshot) => decode_json(&snapshot)?,
        None if agent.native_scope.as_ref() == Some(scope)
            && agent.native_ref.as_ref() == Some(reference) =>
        {
            agent.profile_snapshot.clone()
        }
        None if retained_terminal.is_some() => Value::Null,
        None => return Ok(None),
    };
    Ok(Some(HistoricalTurn {
        agent,
        generation,
        turn_id: turn.to_owned(),
        native_scope: scope.clone(),
        native_ref: reference.clone(),
        profile,
        command_id: command_id.clone(),
        retained_terminal,
    }))
}

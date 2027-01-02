use super::*;

impl Store {
    /// Latest retained terminal for this exact turn, for diagnostic fields
    /// that are deliberately not a second persisted Turn projection.
    pub fn turn_terminal_event(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<Option<Event>> {
        let record = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY owner_inbox_turn_events
             WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.completed'
               AND json_type(data, '$.turn_id') = 'text'
               AND CAST(json_extract(data, '$.turn_id') AS TEXT) = ?3
             ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation, turn_id],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        record.map(event_from_record).transpose()
    }

    pub fn get_turn(&self, agent: &str, generation: i64, turn_id: &str) -> Result<Option<Turn>> {
        let agent_num = parse_agent_id(agent)?;
        load_turn(&self.connection, agent_num, generation, turn_id)
    }

    /// Return the retained starting SEND command for an exact generation/turn.
    /// Legacy rows without a unique retained binding remain unbound.
    pub fn turn_command_id(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<Option<String>> {
        let agent_num = parse_agent_id(agent)?;
        Ok(
            load_turn_record(&self.connection, agent_num, generation, turn_id)?
                .and_then(|turn| turn.start_command_id),
        )
    }

    pub fn list_turns(&self, agent: &str, generation: i64, limit: usize) -> Result<Vec<Turn>> {
        validate_limit(limit)?;
        let agent_num = parse_agent_id(agent)?;
        let Some(agent_row) = load_agent_record(&self.connection, agent_num)? else {
            return Err(Error::new(
                ErrorCode::NotFound,
                format!("Agent {agent} was not found"),
            ));
        };
        let harness = agent_row.harness;
        let mut statement = self
            .connection
            .prepare(
                "SELECT turns.*
                 FROM turns WHERE agent = ?1 AND generation = ?2
                 ORDER BY COALESCE(started_at, completed_at, 0) DESC, turn_id DESC
                 LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, limit as i64],
                turn_record_from_row,
            )
            .map_err(sql_error!())?;
        let mut turns = Vec::new();
        for row in rows {
            turns.push(turn_from_record(row.map_err(sql_error!())?, &harness)?);
        }
        enforce_page_bytes(&mut turns)?;
        Ok(turns)
    }

    /// Latest terminal process events (`agent.lost`, `agent.failed`, and an
    /// idle `agent.stopped` recorded before restart) for one generation,
    /// newest first. Powers `diagnose` process/exit steps: the exit code,
    /// NTSTATUS and redacted stderr tail ride on these events.
    /// Bounded like every other page; at most `limit` rows. The stopped
    /// branch seeks the partial index so an absent terminal proves nothing
    /// over the Agent's wider journal; the failed/lost branch keeps its
    /// existing covering seek.
    pub fn latest_agent_terminal_events(
        &self,
        agent: &str,
        generation: i64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        let agent_num = parse_agent_id(agent)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY autonomy_fleet_agent_state_event
                 WHERE agent = ?1 AND generation = ?2 AND kind IN ('agent.failed', 'agent.lost')
                 UNION ALL
                 SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_diagnose_stopped
                 WHERE agent = ?1 AND generation = ?2 AND kind = 'agent.stopped'
                   AND json_extract(data, '$.reason') = 'owned_exit_before_restart'
                 ORDER BY seq DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, limit as i64],
                event_record_from_row,
            )
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        Ok(events)
    }

    pub fn read_events(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
    ) -> Result<Vec<Event>> {
        self.require_retained(after)?;
        self.read_retained_events(after, limit, through)
    }

    /// Read physical rows after the caller has checked its replay floor.
    pub fn read_retained_events(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        if after < 0 || through.is_some_and(|bound| bound < after) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid event sequence bounds",
            ));
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events
                 WHERE seq > ?1 AND (?2 IS NULL OR seq <= ?2)
                 ORDER BY seq LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, through, limit as i64], event_record_from_row)
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        enforce_page_bytes(&mut events)?;
        Ok(events)
    }

    /// Agent-filtered replay through the `events_agent (agent, seq)` index:
    /// rows of the named Agents in `(after, through]`, restricted to `kinds`
    /// and `sources` when those are nonempty, in sequence order, at most
    /// `limit` rows within the page byte bound. The work is bounded by the
    /// named Agents' own rows, never by the rest of the journal. The caller
    /// checks the replay floor for the filter before reading. Agent-less
    /// `var.changed` facts whose encoded scope is in `var_scopes` ride
    /// along through the `events_kind` index, so an Agent waiting on a
    /// variable it can read sees the version bump; the fact never carries
    /// the value.
    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    pub fn read_agent_events(
        &self,
        agents: &[i64],
        kinds: &[&str],
        sources: &[&str],
        var_scopes: &[&str],
        after: i64,
        through: i64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        validate_limit(limit)?;
        if after < 0 || through < after {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid event sequence bounds",
            ));
        }
        if [agents.len(), kinds.len(), sources.len(), var_scopes.len()]
            .into_iter()
            .any(|len| len > MAX_PAGE_ENTRIES)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "agent event reads take at most 1,000 Agents, kinds or sources",
            ));
        }
        if agents.is_empty() && var_scopes.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = |count: usize| vec!["?"; count].join(",");
        let mut sql = format!(
            "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY events_agent
             WHERE agent IN ({}) AND seq > ? AND seq <= ?",
            placeholders(agents.len())
        );
        if !kinds.is_empty() {
            sql.push_str(&format!(" AND kind IN ({})", placeholders(kinds.len())));
        }
        if !sources.is_empty() {
            sql.push_str(&format!(" AND source IN ({})", placeholders(sources.len())));
        }
        sql.push_str(" ORDER BY seq LIMIT ?");
        let mut values: Vec<rusqlite::types::Value> =
            agents.iter().map(|agent| (*agent).into()).collect();
        values.push(after.into());
        values.push(through.into());
        values.extend(kinds.iter().map(|kind| (*kind).to_owned().into()));
        values.extend(sources.iter().map(|source| (*source).to_owned().into()));
        values.push((limit as i64).into());
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(values), event_record_from_row)
            .map_err(sql_error!())?;
        let mut events = Vec::new();
        for row in rows {
            events.push(event_from_record(row.map_err(sql_error!())?)?);
        }
        if !var_scopes.is_empty() && (kinds.is_empty() || kinds.contains(&"var.changed")) {
            let mut sql = format!(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_kind
                 WHERE kind = 'var.changed' AND seq > ? AND seq <= ? AND agent IS NULL
                   AND json_extract(data, '$.scope') IN ({})",
                placeholders(var_scopes.len())
            );
            if !sources.is_empty() {
                sql.push_str(&format!(" AND source IN ({})", placeholders(sources.len())));
            }
            sql.push_str(" ORDER BY seq LIMIT ?");
            let mut values: Vec<rusqlite::types::Value> = vec![after.into(), through.into()];
            values.extend(var_scopes.iter().map(|scope| (*scope).to_owned().into()));
            values.extend(sources.iter().map(|source| (*source).to_owned().into()));
            values.push((limit as i64).into());
            let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
            let rows = statement
                .query_map(rusqlite::params_from_iter(values), event_record_from_row)
                .map_err(sql_error!())?;
            for row in rows {
                events.push(event_from_record(row.map_err(sql_error!())?)?);
            }
            events.sort_by_key(|event| event.seq);
            events.truncate(limit);
        }
        enforce_page_bytes(&mut events)?;
        Ok(events)
    }

    /// Replay must report pruned history instead of silently omitting it.
    pub(crate) fn require_retained(&self, after: i64) -> Result<()> {
        let retained = retention::coverage_pruned_through(&self.connection)?;
        if after < retained {
            return Err(Error::new(
                ErrorCode::HistoryGap,
                format!(
                    "requested event history is no longer fully retained. Earliest resume cursor is {retained}."
                ),
            ));
        }
        Ok(())
    }

    pub fn event_bounds(&self) -> Result<core::api::EventsBoundsResponse> {
        Ok(core::api::EventsBoundsResponse {
            pruned_through: retention::coverage_pruned_through(&self.connection)?,
            hi: self.high_water()?,
        })
    }

    pub fn high_water(&self) -> Result<i64> {
        event_high_water(&self.connection)
    }
}

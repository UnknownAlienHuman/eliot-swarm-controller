use super::*;

#[derive(Clone, Debug)]
pub struct NativeBranchSwitchCandidate {
    pub agent: String,
    pub generation: i64,
    pub start_seq: i64,
    pub terminal_seq: i64,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
}

/// Bounded evidence for tools in one exact, retained turn. Unknown includes
/// missing turn history, a tool-family source gap, or a truncated event tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveToolCoverage {
    Unknown,
    Clear,
    Active { count: usize },
}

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
             WHERE agent = ?1 AND generation = ?2 AND kind IN ('turn.completed', 'turn.unknown')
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

    /// Set-based unknown-turn mask for one exact page: the subset of
    /// `turn_ids` with an unsettled command whose outcome is uncertain in
    /// Store or the daemon's write-fault overlay. Both id sets encode once
    /// per page; the query rides the `commands_turn_unknown` partial index
    /// instead of rescanning command history per turn.
    pub fn turns_with_unknown_commands(
        &self,
        agent: &str,
        generation: i64,
        turn_ids: &[String],
        memory_unknown: &[String],
    ) -> Result<HashSet<String>> {
        let keys = turn_ids
            .iter()
            .cloned()
            .map(|turn_id| (generation, turn_id))
            .collect::<Vec<_>>();
        Ok(self
            .turns_with_unknown_commands_for_page(agent, &keys, memory_unknown)?
            .into_iter()
            .map(|(_, turn_id)| turn_id)
            .collect())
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
        self.connection
            .query_row(
                "SELECT start_command_id FROM turns
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3
                   AND start_command_id IS NOT NULL",
                params![agent_num, generation, turn_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Stable sequence for the current unhealthy source episode. The caller
    /// first checks the current projected state; this reads only committed
    /// source transitions and does not infer health from silence.
    pub fn latest_unhealthy_source_event_seq(
        &self,
        agent: &str,
        generation: i64,
        source: &str,
    ) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT seq FROM events
                 WHERE agent = ?1 AND generation = ?2
                   AND kind IN ('source.health', 'source.closed')
                   AND json_extract(data, '$.source') = ?3
                   AND (json_extract(data, '$.state') = 'closed'
                        OR json_extract(data, '$.health') IN ('slow', 'stale', 'error'))
                 ORDER BY seq DESC LIMIT 1",
                params![agent_num, generation, source],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Summarize exact-turn tool events only when the retained history proves
    /// coverage. No tool names, arguments, or outputs leave Store.
    pub fn active_tool_coverage(
        &self,
        agent: &str,
        generation: i64,
        turn_id: &str,
    ) -> Result<ActiveToolCoverage> {
        const MAX_TOOL_EVENTS: usize = 512;
        const MAX_GAP_EVENTS: usize = 128;

        let agent_num = parse_agent_id(agent)?;
        let start_seq: Option<i64> = self
            .connection
            .query_row(
                "SELECT seq FROM events
                 WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.started'
                   AND json_extract(data, '$.turn_id') = ?3
                 ORDER BY seq DESC LIMIT 1",
                params![agent_num, generation, turn_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(start_seq) = start_seq else {
            return Ok(ActiveToolCoverage::Unknown);
        };

        let (tool_owners, healthy_tool_owners): (i64, i64) = self
            .connection
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(CASE
                     WHEN s.state = 'open' AND s.health = 'ok' THEN 1 ELSE 0 END), 0)
                 FROM source_owners o JOIN source_state s
                   ON s.agent = o.agent AND s.generation = o.generation AND s.source = o.source
                 WHERE o.agent = ?1 AND o.generation = ?2 AND o.family = 'tool'",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql_error!())?;
        if tool_owners == 0 || tool_owners != healthy_tool_owners {
            return Ok(ActiveToolCoverage::Unknown);
        }

        let mut gaps = self
            .connection
            .prepare(
                "SELECT data FROM events
                 WHERE agent = ?1 AND generation = ?2 AND seq > ?3 AND kind = 'source.gap'
                 ORDER BY seq LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let gap_rows = gaps
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_seq,
                    (MAX_GAP_EVENTS + 1) as i64
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let mut gap_count = 0_usize;
        for row in gap_rows {
            gap_count += 1;
            if gap_count > MAX_GAP_EVENTS {
                return Ok(ActiveToolCoverage::Unknown);
            }
            let data = decode_json(&row.map_err(sql_error!())?)?;
            if data
                .get("families")
                .and_then(Value::as_array)
                .is_some_and(|families| {
                    families
                        .iter()
                        .any(|family| family.as_str() == Some("tool"))
                })
            {
                return Ok(ActiveToolCoverage::Unknown);
            }
        }

        let mut statement = self
            .connection
            .prepare(
                "SELECT kind, data FROM events
                 WHERE agent = ?1 AND generation = ?2 AND seq > ?3
                   AND kind IN ('tool.started', 'tool.completed')
                   AND json_extract(data, '$.turn_id') = ?4
                 ORDER BY seq LIMIT ?5",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_seq,
                    turn_id,
                    (MAX_TOOL_EVENTS + 1) as i64
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(sql_error!())?;
        let mut active = HashSet::new();
        let mut event_count = 0_usize;
        for row in rows {
            event_count += 1;
            if event_count > MAX_TOOL_EVENTS {
                return Ok(ActiveToolCoverage::Unknown);
            }
            let (kind, raw_data) = row.map_err(sql_error!())?;
            let data = decode_json(&raw_data)?;
            let Some(key) = data
                .get("item_id")
                .or_else(|| data.get("tool_call_id"))
                .or_else(|| data.get("tool_id"))
                .or_else(|| data.get("call_id"))
                .or_else(|| data.get("tool_use_id"))
                .or_else(|| data.get("toolUseId"))
                .or_else(|| data.get("itemId"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            else {
                return Ok(ActiveToolCoverage::Unknown);
            };
            match kind.as_str() {
                "tool.started" => {
                    active.insert(key.to_owned());
                }
                "tool.completed" if active.remove(key) => {}
                _ => return Ok(ActiveToolCoverage::Unknown),
            }
        }
        if event_count == 0 {
            return Ok(ActiveToolCoverage::Unknown);
        }
        Ok(if active.is_empty() {
            ActiveToolCoverage::Clear
        } else {
            ActiveToolCoverage::Active {
                count: active.len(),
            }
        })
    }

    /// Find the newest retained generation with a turn at or before the resume source.
    pub fn latest_retained_turn_generation(
        &self,
        agent: &str,
        through_generation: i64,
    ) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT MAX(generation) FROM turns WHERE agent = ?1 AND generation <= ?2",
                params![agent_num, through_generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn list_turns(&self, agent: &str, generation: i64, limit: usize) -> Result<Vec<Turn>> {
        validate_limit(limit)?;
        let agent_num = parse_agent_id(agent)?;
        let Some(agent_row) = load_agent_by_num(&self.connection, agent_num)? else {
            return Err(Error::new(
                ErrorCode::NotFound,
                format!("Agent {agent} was not found"),
            ));
        };
        let harness = agent_row.harness;
        let mut statement = self
            .connection
            .prepare(
                "SELECT agent, generation, turn_id, state, status, outcome, native_status,
                        final_text, started_at, completed_at, usage, config_revision, preceded_by,
                        resolution_source, effective_model, native_error_message, native_trigger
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

    /// Read one checkout's native evidence near its observed reflog transition.
    /// The owner is scoped to the preceding generation. Other Agents must be
    /// bound to the same worktree, with a turn overlapping the transition.
    pub fn native_branch_switch_candidates(
        &self,
        agent: &str,
        generation: i64,
        workspace: &str,
        branch: &str,
        observed_at_ms: i64,
    ) -> Result<Vec<NativeBranchSwitchCandidate>> {
        let agent_num = parse_agent_id(agent)?;
        let window_start = observed_at_ms.saturating_sub(1_000);
        let window_end = observed_at_ms.saturating_add(1_000);
        // A pending resume can still carry the preceding generation. Anchor
        // the range to the applied start that actually preceded the checkout.
        let start_ms: Option<i64> = self
            .connection
            .query_row(
                "SELECT created_at FROM commands
                 WHERE target = ?1 AND generation = ?2 AND state = 'applied'
                   AND verb IN ('launch', 'resume') AND created_at <= ?3
                 ORDER BY created_at DESC, id DESC LIMIT 1",
                params![agent_num, generation, window_end],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let start_ms = start_ms.ok_or_else(|| {
            Error::new(
                ErrorCode::WorkspaceBranchUnattributed,
                "the preceding generation's applied start is no longer retained",
            )
        })?;
        let display_workspace = core::display_path(workspace);
        let verbatim_workspace = core::verbatim_path(std::path::Path::new(workspace))
            .to_string_lossy()
            .into_owned();
        let workspace_filter = |column: &str| {
            if cfg!(windows) {
                format!(
                    "lower(replace({column}, char(92), '/')) IN (
                        lower(replace(?6, char(92), '/')), lower(replace(?7, char(92), '/')),
                        lower(replace(?8, char(92), '/')))"
                )
            } else {
                format!("{column} IN (?6, ?7, ?8)")
            }
        };
        let bound_workspace_filter = workspace_filter("a.workspace");
        let legacy_workspace_filter =
            workspace_filter("json_extract(c.data, '$.git_branch_switch.cwd')");
        // These predicates match the existing partial indexes. Seek starts by
        // generation and time, then seek the matching terminal in that turn.
        let index_kinds = "'turn.started', 'turn.completed', 'message.completed',
                           'tool.started', 'tool.completed', 'request.opened',
                           'request.resolved', 'request.closed'";
        let mut statement = self
            .connection
            .prepare(&format!(
                "WITH scoped_turns AS (
                     SELECT t.agent, t.generation, t.turn_id, t.started_at
                     FROM turns t INDEXED BY turns_agent_result_order
                     WHERE t.agent = ?1 AND t.generation = ?2
                       AND t.started_at <= ?5 AND (t.completed_at IS NULL OR t.completed_at >= ?4)
                     UNION ALL
                     SELECT t.agent, t.generation, t.turn_id, t.started_at
                     FROM agents a CROSS JOIN turns t INDEXED BY turns_agent_result_order
                     WHERE a.id <> ?1 AND {bound_workspace_filter} AND t.agent = a.id
                       AND t.started_at <= ?5 AND (t.completed_at IS NULL OR t.completed_at >= ?4)
                 )
                 SELECT c.agent, c.generation, c.seq, s.seq, s.ts, s.data, c.data
                 FROM scoped_turns t
                 CROSS JOIN events s INDEXED BY events_native_progress_time
                 CROSS JOIN events c INDEXED BY attention_native_turn_activity
                 WHERE s.agent = t.agent AND s.generation = t.generation
                   AND s.ts BETWEEN CASE WHEN t.agent = ?1 THEN MAX(t.started_at, ?3)
                                         ELSE t.started_at END AND ?5
                   AND s.kind = 'tool.started' AND s.source = 'stream' AND s.native_id IS NOT NULL
                   AND s.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND s.kind IN ({index_kinds})
                   AND json_extract(s.data, '$.turn_id') = t.turn_id
                   AND c.agent = t.agent AND c.generation = t.generation AND c.seq > s.seq
                   AND json_extract(c.data, '$.turn_id') = json_extract(s.data, '$.turn_id')
                   AND json_extract(c.data, '$.item_id') = json_extract(s.data, '$.item_id')
                   AND c.kind = 'tool.completed' AND c.source = 'stream' AND c.native_id IS NOT NULL
                   AND c.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                   AND c.kind IN ({index_kinds})
                   AND json_extract(c.data, '$.status') = 'completed'
                   AND (({legacy_workspace_filter}
                         AND json_extract(c.data, '$.git_branch_switch.branch') IS NOT NULL)
                        OR (json_extract(s.data, '$.tool') = 'commandExecution'
                            AND json_extract(c.data, '$.exit_code') = 0
                            AND json_type(s.data, '$.cwd') = 'text')
                        OR (json_extract(c.data, '$.tool_kind') = 'shell'
                            AND json_extract(s.data, '$.tool_kind') = 'shell'
                            AND json_type(c.data, '$.shell_execution_cwd') = 'text'))
                 ORDER BY c.seq DESC"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    agent_num,
                    generation,
                    start_ms,
                    window_start,
                    window_end,
                    workspace,
                    display_workspace,
                    verbatim_workspace
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                },
            )
            .map_err(sql_error!())?;
        let mut candidates = Vec::new();
        for row in rows {
            let (
                agent_num,
                generation,
                terminal_seq,
                start_seq,
                start_ts,
                start_data,
                terminal_data,
            ) = row.map_err(sql_error!())?;
            let start: Value = serde_json::from_str(&start_data).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid native tool start event",
                )
            })?;
            let terminal: Value = serde_json::from_str(&terminal_data).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid native tool terminal event",
                )
            })?;
            let Some(checkout) = workspace::native_branch_checkout(&start, &terminal, start_ts)
            else {
                continue;
            };
            if !workspace::checkout_target_matches(&checkout, branch)
                || core::workspace_path_key(&checkout.cwd) != core::workspace_path_key(workspace)
                || checkout.started_at_ms > window_end
                || checkout.completed_at_ms < window_start
            {
                continue;
            }
            if candidates.len() == 64 {
                return Err(Error::new(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "native checkout evidence reached its read bound",
                ));
            }
            candidates.push(NativeBranchSwitchCandidate {
                agent: format!("a{agent_num}"),
                generation,
                start_seq,
                terminal_seq,
                started_at_ms: checkout.started_at_ms,
                completed_at_ms: checkout.completed_at_ms,
            });
        }
        Ok(candidates)
    }

    pub fn high_water(&self) -> Result<i64> {
        event_high_water(&self.connection)
    }
}

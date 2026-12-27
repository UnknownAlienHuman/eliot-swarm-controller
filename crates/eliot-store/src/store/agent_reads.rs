use super::*;

/// Live Agent rows that can still produce work. Shared by the bounded drain
/// list and its total for the same honest-truncation reason as unsettled
/// commands.
pub(crate) const NONTERMINAL_AGENTS_WHERE: &str =
    "observe_only = 0 AND state IN ('created', 'starting', 'idle', 'busy', 'waiting')";

pub(crate) const AGENT_RECORD_COLUMNS: &str = "agents.*";

#[derive(Default)]
pub(crate) struct SnapshotAgentCache {
    last: Option<(i64, Agent)>,
}

/// One retained loss row for attention startup reconciliation. `event_seq`
/// is `None` when the exact `agent.lost` evidence was pruned or never
/// retained; the row must then be skipped, never synthesized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct StartupLoss {
    pub agent: String,
    pub agent_num: i64,
    pub generation: i64,
    pub event_seq: Option<i64>,
    pub updated_at: i64,
}

impl Store {
    pub fn get_agent(&self, id: &str) -> Result<Option<Agent>> {
        self.load_snapshot_agent(parse_agent_id(id)?)
    }

    /// Native sessions recorded for one Agent across all its generations.
    /// See [`native_events::agent_native_sessions`].
    pub fn agent_native_sessions(&self, agent_id: &str) -> Result<Vec<(String, String)>> {
        native_events::agent_native_sessions(&self.connection, agent_id)
    }

    pub(crate) fn load_snapshot_agent(&self, agent_num: i64) -> Result<Option<Agent>> {
        if let Some(cache) = self.snapshot_agent.borrow().as_ref()
            && let Some((id, agent)) = cache.last.as_ref()
            && *id == agent_num
        {
            return Ok(Some(agent.clone()));
        }
        let agent = load_agent_by_num(&self.connection, agent_num)?;
        if let Some(cache) = self.snapshot_agent.borrow_mut().as_mut() {
            cache.last = agent.as_ref().map(|agent| (agent_num, agent.clone()));
        }
        Ok(agent)
    }
}

impl Store {
    /// Load the current-generation token for native environment installation.
    pub fn get_agent_token(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        let agent_num = parse_agent_id(agent)?;
        Ok(load_agent_record(&self.connection, agent_num)?
            .filter(|row| row.generation == generation && !row.observe_only)
            .and_then(|row| row.token))
    }

    /// All agents after the cursor, oldest first, with an explicit
    /// truncation flag: the byte cap can cut the page below `limit`, so
    /// callers must carry the flag forward instead of treating a short page
    /// as complete.
    pub fn list_agents(&self, after: Option<&str>, limit: usize) -> Result<(Vec<Agent>, bool)> {
        validate_limit(limit)?;
        let after_num = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        self.agent_page(
            "SELECT agents.* FROM agents WHERE id > ?1 ORDER BY id LIMIT ?2",
            params![after_num, limit as i64],
        )
    }

    /// Only retained generations with an applied upgrade Stop can yield a
    /// Resume. This index lookup is discovery, not authority: the latest
    /// Stop may belong to the Owner and the bound Resume may already exist.
    pub fn list_harness_upgrade_resume_agents(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Agent>, bool)> {
        self.ensure_committed_reads()?;
        validate_limit(limit)?;
        let after_num = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        self.agent_page(
            "SELECT a.* FROM agents AS a
              WHERE a.state='stopped' AND a.id>?1 AND EXISTS (
                SELECT 1 FROM commands c INDEXED BY commands_target
                 WHERE c.target=a.id AND c.generation=a.generation
                   AND c.verb='stop' AND c.state='applied' AND c.principal=?3
              ) ORDER BY a.id LIMIT ?2",
            params![after_num, limit as i64, HARNESS_UPGRADE_PRINCIPAL],
        )
    }

    fn agent_page(&self, sql: &str, params: impl rusqlite::Params) -> Result<(Vec<Agent>, bool)> {
        let mut statement = self.connection.prepare(sql).map_err(sql_error!())?;
        let rows = statement
            .query_map(params, agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        let fetched = agents.len();
        enforce_page_bytes(&mut agents)?;
        let truncated = agents.len() < fetched;
        Ok((agents, truncated))
    }

    /// Page routed attention candidates. Registration existence is an indexed
    /// candidate check; child activity is inspected in separate bounded pages.
    pub fn list_attention_agents(&self, after: Option<&str>, limit: usize) -> Result<Vec<Agent>> {
        validate_limit(limit)?;
        let after_num = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare(
                "SELECT agents.* FROM agents
                 WHERE id IN (
                     SELECT id FROM (
                         SELECT id FROM agents INDEXED BY agents_attention_active
                         WHERE id > ?1 AND observe_only = 0 AND state IN ('busy', 'waiting')
                         ORDER BY id LIMIT ?2
                     )
                     UNION
                     SELECT id FROM (
                         SELECT r.producer AS id
                         FROM native_child_registrations r INDEXED BY native_children_producer
                         CROSS JOIN agents a
                         WHERE r.producer > ?1 AND a.id = r.producer
                           AND a.generation = r.producer_generation AND a.observe_only = 0
                           AND a.state NOT IN ('stopped', 'failed')
                         GROUP BY r.producer ORDER BY r.producer LIMIT ?2
                     )
                 )
                 ORDER BY id LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after_num, limit as i64], agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        enforce_page_bytes(&mut agents)?;
        Ok(agents)
    }

    /// One bounded page of retained loss evidence for attention startup:
    /// currently-`lost` Agents with their latest `agent.lost` sequence, most
    /// recently updated first. Callers drain every page through the `after`
    /// cursor (the last row's `(updated_at, id)`), so eligible evidence is
    /// never permanently omitted; each step stays bounded. A `None` sequence
    /// means the exact `agent.lost` evidence was pruned or never retained:
    /// callers skip that row rather than synthesizing an event identity.
    /// Callers deduplicate reported incidents through the existing
    /// `AgentLost` handling per incident.
    pub fn startup_lost_agents(
        &self,
        limit: usize,
        after: Option<(i64, i64)>,
    ) -> Result<Vec<StartupLoss>> {
        validate_limit(limit)?;
        let (updated_at, id) = after.unwrap_or((i64::MAX, i64::MAX));
        let mut statement = self
            .connection
            .prepare(
                "SELECT id, generation, updated_at FROM agents INDEXED BY agents_lost_recent
                 WHERE observe_only = 0 AND state = 'lost'
                   AND (updated_at, id) < (?1, ?2)
                 ORDER BY updated_at DESC, id DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![updated_at, id, limit as i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(row.map_err(sql_error!())?);
        }
        let mut losses = Vec::with_capacity(agents.len());
        for (num, generation, row_updated_at) in agents {
            let seq = latest_lost_seq(&self.connection, num, generation)?;
            losses.push(StartupLoss {
                agent: format_agent_id(num),
                agent_num: num,
                generation,
                event_seq: seq,
                updated_at: row_updated_at,
            });
        }
        enforce_page_bytes(&mut losses)?;
        Ok(losses)
    }

    /// Latest retained `agent.lost` sequence for one Agent generation, for
    /// attention checks that meet a lost Agent through a non-loss trigger
    /// (a sweep must report the same deterministic loss identity as the
    /// `agent.lost` event path). `None` when the exact evidence was pruned
    /// or never retained: callers skip that row rather than synthesizing an
    /// event identity.
    pub fn latest_lost_event_seq(&self, agent: &str, generation: i64) -> Result<Option<i64>> {
        let agent_num = parse_agent_id(agent)?;
        latest_lost_seq(&self.connection, agent_num, generation)
    }

    /// Timestamp of one retained event, for deterministic loss-report
    /// identity. `None` when the evidence was pruned.
    pub fn daemon_event_timestamp(&self, seq: i64) -> Result<Option<i64>> {
        self.connection
            .query_row(
                "SELECT ts FROM events WHERE seq = ?1",
                params![seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Whether an attention incident event with this incident id is retained.
    /// Startup reconciliation uses it to make a post-restart re-report of the
    /// same loss evidence a no-op without a second incident ledger.
    pub fn attention_incident_exists(&self, incident_id: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM events
                     WHERE kind = 'x.user.agent.attention'
                       AND json_extract(data, '$.data.incident_id') = ?1
                 )",
                params![incident_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Whether Swarm already mailed this retained fact to the recipient.
    pub fn swarm_mail_thread_exists(&self, thread: &str, recipient: &str) -> Result<bool> {
        let num = parse_agent_id(recipient)?;
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM messages WHERE thread = ?1 AND recipient = ?2 AND sender = 'swarm'
                 )",
                params![thread, num],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Match an attention mutation's committed delivery even if the Agent
    /// now reports a different supervisor. The write ID by itself proves
    /// neither the sender nor the incident.
    pub fn swarm_mail_receipt_matches_thread(&self, id: &str, thread: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM writes w JOIN json_each(w.result,'$.deliveries') d
                    JOIN messages m ON m.delivery_id=json_extract(d.value,'$.delivery_id')
                    WHERE w.id=?1 AND w.principal='owner' AND w.method='mail.send'
                      AND m.sender='swarm' AND m.thread=?2
                      AND 'a'||m.recipient=json_extract(d.value,'$.recipient')
                      AND m.recipient_generation=json_extract(d.value,'$.recipient_generation')
                )",
                params![id, thread],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Whether an owner notice naming this attention incident was committed.
    /// The notice text names the incident id, which is unique per incident.
    pub fn attention_owner_notice_exists(&self, incident_id: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM events
                     WHERE kind = 'x.user.notify'
                       AND json_extract(data, '$.message') LIKE '%' || ?1 || '%'
                 )",
                params![incident_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Return live Agent projections independently of historical-row volume.
    pub fn list_nonterminal_agents(&self, limit: usize) -> Result<Vec<Agent>> {
        validate_limit(limit)?;
        let sql = format!(
            "SELECT agents.* FROM agents WHERE {NONTERMINAL_AGENTS_WHERE} ORDER BY id LIMIT ?1"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], agent_record_from_row)
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(agent_from_record(
                &self.connection,
                row.map_err(sql_error!())?,
            )?);
        }
        enforce_page_bytes(&mut agents)?;
        Ok(agents)
    }

    /// Total nonterminal Agents ignoring the drain list bound and the page
    /// byte bound. Compare with the bounded list to mark truncation honestly
    /// for any omission reason.
    pub fn count_nonterminal_agents(&self) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM agents WHERE {NONTERMINAL_AGENTS_WHERE}");
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }
}

impl Store {
    /// Count task Agents without truncating at a page limit.
    pub fn agent_count(&self) -> Result<i64> {
        self.connection
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE json_type(profile_snapshot, '$._harness_check') IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }
}

stored_row!(AgentRecord, agent_record_from_row, {
    project_scope: Option<String>,
    id: i64,
    generation: i64,
    name: Option<String>,
    project: String,
    harness: String,
    profile: String,
    profile_snapshot: String,
    native_scope: Option<String>,
    native_ref: Option<String>,
    workspace: Option<String>,
    effective: Option<String>,
    pending: String,
    state: String,
    active_turn: Option<String>,
    created_at: i64,
    updated_at: i64,
    origin: String,
    observe_only: bool,
    token: Option<String>,
    parent: Option<i64>,
    root: Option<i64>,
    depth: i64,
    control: String,
    profile_inherited: bool,
    profile_choice: Option<String>,
    archived: bool,
    chat: bool,
    policy_opt_out_reason: Option<String>,
    capacity_generation: Option<i64>,
    custody_namespace: Option<String>,
    native_child_revision: i64,
    instruction_delivery: Option<String>,
} legacy_defaults {
    owner_rules_delivery: Option<String>,
    routing_account: Option<String>,
    first_owner_command: Option<String>,
    native_wake_interrupted_generation: Option<i64>,
});

/// Enrich only the API view. Decisions on the stored row need no other queries.
pub(crate) fn agent_from_record(connection: &Connection, record: AgentRecord) -> Result<Agent> {
    let id = record.id;
    let mut agent = decode_agent(record)?;
    let preparation = match workspace::load_workspace(connection, id)? {
        Some(workspace) => Some(workspace),
        None => agent
            .workspace
            .as_deref()
            .map(|path| workspace::load_workspace_by_path(connection, path))
            .transpose()?
            .flatten(),
    };
    if let Some(workspace) = preparation {
        agent.workspace_phase = Some(workspace.phase);
        agent.branch = Some(workspace.requested_branch);
        agent.base_ref = workspace.base_ref;
        agent.base_oid = Some(workspace.base_oid);
    }
    if agent.origin == core::AgentOrigin::Native && agent.observe_only {
        agent.activity = Some(native_children::activity(
            connection,
            id,
            agent.generation,
            agent.state == AgentState::Stopped,
        )?);
    }
    Ok(agent)
}

pub(crate) fn decode_agent(record: AgentRecord) -> Result<Agent> {
    let pending = decode_pending_requests(&record.pending)?;
    Ok(Agent {
        archived: record.archived,
        chat: record.chat,
        id: format_agent_id(record.id),
        generation: record.generation,
        origin: parse_enum(&record.origin, "Agent origin")?,
        observe_only: record.observe_only,
        own_identity: record.token.is_some() && !record.observe_only,
        parent: record.parent.map(format_agent_id),
        // Production launch/attach always write root; a NULL root only arises
        // from raw test rows without hierarchy metadata and reads self-rooted.
        root: format_agent_id(record.root.unwrap_or(record.id)),
        depth: record.depth,
        control: AgentControl::parse(&record.control)?,
        name: record.name,
        project: record.project,
        policy_opt_out_reason: record
            .policy_opt_out_reason
            .map(core::api::sanitize_project_policy_opt_out_reason),
        project_scope: record.project_scope,
        harness: record.harness,
        profile: record.profile,
        profile_snapshot: decode_json(&record.profile_snapshot)?,
        profile_inherited: record.profile_inherited,
        profile_choice: record
            .profile_choice
            .as_deref()
            .map(decode_json)
            .transpose()?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored routing decision is malformed",
                )
            })?,
        native_scope: record.native_scope,
        native_ref: record.native_ref,
        workspace: record.workspace,
        workspace_phase: None,
        branch: None,
        base_ref: None,
        base_oid: None,
        effective: record
            .effective
            .map(|value| decode_json(&value))
            .transpose()?,
        state: parse_enum(&record.state, "Agent state")?,
        activity: None,
        active_turn: record.active_turn,
        pending,
        created_at: record.created_at,
        updated_at: record.updated_at,
    })
}

pub(crate) fn load_agent_record(connection: &Connection, id: i64) -> Result<Option<AgentRecord>> {
    load_agent_record_if(connection, id, None)
}

/// Reuse the inventory's SQL predicate for keyed eligibility checks.
pub(crate) fn load_agent_record_if(
    connection: &Connection,
    id: i64,
    predicate: Option<&'static str>,
) -> Result<Option<AgentRecord>> {
    const SELECT: &str = "SELECT a.* FROM agents a WHERE a.id = ?1";
    let filtered = predicate.map(|predicate| format!("{SELECT} AND ({predicate})"));
    connection
        .prepare_cached(filtered.as_deref().unwrap_or(SELECT))
        .map_err(sql_error!())?
        .query_row([id], agent_record_from_row)
        .optional()
        .map_err(sql_error!())
}

/// Build the API view only when workspace and native activity are needed.
pub(crate) fn load_agent_by_num(connection: &Connection, id: i64) -> Result<Option<Agent>> {
    load_agent_record(connection, id)?
        .map(|record| agent_from_record(connection, record))
        .transpose()
}

pub(crate) fn agent_config_from_row(
    agent: i64,
    generation: i64,
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<AgentConfig> {
    let requested: String = row.get(1)?;
    let effective: String = row.get(2)?;
    let requested: Value = serde_json::from_str(&requested).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Text,
            Box::new(ConfigDecodeError),
        )
    })?;
    let effective: Value = serde_json::from_str(&effective).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            2,
            rusqlite::types::Type::Text,
            Box::new(ConfigDecodeError),
        )
    })?;
    Ok(AgentConfig {
        agent: format_agent_id(agent),
        generation,
        revision: row.get(0)?,
        requested_model: requested
            .get("model")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        requested_effort: requested
            .get("effort")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        model: effective
            .get("model")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        effort: effective
            .get("effort")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        application: row.get(3)?,
        provenance: row.get(4)?,
        command_id: row.get(5)?,
        created_at: row.get(6)?,
    })
}

#[derive(Debug)]
struct ConfigDecodeError;

impl std::fmt::Display for ConfigDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid stored agent_config JSON")
    }
}

impl std::error::Error for ConfigDecodeError {}

pub(crate) fn get_agent_config_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    revision: i64,
) -> Result<Option<AgentConfig>> {
    tx.query_row(
        "SELECT revision, requested, effective, application, provenance, command_id, created_at
         FROM agent_config WHERE agent = ?1 AND generation = ?2 AND revision = ?3",
        params![agent, generation, revision],
        |row| agent_config_from_row(agent, generation, row),
    )
    .optional()
    .map_err(sql_error!())
}

/// Latest retained `agent.lost` sequence for one Agent generation number.
fn latest_lost_seq(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<i64>> {
    connection
        .query_row(
            "SELECT seq FROM events INDEXED BY events_agent_lost
             WHERE kind = 'agent.lost' AND agent = ?1 AND generation = ?2
             ORDER BY seq DESC LIMIT 1",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

//! Bounded selection and reservation of the daemon's own handoffs. Selection
//! reads committed facts; the reservation rechecks them in one transaction.
use super::*;
use eliot_core::ErrorCode;

pub const HANDOFF_QUEUED: &str = "handoff.queued";
pub const HANDOFF_SETTLED: &str = "handoff.settled";
pub const HANDOFF_WAITING: &str = "handoff.waiting";

/// A refused admission has no effect, so it may be tried again later.
const REJECTED_RETRY_MS: i64 = 5 * 60 * 1_000;
/// A source refusal normally needs the Owner; check it again only rarely.
const REFUSED_RETRY_MS: i64 = 60 * 60 * 1_000;
/// Native process-loss recovery gets this long to reopen the session first.
const LOSS_GRACE_MS: i64 = 20_000;
/// A candidate with no eligible successor is evaluated at most this often.
const WAITING_RETRY_MS: i64 = 60_000;
const HELD_SCAN_LIMIT: i64 = 256;
const LOST_SCAN_LIMIT: i64 = 64;
const WITHHELD_SCAN_LIMIT: i64 = 64;
const WITHHELD_ROUTE_HISTORY_LIMIT: i64 = 32;
const WITHHELD_ROUTE_TTL_MS: i64 = 60 * 60 * 1_000;
const WITHHELD_FRESH_SESSION_WINDOW_MS: i64 = 30 * 60 * 1_000;
const MAX_SWITCHES_PER_TASK: i64 = 3;
type HandoffBudgetState = (i64, Option<i64>, Option<i64>, Option<String>, Option<i64>);

#[derive(Clone, Debug)]
pub struct AutomaticHandoff {
    pub agent: Agent,
    pub reason: HandoffReason,
    pub kind: Option<core::ProviderRestrictionKind>,
    pub held_since: Option<i64>,
    /// The withheld-response or cyber-policy refusal event this handoff answers.
    pub refusal_event_seq: Option<i64>,
}

/// Daemon record of a structured cyber-policy refusal of an Agent's turn.
pub const PROVIDER_CYBER_POLICY_REFUSED: &str = "provider.cyber_policy_refused";

fn lineage_for(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<(i64, Option<i64>)>> {
    connection
        .query_row(
            "SELECT lineage_agent, successor_agent FROM handoff_task_lineages
             WHERE agent = ?1 AND generation = ?2",
            params![agent, generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())
}

fn withheld_fresh_session_available(
    connection: &Connection,
    agent: &Agent,
    now: i64,
) -> Result<bool> {
    let num = parse_agent_id(&agent.id)?;
    let lineage =
        lineage_for(connection, num, agent.generation)?.map_or(num, |(lineage, _)| lineage);
    let last: Option<Option<i64>> = connection.query_row(
        "SELECT withheld_fresh_session_at FROM automatic_handoff_budgets WHERE lineage_agent = ?1",
        [lineage],
        |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    Ok(last
        .flatten()
        .is_none_or(|last| now.saturating_sub(last) >= WITHHELD_FRESH_SESSION_WINDOW_MS))
}

#[derive(Clone, Debug)]
pub(super) struct WithheldProviderEvidence {
    pub route: String,
    pub event_seq: i64,
    pub expires_at: i64,
}

/// Active route evidence for this task, ordered newest first.
pub(super) fn withheld_provider_evidence(
    connection: &Connection,
    source: &Agent,
    now: i64,
) -> Result<Vec<WithheldProviderEvidence>> {
    let agent = parse_agent_id(&source.id)?;
    let lineage = lineage_for(connection, agent, source.generation)?
        .map_or(agent, |(lineage_agent, _)| lineage_agent);
    // One frozen route per generation. Older events can use the original
    // snapshot while that exact generation is still the Agent's current one.
    let mut statement = connection
        .prepare_cached(
            "WITH generations(agent,generation) AS (
                 SELECT agent,generation FROM handoff_task_lineages WHERE lineage_agent=?1
                 UNION SELECT ?2,?3
             )
             SELECT json_extract(e.data, '$.route_key'),
                    CASE WHEN json_extract(e.data, '$.route_key') IS NULL
                         THEN a.profile_snapshot END,
                    COALESCE(json_extract(e.data, '$.profile'), a.profile),
                    e.seq, COALESCE(json_extract(e.data, '$.reset_at'), e.ts + ?4)
             FROM generations g
             JOIN events e INDEXED BY events_agent ON e.agent=g.agent AND e.generation=g.generation
             LEFT JOIN agents a ON a.id=e.agent AND a.generation=e.generation
             WHERE e.kind='provider.response_withheld' AND e.source='daemon'
               AND COALESCE(json_extract(e.data, '$.reset_at'), e.ts + ?4) > ?5
               AND NOT EXISTS (
                   SELECT 1 FROM generations restored_generation
                   JOIN events restored ON restored.agent=restored_generation.agent
                     AND restored.generation=restored_generation.generation
                   WHERE restored.kind='provider.response_restored' AND restored.source='daemon'
                     AND CAST(json_extract(restored.data, '$.evidence_seq') AS INTEGER) >= e.seq
                     AND (
                         json_extract(restored.data, '$.route_key') = json_extract(e.data, '$.route_key')
                         OR (json_extract(e.data, '$.route_key') IS NULL
                             AND COALESCE(json_extract(restored.data, '$.profile'), a.profile)
                                 = COALESCE(json_extract(e.data, '$.profile'), a.profile))
                     )
               )
             ORDER BY e.seq DESC LIMIT ?6",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![
                lineage,
                agent,
                source.generation,
                WITHHELD_ROUTE_TTL_MS,
                now,
                WITHHELD_ROUTE_HISTORY_LIMIT
            ],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .map_err(sql_error!())?;
    let mut evidence = Vec::new();
    for row in rows {
        let (key, legacy_snapshot, profile, event_seq, expires_at) = row.map_err(sql_error!())?;
        let key = key.or_else(|| {
            let snapshot = serde_json::from_str(&legacy_snapshot?).ok()?;
            core::provider_response_route_key(&snapshot)
        });
        let Some(route) = key.or_else(|| {
            profile
                .as_deref()
                .map(core::provider_profile_refusal_marker)
        }) else {
            continue;
        };
        evidence.push(WithheldProviderEvidence {
            route,
            event_seq,
            expires_at,
        });
    }
    Ok(evidence)
}

/// Routes and profile names that withheld a response for this task. Entries
/// are `route_key` digests and `profile:<name>` markers.
pub(super) fn withheld_provider_routes(
    connection: &Connection,
    source: &Agent,
    now: i64,
) -> Result<HashSet<String>> {
    Ok(withheld_provider_evidence(connection, source, now)?
        .into_iter()
        .map(|evidence| evidence.route)
        .collect())
}

/// Append restoration in the same transaction as the successful native turn.
/// The newest active refusal's sequence also clears older refusals on that
/// route in the same task lineage.
pub(crate) fn provider_response_restored_event_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    successful_turn: &core::NativeEvent,
    terminal_seq: i64,
    now: i64,
) -> Result<Option<Event>> {
    if successful_turn.kind != "turn.completed"
        || successful_turn.data["outcome"].as_str() != Some("success")
    {
        return Ok(None);
    }
    let Some(turn_id) = successful_turn.data["turn_id"].as_str() else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    let committed_success: bool = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM turns t
                 WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3
                   AND t.state='completed' AND t.outcome='success'
                   AND t.resolution_source IS NULL
                   AND t.insertion_seq=(SELECT MAX(latest.insertion_seq) FROM turns latest
                                        WHERE latest.agent=t.agent AND latest.generation=t.generation)
                   AND EXISTS(
                       SELECT 1 FROM events terminal
                       WHERE terminal.seq=?4 AND terminal.agent=t.agent AND terminal.generation=t.generation
                         AND terminal.kind='turn.completed'
                         AND json_extract(terminal.data, '$.turn_id')=t.turn_id
                         AND json_extract(terminal.data, '$.outcome')='success'
                   )
             )",
            params![agent_num, agent.generation, turn_id, terminal_seq],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !committed_success {
        return Ok(None);
    }
    let route_key = core::provider_response_route_key(&agent.profile_snapshot);
    let lineage = lineage_for(tx, agent_num, agent.generation)?
        .map_or(agent_num, |(lineage_agent, _)| lineage_agent);
    let evidence_seq: Option<i64> = tx
        .query_row(
            "WITH generations(agent,generation) AS (
                 SELECT agent,generation FROM handoff_task_lineages WHERE lineage_agent=?1
                 UNION SELECT ?2,?3
             )
             SELECT MAX(e.seq) FROM generations g
             JOIN events e ON e.agent=g.agent AND e.generation=g.generation
             WHERE e.kind='provider.response_withheld' AND e.source='daemon'
               AND (json_extract(e.data, '$.route_key')=?4
                    OR (json_extract(e.data, '$.route_key') IS NULL
                        AND COALESCE(json_extract(e.data, '$.profile'), '')=?7))
               AND e.seq < ?8
               AND COALESCE(json_extract(e.data, '$.reset_at'), e.ts + ?5) > ?6
               AND NOT EXISTS (
                   SELECT 1 FROM generations rg
                   JOIN events restored ON restored.agent=rg.agent AND restored.generation=rg.generation
                   WHERE restored.kind='provider.response_restored' AND restored.source='daemon'
                     AND CAST(json_extract(restored.data, '$.evidence_seq') AS INTEGER) >= e.seq
                     AND (json_extract(restored.data, '$.route_key')=?4
                          OR (json_extract(e.data, '$.route_key') IS NULL
                              AND json_extract(restored.data, '$.profile')=?7))
               )",
            params![
                lineage,
                agent_num,
                agent.generation,
                route_key,
                WITHHELD_ROUTE_TTL_MS,
                now,
                agent.profile,
                terminal_seq
            ],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let Some(evidence_seq) = evidence_seq else {
        return Ok(None);
    };
    insert_daemon_event(
        tx,
        now,
        "provider.response_restored",
        "provider",
        Some(agent_num),
        Some(agent.generation),
        json!({
            "turn_id": turn_id,
            "terminal_seq": terminal_seq,
            "route_key": route_key,
            "profile": agent.profile,
            "evidence_seq": evidence_seq,
        }),
    )
    .map(Some)
}

fn switch_budget_available(connection: &Connection, agent: &Agent, now: i64) -> Result<bool> {
    let agent_num = parse_agent_id(&agent.id)?;
    if lineage_for(connection, agent_num, agent.generation)?
        .is_some_and(|(_, successor)| successor.is_some())
    {
        return Ok(false);
    }
    // Older successful same-worktree switches predate the durable lineage row.
    let already_succeeded: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_successors
             WHERE agent = ?1 AND generation = ?2)",
            params![agent_num, agent.generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if already_succeeded {
        return Ok(false);
    }
    let lineage_agent = lineage_for(connection, agent_num, agent.generation)?
        .map_or(agent_num, |(lineage_agent, _)| lineage_agent);
    let budget: Option<HandoffBudgetState> = connection
        .query_row(
            "SELECT automatic_attempts, last_agent, last_generation, last_state, last_updated_at
             FROM automatic_handoff_budgets WHERE lineage_agent = ?1",
            [lineage_agent],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((charged_switches, last_agent, last_generation, state, updated_at)) = budget else {
        return Ok(true);
    };
    if charged_switches >= MAX_SWITCHES_PER_TASK {
        return Ok(false);
    }
    if last_agent != Some(agent_num) || last_generation != Some(agent.generation) {
        return Ok(true);
    }
    let updated_at = updated_at.unwrap_or(now);
    Ok(match state.as_deref() {
        Some("rejected") => updated_at + REJECTED_RETRY_MS <= now,
        Some("failed") if cyber_policy_failed_switch(connection, agent)? => {
            updated_at + WAITING_RETRY_MS <= now
        }
        Some("refused" | "failed") => updated_at + REFUSED_RETRY_MS <= now,
        _ => false,
    })
}

/// A failed automatic cyber-policy successor may have stopped its source before
/// launch. Only the exact failed switch owns a retry of that stopped generation;
/// an independent Owner Stop remains a fence.
fn cyber_policy_failed_switch(connection: &Connection, agent: &Agent) -> Result<bool> {
    let agent_num = parse_agent_id(&agent.id)?;
    connection
        .query_row(
            "SELECT EXISTS(
                SELECT 1 FROM automatic_handoff_budgets b
                JOIN commands sw ON sw.id = b.last_switch_command
                JOIN commands stop ON stop.parent_command = sw.id
                  AND stop.link_kind = 'switch' AND stop.ordinal = 3
                WHERE b.last_agent = ?1 AND b.last_generation = ?2
                  AND b.last_state = 'failed' AND sw.state = 'failed'
                  AND sw.method = 'swarm.switch'
                  AND json_extract(sw.args, '$.from') = 'a' || ?1
                  AND json_extract(sw.args, '$.from_generation') = ?2
                  AND json_extract(sw.args, '$.continuation.reason') = 'cyber_policy'
                  AND stop.target = ?1 AND stop.generation = ?2
                  AND stop.verb = 'stop' AND stop.state = 'applied'
                  AND NOT EXISTS(
                    SELECT 1 FROM commands owner_stop
                    WHERE owner_stop.target = ?1 AND owner_stop.generation = ?2
                      AND owner_stop.verb = 'stop' AND owner_stop.principal = 'owner'
                      AND owner_stop.parent_command IS NULL
                      AND owner_stop.created_at >= sw.created_at
                      AND owner_stop.state IN ('accepted','queued','dispatched','unknown','applied')))",
            params![agent_num, agent.generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn ensure_lineage_tx(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<i64> {
    if let Some((lineage_agent, _)) = lineage_for(tx, agent, generation)? {
        tx.execute(
            "INSERT OR IGNORE INTO automatic_handoff_budgets(lineage_agent)
             VALUES (?1)",
            [lineage_agent],
        )
        .map_err(sql_error!())?;
        return Ok(lineage_agent);
    }
    tx.execute(
        "INSERT INTO handoff_task_lineages(agent, generation, lineage_agent)
         VALUES (?1, ?2, ?1)",
        params![agent, generation],
    )
    .map_err(sql_error!())?;
    tx.execute(
        "INSERT OR IGNORE INTO automatic_handoff_budgets(lineage_agent) VALUES (?1)",
        [agent],
    )
    .map_err(sql_error!())?;
    Ok(agent)
}

fn insert_lineage_generation_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    lineage_agent: i64,
) -> Result<()> {
    let inserted = tx
        .execute(
            "INSERT INTO handoff_task_lineages(agent, generation, lineage_agent)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(agent, generation) DO NOTHING",
            params![agent, generation, lineage_agent],
        )
        .map_err(sql_error!())?;
    if inserted == 0
        && lineage_for(tx, agent, generation)?.map(|(current, _)| current) != Some(lineage_agent)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Agent generation is already bound to another task continuation",
        ));
    }
    tx.execute(
        "INSERT OR IGNORE INTO automatic_handoff_budgets(lineage_agent) VALUES (?1)",
        [lineage_agent],
    )
    .map_err(sql_error!())?;
    Ok(())
}

impl Store {
    pub fn withheld_fresh_session_available(&self, source: &Agent, now: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        withheld_fresh_session_available(&self.connection, source, now)
    }

    pub fn withheld_provider_routes(&self, source: &Agent, now: i64) -> Result<HashSet<String>> {
        self.ensure_committed_reads()?;
        withheld_provider_routes(&self.connection, source, now)
    }

    /// Carry one task's continuation lineage across a committed switch.
    pub(crate) fn transfer_handoff_lineage_tx(
        tx: &Transaction<'_>,
        source: &Agent,
        successor: &Agent,
    ) -> Result<()> {
        let source_num = parse_agent_id(&source.id)?;
        let successor_num = parse_agent_id(&successor.id)?;
        let lineage_agent = ensure_lineage_tx(tx, source_num, source.generation)?;
        let current =
            lineage_for(tx, source_num, source.generation)?.and_then(|(_, successor)| successor);
        if current.is_some_and(|current| current != successor_num) {
            return Err(Error::new(
                ErrorCode::BadState,
                "task continuation already has another successor",
            ));
        }
        if current.is_none() {
            let changed = tx
                .execute(
                    "UPDATE handoff_task_lineages SET successor_agent = ?1
                     WHERE agent = ?2 AND generation = ?3 AND successor_agent IS NULL",
                    params![successor_num, source_num, source.generation],
                )
                .map_err(sql_error!())?;
            if changed != 1 {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "task continuation changed before switch completion",
                ));
            }
        }
        insert_lineage_generation_tx(tx, successor_num, successor.generation, lineage_agent)
    }

    /// Resume advances the generation but keeps the same durable task lineage.
    pub(crate) fn inherit_handoff_lineage_tx(
        tx: &Transaction<'_>,
        agent: i64,
        previous_generation: i64,
        next_generation: i64,
    ) -> Result<()> {
        let lineage_agent = ensure_lineage_tx(tx, agent, previous_generation)?;
        if lineage_for(tx, agent, previous_generation)?
            .is_some_and(|(_, successor)| successor.is_some())
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "a handed-off task cannot resume from its previous Agent",
            ));
        }
        insert_lineage_generation_tx(tx, agent, next_generation, lineage_agent)
    }

    /// Charge a non-Owner switch in the same transaction as its reservation.
    pub(super) fn charge_switch_reservation_tx(
        tx: &Transaction<'_>,
        agent: &Agent,
        switch_command: &str,
        now: i64,
    ) -> Result<bool> {
        if !switch_budget_available(tx, agent, now)? {
            return Ok(false);
        }
        let agent_num = parse_agent_id(&agent.id)?;
        let lineage_agent = ensure_lineage_tx(tx, agent_num, agent.generation)?;
        let changed = tx
            .execute(
                "UPDATE automatic_handoff_budgets
                 SET automatic_attempts = automatic_attempts + 1,
                     last_agent = ?1, last_generation = ?2,
                     last_switch_command = ?3, last_state = 'reserved', last_updated_at = ?4
                 WHERE lineage_agent = ?5 AND automatic_attempts < ?6",
                params![
                    agent_num,
                    agent.generation,
                    switch_command,
                    now,
                    lineage_agent,
                    MAX_SWITCHES_PER_TASK
                ],
            )
            .map_err(sql_error!())?;
        Ok(changed == 1)
    }

    pub(crate) fn settle_automatic_handoff_attempt_tx(
        tx: &Transaction<'_>,
        switch_command: &str,
        state: CommandState,
        now: i64,
    ) -> Result<()> {
        let state = match state {
            CommandState::Applied => "applied",
            CommandState::Rejected => "rejected",
            CommandState::Failed => "failed",
            CommandState::Unknown => "unknown",
            _ => return Ok(()),
        };
        tx.execute(
            "UPDATE automatic_handoff_budgets
             SET last_state = ?1, last_updated_at = ?2
             WHERE last_switch_command = ?3 AND last_state = 'reserved'",
            params![state, now, switch_command],
        )
        .map_err(sql_error!())?;
        Ok(())
    }

    fn record_automatic_handoff_refusal_tx(
        tx: &Transaction<'_>,
        agent: &Agent,
        now: i64,
    ) -> Result<()> {
        let agent_num = parse_agent_id(&agent.id)?;
        let lineage_agent = ensure_lineage_tx(tx, agent_num, agent.generation)?;
        tx.execute(
            "UPDATE automatic_handoff_budgets
             SET last_agent = ?1, last_generation = ?2, last_switch_command = NULL,
                 last_state = 'refused', last_updated_at = ?3
             WHERE lineage_agent = ?4",
            params![agent_num, agent.generation, now, lineage_agent],
        )
        .map_err(sql_error!())?;
        Ok(())
    }
}

struct OwedWork {
    task: String,
    commands: Vec<String>,
    /// More input is waiting than one transfer can carry.
    overflow: bool,
    resume_blocker: Option<String>,
}

pub(super) fn hold_is_current(tx: &Connection, agent: &Agent, held_since: i64) -> Result<bool> {
    Ok(provider_holds::handoff_provider_holds(tx, agent)?
        .iter()
        .any(|hold| hold.held_since == held_since))
}

/// The refused turn, while it is still the latest failed send of this generation.
fn current_refused_turn(
    connection: &Connection,
    agent: &Agent,
    event_seq: i64,
    reason: HandoffReason,
) -> Result<Option<String>> {
    let kind = match reason {
        HandoffReason::ProviderResponseWithheld => "provider.response_withheld",
        HandoffReason::CyberPolicy => PROVIDER_CYBER_POLICY_REFUSED,
        _ => return Ok(None),
    };
    let agent_num = parse_agent_id(&agent.id)?;
    connection
        .query_row(
            "SELECT t.turn_id FROM events e
                 JOIN turns t ON t.agent = e.agent AND t.generation = e.generation
                   AND t.turn_id = json_extract(e.data, '$.turn_id')
                 JOIN commands c ON c.id = json_extract(e.data, '$.task_command')
                 WHERE e.seq = ?3 AND e.kind = ?4
                   AND e.source = 'daemon' AND e.agent = ?1 AND e.generation = ?2
                   AND t.start_command_id = c.id AND t.state = 'completed'
                   AND t.outcome = 'failure' AND t.resolution_source IS NULL
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                   AND c.target = ?1 AND c.generation = ?2 AND c.verb = 'send'
                   AND c.turn_id = t.turn_id AND c.state = 'applied'
                   AND (SELECT COUNT(*) FROM turns bound
                        WHERE bound.agent = ?1 AND bound.generation = ?2
                          AND bound.start_command_id = c.id) = 1",
            params![agent_num, agent.generation, event_seq, kind],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

fn withheld_marker_exists_for_turn(
    connection: &Connection,
    agent: &Agent,
    turn_id: &str,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM events
             WHERE kind = 'provider.response_withheld' AND agent = ?1 AND generation = ?2
               AND json_extract(data, '$.turn_id') = ?3)",
            params![parse_agent_id(&agent.id)?, agent.generation, turn_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn latest_turn_has_withheld_marker(connection: &Connection, agent: &Agent) -> Result<bool> {
    let turn_id: Option<String> = connection
        .query_row(
            "SELECT turn_id FROM turns WHERE agent = ?1 AND generation = ?2
             ORDER BY insertion_seq DESC LIMIT 1",
            params![parse_agent_id(&agent.id)?, agent.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    match turn_id {
        Some(turn_id) => withheld_marker_exists_for_turn(connection, agent, &turn_id),
        None => Ok(false),
    }
}

/// Whether another automatic attempt is allowed for this generation.
fn attempt_allowed(connection: &Connection, agent: &Agent, now: i64) -> Result<bool> {
    switch_budget_available(connection, agent, now)
}

/// A failed no-write Resume may leave owed work on its exact predecessor
/// generation. Bind its receipt to the current generation's exact agent.starting
/// event, then use the immediately preceding generation for task history.
fn safe_failed_resume_predecessor(connection: &Connection, agent: &Agent) -> Result<Option<i64>> {
    let num = parse_agent_id(&agent.id)?;
    let previous = agent.generation.checked_sub(1).unwrap_or_default();
    if previous < 1 {
        return Ok(None);
    }
    let selected =
        crate::Store::selected_work_task_command(connection, &agent.id, agent.generation)?;
    if selected.as_deref().is_none_or(str::is_empty)
        || crate::has_unknown_gate(connection, num)?
        || handoff::last_turn_uncertain(connection, num, previous)?
    {
        return Ok(None);
    }
    let failed_resume: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM commands c
             WHERE c.target = ?1 AND c.generation = ?2 AND c.verb = 'resume'
               AND c.state = 'failed'
               AND (c.principal = 'owner' OR EXISTS (
                   SELECT 1 FROM restart_resume_intents r WHERE r.command_id = c.id
               ))
               AND json_extract(c.outcome, '$.native_start_refused') = 1
               AND json_type(c.outcome, '$.restart_resume_refusal.reason') = 'text'
               AND json_type(c.outcome, '$.restart_resume_refusal.where') = 'text'
               AND EXISTS (SELECT 1 FROM events e
                   WHERE e.agent = c.target AND e.generation = c.generation
                     AND e.kind = 'agent.starting' AND e.source = 'agent'
                     AND json_extract(e.data, '$.command_id') = c.id))",
            params![num, agent.generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !failed_resume {
        return Ok(None);
    }
    let unfinished = handoff::last_unfinished_turn(connection, num, previous)?.is_some();
    Ok(unfinished.then_some(previous))
}

fn session_lost_resume_blocker(
    connection: &Connection,
    agent: &Agent,
    num: i64,
    startup: Option<capacity::StartupRecovery>,
) -> Result<String> {
    if let Some(startup) = startup
        && let Some(blocked) =
            capacity::restart_resume_blocked_on(connection, num, agent.generation, startup.through)?
        && let Some(message) = blocked.get("detail").and_then(Value::as_str)
    {
        return Ok(message.to_owned());
    }
    if !core::api::is_supported_harness(&agent.harness) {
        return Ok("The harness does not support Resume.".to_owned());
    }
    if [&agent.native_scope, &agent.native_ref]
        .iter()
        .any(|value| value.as_deref().is_none_or(|value| value.trim().is_empty()))
    {
        return Ok("No retained native session is bound to this Agent.".to_owned());
    }
    if safe_failed_resume_predecessor(connection, agent)?.is_some() {
        return Ok("The native harness refused to reopen the retained session.".to_owned());
    }
    Ok("Automatic Resume is unavailable for this lost generation.".to_owned())
}

/// The input a successor must carry, when this generation still owes work.
fn owed_work(
    connection: &Connection,
    agent: &Agent,
    reason: HandoffReason,
    refused_turn: Option<&str>,
    limits: core::api::HierarchyLimits,
    startup_recovery: Option<capacity::StartupRecovery>,
    now: i64,
) -> Result<Option<OwedWork>> {
    if !attempt_allowed(connection, agent, now)? {
        return Ok(None);
    }
    let num = parse_agent_id(&agent.id)?;
    if agent.is_terminal() {
        let resume_fenced: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND verb = 'resume'
                   AND (state IN ('accepted','queued','dispatched','unknown')
                        OR (generation = ?2 AND state = 'rejected'
                            AND COALESCE(json_extract(outcome, '$.code'),
                                         json_extract(outcome, '$.reason')) IN (
                                'workspace_branch_unattributed', 'workspace_branch_other_agent',
                                'source_integrity', 'dirty'
                            ))))",
                params![num, agent.generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if resume_fenced {
            return Ok(None);
        }
    }
    let resume_blocker = match reason {
        HandoffReason::SessionLost => {
            if capacity::owner_stop_fences_restart_resume_tx(connection, num, agent.generation)?
                || capacity::startup_resume_pending(
                    connection,
                    num,
                    agent.generation,
                    startup_recovery,
                )?
            {
                return Ok(None);
            }
            Some(session_lost_resume_blocker(
                connection,
                agent,
                num,
                startup_recovery,
            )?)
        }
        HandoffReason::SessionBroken => {
            Some("The native harness reported broken session history.".to_owned())
        }
        _ => None,
    };
    let mut statement = connection
        .prepare(
            "SELECT id FROM commands INDEXED BY commands_target
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND state IN ('accepted','queued','cancelled','rejected')
             ORDER BY created_at, rowid LIMIT 256",
        )
        .map_err(sql_error!())?;
    let ids = statement
        .query_map(params![num, agent.generation], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let bound = usize::try_from(limits.max_selector_targets)
        .unwrap_or(0)
        .min(core::api::MAX_HANDOFF_SENDS);
    let mut commands = Vec::new();
    for id in ids {
        if commands.len() > bound {
            break;
        }
        if handoff::is_brief_tx(connection, &id)? {
            continue;
        }
        if let Some(record) = load_command_record(connection, &id)?
            && handoff::transferable_send(&record, agent.is_terminal())
        {
            commands.push(id);
        }
    }
    let overflow = commands.len() > bound;
    commands.truncate(bound);
    let goal_active: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM goals WHERE agent = ?1 AND mode = 'eliot'
             AND generation = ?2 AND json_extract(state, '$.status') = 'active')",
            params![num, agent.generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let unfinished = handoff::last_unfinished_turn(connection, num, agent.generation)?;
    let safe_resume_predecessor = if reason == HandoffReason::SessionLost {
        safe_failed_resume_predecessor(connection, agent)?
    } else {
        None
    };
    if matches!(
        reason,
        HandoffReason::SessionLost | HandoffReason::ProviderHold
    ) && latest_turn_has_withheld_marker(connection, agent)?
    {
        return Ok(None);
    }
    let turn_owed = match (reason, unfinished.as_deref()) {
        (HandoffReason::ProviderHold, Some(turn)) => connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events INDEXED BY events_kind
                 WHERE kind = 'provider.hold_updated' AND agent = ?1 AND generation = ?2
                   AND json_extract(data, '$.turn_id') = ?3)",
                params![num, agent.generation, turn],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?,
        (HandoffReason::SessionLost, Some(_)) => true,
        (HandoffReason::SessionLost, None) => safe_resume_predecessor.is_some(),
        (HandoffReason::SessionBroken, _) => true,
        (HandoffReason::ProviderResponseWithheld | HandoffReason::CyberPolicy, Some(turn)) => {
            refused_turn == Some(turn)
        }
        _ => false,
    };
    if commands.is_empty() && !goal_active && !turn_owed {
        return Ok(None);
    }
    let unfinished_task = unfinished
        .as_deref()
        .map(|turn| {
            connection
                .query_row(
                    "SELECT start_command_id FROM turns
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3
                   AND start_command_id IS NOT NULL",
                    params![num, agent.generation, turn],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(sql_error!())
        })
        .transpose()?
        .flatten();
    let task = if let Some(id) = unfinished_task {
        let retained = load_command(connection, &id)?;
        let binding =
            crate::Store::work_task_binding(connection, &agent.id, agent.generation, &id)?;
        let is_task = match retained {
            Some(command) => {
                command.verb == "send"
                    && command.target.as_deref() == Some(agent.id.as_str())
                    && command.generation == Some(agent.generation)
                    && !command.principal.starts_with("swarm_note:")
                    && !handoff::is_brief_tx(connection, &id)?
                    && !result_page::is_restart_continuation_send(connection, &id)?
            }
            None => binding.is_some(),
        };
        is_task.then_some(id)
    } else {
        None
    };
    let task = match task {
        Some(task) => Some(task),
        None => crate::Store::selected_work_task_command(connection, &agent.id, agent.generation)?,
    };
    // A successor with no selected binding carries its predecessor's brief.
    let task = match task {
        Some(task) => Some(task),
        None => connection
            .query_row(
                "SELECT id FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND generation = ?2 AND verb = 'send' AND state <> 'rejected'
                 ORDER BY (link_kind IS 'handoff' AND ordinal = 0), created_at, rowid LIMIT 1",
                params![num, agent.generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?,
    };
    Ok(Some(OwedWork {
        task: task.unwrap_or_default(),
        commands,
        overflow,
        resume_blocker,
    }))
}

impl Store {
    /// The recorded refusal an automatic cyber-policy handoff answers.
    pub fn cyber_policy_refusal_event(&self, seq: i64) -> Result<Option<(i64, Value)>> {
        self.ensure_committed_reads()?;
        let row: Option<(i64, String)> = self
            .connection
            .query_row(
                "SELECT ts, data FROM events WHERE seq = ?1 AND kind = ?2 AND source = 'daemon'",
                params![seq, PROVIDER_CYBER_POLICY_REFUSED],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(|(ts, data)| Ok((ts, decode_json(&data)?)))
            .transpose()
    }

    /// Latest-turn cyber-policy refusals of idle or ended project Agents
    /// outside chats. The daemon decides the one allowed hop and records a
    /// waiting reason otherwise.
    fn cyber_policy_handoff_candidates(
        &self,
        now: i64,
        limit: usize,
        refused_agents: &mut Vec<i64>,
        candidates: &mut Vec<AutomaticHandoff>,
    ) -> Result<()> {
        let mut refused = self
            .connection
            .prepare_cached(
                "SELECT a.id, e.seq
                 FROM events e INDEXED BY events_kind
                 JOIN agents a ON a.id = e.agent AND a.generation = e.generation
                 JOIN turns t ON t.agent = a.id AND t.generation = a.generation
                   AND t.turn_id = json_extract(e.data, '$.turn_id')
                 WHERE e.kind = ?2 AND e.source = 'daemon'
                   AND a.state IN ('idle','lost','failed','stopped') AND a.chat = 0
                   AND a.observe_only = 0 AND a.archived = 0 AND a.project <> ''
                   AND NOT EXISTS(SELECT 1 FROM agent_successors s
                                  WHERE s.agent = a.id AND s.generation = a.generation)
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                 ORDER BY e.seq DESC LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let refused = refused
            .query_map(
                params![WITHHELD_SCAN_LIMIT, PROVIDER_CYBER_POLICY_REFUSED],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        for (id, event_seq) in refused {
            if candidates.len() == limit || refused_agents.contains(&id) {
                continue;
            }
            refused_agents.push(id);
            let Some(agent) = load_agent_by_num(&self.connection, id)? else {
                continue;
            };
            let reason = HandoffReason::CyberPolicy;
            if agent.state == AgentState::Stopped
                && !cyber_policy_failed_switch(&self.connection, &agent)?
            {
                continue;
            }
            let Some(turn_id) = current_refused_turn(&self.connection, &agent, event_seq, reason)?
            else {
                continue;
            };
            if agent.is_terminal()
                && handoff::session_exit_blocker(&self.connection, &agent)?.is_some()
            {
                continue;
            }
            if let Some(parent) = agent.parent.as_deref()
                && load_agent_by_num(&self.connection, parse_agent_id(parent)?)?
                    .is_none_or(|parent| parent.is_terminal())
            {
                continue;
            }
            let (waited, waited_seq): (Option<i64>, Option<i64>) = self
                .connection
                .query_row(
                    "SELECT MAX(ts), MAX(seq) FROM events INDEXED BY events_kind
                     WHERE kind = ?1 AND agent = ?2 AND generation = ?3
                       AND json_extract(data, '$.reason') = ?4",
                    params![HANDOFF_WAITING, id, agent.generation, reason.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(sql_error!())?;
            // An Agent that is itself the one reroute ends final; record that once.
            let hop_used = agent.profile_choice.as_ref().is_some_and(|choice| {
                choice
                    .skipped
                    .iter()
                    .any(|skip| skip.reason == core::RouteSkipReason::CyberPolicy)
            });
            if waited.is_some_and(|ts| ts + WAITING_RETRY_MS > now)
                || (hop_used && waited_seq.is_some_and(|seq| seq > event_seq))
            {
                continue;
            }
            if owed_work(
                &self.connection,
                &agent,
                reason,
                Some(&turn_id),
                self.hierarchy_limits,
                self.startup_recovery,
                now,
            )?
            .is_some()
            {
                candidates.push(AutomaticHandoff {
                    agent,
                    reason,
                    kind: None,
                    held_since: None,
                    refusal_event_seq: Some(event_seq),
                });
            }
        }
        Ok(())
    }

    /// Select withheld responses first. Ordinary held/lost handoffs are included
    /// only when the router's automatic-handoff policy allows them.
    pub fn automatic_handoff_candidates(
        &self,
        losses_since: i64,
        now: i64,
        limit: usize,
        include_ordinary: bool,
        held_after_id: &mut i64,
        lost_after_id: &mut i64,
    ) -> Result<Vec<AutomaticHandoff>> {
        self.ensure_committed_reads()?;
        let mut candidates = Vec::new();
        let mut refused_agents = Vec::new();
        let mut withheld = self
            .connection
            .prepare_cached(
                "SELECT a.id, e.seq
                 FROM events e INDEXED BY events_kind
                 JOIN agents a ON a.id = e.agent AND a.generation = e.generation
                 JOIN turns t ON t.agent = a.id AND t.generation = a.generation
                   AND t.turn_id = json_extract(e.data, '$.turn_id')
                 WHERE e.kind = 'provider.response_withheld' AND e.source = 'daemon'
                   AND COALESCE(json_extract(e.data, '$.reset_at'), e.ts + ?2) > ?3
                   AND NOT EXISTS (
                       SELECT 1 FROM events restored
                       WHERE restored.kind='provider.response_restored' AND restored.source='daemon'
                         AND CAST(json_extract(restored.data, '$.evidence_seq') AS INTEGER) >= e.seq
                         AND (restored.agent=a.id AND restored.generation=a.generation
                              OR EXISTS(SELECT 1 FROM handoff_task_lineages lineage
                                        WHERE lineage.agent=restored.agent
                                          AND lineage.generation=restored.generation
                                          AND lineage.lineage_agent=COALESCE(
                                              (SELECT lineage_agent FROM handoff_task_lineages
                                               WHERE agent=a.id AND generation=a.generation), a.id)))
                         AND (
                             json_extract(restored.data, '$.route_key')
                                 = json_extract(e.data, '$.route_key')
                             OR (json_extract(e.data, '$.route_key') IS NULL
                                 AND COALESCE(json_extract(restored.data, '$.profile'), '')
                                     = COALESCE(json_extract(e.data, '$.profile'), a.profile))
                         )
                   )
                   AND a.state IN ('idle','lost','failed') AND a.chat = 0
                   AND a.observe_only = 0 AND a.archived = 0 AND a.project <> ''
                   AND NOT EXISTS(SELECT 1 FROM agent_successors s
                                  WHERE s.agent = a.id AND s.generation = a.generation)
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                 ORDER BY e.seq DESC LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let withheld = withheld
            .query_map(
                params![WITHHELD_SCAN_LIMIT, WITHHELD_ROUTE_TTL_MS, now],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        for (id, event_seq) in withheld {
            if !refused_agents.contains(&id) {
                refused_agents.push(id);
            }
            if candidates.len() == limit {
                break;
            }
            let Some(agent) = load_agent_by_num(&self.connection, id)? else {
                continue;
            };
            let Some(turn_id) = current_refused_turn(
                &self.connection,
                &agent,
                event_seq,
                HandoffReason::ProviderResponseWithheld,
            )?
            else {
                continue;
            };
            if agent.is_terminal()
                && handoff::session_exit_blocker(&self.connection, &agent)?.is_some()
            {
                continue;
            }
            // A lost worker of an ended manager moves with that manager's successor.
            if let Some(parent) = agent.parent.as_deref()
                && load_agent_by_num(&self.connection, parse_agent_id(parent)?)?
                    .is_none_or(|parent| parent.is_terminal())
            {
                continue;
            }
            let waited: Option<i64> = self
                .connection
                .query_row(
                    "SELECT MAX(ts) FROM events INDEXED BY events_kind
                     WHERE kind = ?1 AND agent = ?2 AND generation = ?3
                       AND json_extract(data, '$.reason') = ?4",
                    params![
                        HANDOFF_WAITING,
                        id,
                        agent.generation,
                        HandoffReason::ProviderResponseWithheld.as_str()
                    ],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if waited.is_some_and(|ts| ts + WAITING_RETRY_MS > now) {
                continue;
            }
            if owed_work(
                &self.connection,
                &agent,
                HandoffReason::ProviderResponseWithheld,
                Some(&turn_id),
                self.hierarchy_limits,
                self.startup_recovery,
                now,
            )?
            .is_some()
            {
                candidates.push(AutomaticHandoff {
                    agent,
                    reason: HandoffReason::ProviderResponseWithheld,
                    kind: None,
                    held_since: None,
                    refusal_event_seq: Some(event_seq),
                });
            }
        }
        if candidates.len() < limit {
            self.cyber_policy_handoff_candidates(now, limit, &mut refused_agents, &mut candidates)?;
        }
        if !include_ordinary || candidates.len() == limit {
            return Ok(candidates);
        }
        let mut broken = self
            .connection
            .prepare_cached(
                "SELECT a.id FROM broken_native_sessions b
             JOIN agents a ON a.id=b.agent AND a.generation=b.generation
             WHERE a.chat=0 AND a.observe_only=0 AND a.archived=0 AND a.project<>''
               AND NOT EXISTS (SELECT 1 FROM agent_successors s
                   WHERE s.agent=b.agent AND s.generation=b.generation)
             ORDER BY b.recorded_at DESC LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let broken = broken
            .query_map([LOST_SCAN_LIMIT], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    None,
                    None,
                    HandoffReason::SessionBroken,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut agent_ids = self
            .connection
            .prepare_cached(
                "SELECT a.id FROM agents a
                 WHERE a.id > ?2 AND a.state = 'idle' AND a.chat = 0 AND a.observe_only = 0
                   AND a.archived = 0 AND a.project <> ''
                   AND EXISTS(SELECT 1 FROM provider_holds
                              WHERE kind IN (SELECT value FROM json_each(?1)))
                 ORDER BY a.id LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let held = agent_ids
            .query_map(
                params![
                    encode_json(&provider_holds::HANDOFF_HOLD_KINDS)?,
                    *held_after_id,
                    HELD_SCAN_LIMIT
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        None,
                        None,
                        HandoffReason::ProviderHold,
                    ))
                },
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut lost = self
            .connection
            .prepare_cached(concat!(
                "SELECT id FROM agents
                 WHERE id > ?5 AND state IN ('lost','failed') AND chat = 0 AND observe_only = 0
                   AND archived = 0 AND project <> '' AND (
                       updated_at BETWEEN ?1 AND ?2
                       OR EXISTS (
                           SELECT 1 FROM events loss INDEXED BY events_agent_lost
                           WHERE loss.agent = agents.id AND loss.generation = agents.generation
                             AND loss.kind = 'agent.lost' AND loss.seq <= ?4
                             AND json_extract(loss.data, '$.reason') IN (",
                capacity::restart_loss_reasons!(),
                ")
                       )
                       OR EXISTS (
                           SELECT 1 FROM events blocked INDEXED BY events_diagnose_resume_blocked
                           WHERE blocked.agent = agents.id AND blocked.generation = agents.generation
                             AND blocked.kind = 'agent.restart_resume_blocked' AND blocked.seq > ?4
                       )
                       OR EXISTS (
                           SELECT 1 FROM commands c
                           WHERE c.target = agents.id
                             AND c.generation = agents.generation
                             AND c.verb = 'resume' AND c.state = 'failed'
                             AND (c.principal = 'owner' OR EXISTS (
                                 SELECT 1 FROM restart_resume_intents r WHERE r.command_id = c.id
                             ))
                             AND json_extract(c.outcome, '$.native_start_refused') = 1
                             AND json_type(c.outcome, '$.restart_resume_refusal') = 'object'
                             AND json_type(c.outcome, '$.restart_resume_refusal.reason') = 'text'
                             AND length(trim(json_extract(c.outcome, '$.restart_resume_refusal.reason'))) > 0
                             AND json_type(c.outcome, '$.restart_resume_refusal.where') = 'text'
                             AND length(trim(json_extract(c.outcome, '$.restart_resume_refusal.where'))) > 0
                             AND EXISTS (SELECT 1 FROM events e
                                 WHERE e.agent = c.target AND e.generation = c.generation
                                   AND e.kind = 'agent.starting' AND e.source = 'agent'
                                   AND json_extract(e.data, '$.command_id') = c.id)
                       )
                   )
                 ORDER BY id LIMIT ?3",
            ))
            .map_err(sql_error!())?;
        let lost = lost
            .query_map(
                params![
                    losses_since,
                    now - LOSS_GRACE_MS,
                    LOST_SCAN_LIMIT,
                    self.startup_recovery.map(|startup| startup.through),
                    *lost_after_id,
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        None,
                        None,
                        HandoffReason::SessionLost,
                    ))
                },
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let last_lost_id = lost.last().map(|row| row.0);
        let last_lost_page = lost.len() < LOST_SCAN_LIMIT as usize;
        let last_held_id = held.last().map(|row| row.0);
        let last_held_page = held.len() < HELD_SCAN_LIMIT as usize;
        let mut inspected_held_id = None;
        let mut inspected_lost_id = None;
        for (id, kind, held_since, reason) in broken.into_iter().chain(held).chain(lost) {
            if candidates.len() == limit {
                break;
            }
            if reason == HandoffReason::SessionLost {
                inspected_lost_id = Some(id);
            }
            if reason == HandoffReason::ProviderHold {
                inspected_held_id = Some(id);
            }
            if refused_agents.contains(&id) {
                continue;
            }
            let Some(agent) = load_agent_by_num(&self.connection, id)? else {
                continue;
            };
            let (kind, held_since) = if reason == HandoffReason::ProviderHold {
                let Some(hold) = provider_holds::handoff_provider_holds(&self.connection, &agent)?
                    .into_iter()
                    .min_by_key(|hold| hold.held_since)
                else {
                    continue;
                };
                (Some(hold.kind), Some(hold.held_since))
            } else {
                (kind, held_since)
            };
            if reason != HandoffReason::SessionBroken
                && super::super::native_session_failure::is_broken(
                    &self.connection,
                    id,
                    agent.generation,
                )?
            {
                continue;
            }
            if agent.is_terminal()
                && handoff::session_exit_blocker(&self.connection, &agent)?.is_some()
            {
                continue;
            }
            // A lost worker of an ended manager moves with that manager's successor.
            if let Some(parent) = agent.parent.as_deref()
                && load_agent_by_num(&self.connection, parse_agent_id(parent)?)?
                    .is_none_or(|parent| parent.is_terminal())
            {
                continue;
            }
            let waited: Option<i64> = self
                .connection
                .query_row(
                    "SELECT MAX(ts) FROM events INDEXED BY events_kind
                     WHERE kind = ?1 AND agent = ?2 AND generation = ?3
                       AND json_extract(data, '$.reason') = ?4",
                    params![HANDOFF_WAITING, id, agent.generation, reason.as_str()],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if waited.is_some_and(|ts| ts + WAITING_RETRY_MS > now) {
                continue;
            }
            if owed_work(
                &self.connection,
                &agent,
                reason,
                None,
                self.hierarchy_limits,
                self.startup_recovery,
                now,
            )?
            .is_some()
            {
                candidates.push(AutomaticHandoff {
                    agent,
                    reason,
                    kind,
                    held_since,
                    refusal_event_seq: None,
                });
            }
        }
        // Advance past ineligible rows too, but retain an unconsumed page tail.
        if last_held_page && inspected_held_id == last_held_id {
            *held_after_id = 0;
        } else if let Some(id) = inspected_held_id {
            *held_after_id = id;
        }
        if last_lost_page && inspected_lost_id == last_lost_id {
            *lost_after_id = 0;
        } else if let Some(id) = inspected_lost_id {
            *lost_after_id = id;
        }
        Ok(candidates)
    }

    /// Reserve the ordinary switch after rechecking the source in one
    /// transaction. `None` means nothing is owed or the source is busy.
    pub fn reserve_automatic_handoff(
        &mut self,
        candidate: &AutomaticHandoff,
        withheld_fresh_session: bool,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<Option<SwitchResponse>>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let none = || Change {
                value: None,
                events: Vec::new(),
            };
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let num = parse_agent_id(&candidate.agent.id)?;
            let Some(agent) = load_agent_by_num(&tx, num)?
                .filter(|agent| agent.generation == candidate.agent.generation)
            else {
                return Ok(none());
            };
            if withheld_fresh_session
                && (candidate.reason != HandoffReason::ProviderResponseWithheld
                    || !withheld_fresh_session_available(&tx, &agent, now)?)
            {
                return Ok(none());
            }
            let refused_turn = if matches!(
                candidate.reason,
                HandoffReason::ProviderResponseWithheld | HandoffReason::CyberPolicy
            ) {
                let Some(event_seq) = candidate.refusal_event_seq else {
                    return Ok(none());
                };
                let Some(turn_id) = current_refused_turn(&tx, &agent, event_seq, candidate.reason)?
                else {
                    return Ok(none());
                };
                Some(turn_id)
            } else {
                None
            };
            let source_matches = match candidate.reason {
                HandoffReason::ProviderHold => {
                    agent.state == AgentState::Idle
                        && candidate
                            .held_since
                            .map_or(Ok(false), |since| hold_is_current(&tx, &agent, since))?
                }
                HandoffReason::ProviderResponseWithheld => matches!(
                    agent.state,
                    AgentState::Idle | AgentState::Lost | AgentState::Failed
                ),
                HandoffReason::CyberPolicy => {
                    matches!(
                        agent.state,
                        AgentState::Idle | AgentState::Lost | AgentState::Failed
                    ) || (agent.state == AgentState::Stopped
                        && cyber_policy_failed_switch(&tx, &agent)?)
                }
                HandoffReason::SessionLost => {
                    matches!(agent.state, AgentState::Lost | AgentState::Failed)
                }
                HandoffReason::SessionBroken => {
                    super::super::native_session_failure::is_broken(&tx, num, agent.generation)?
                }
                HandoffReason::Request | HandoffReason::Routing => false,
            };
            if !source_matches {
                return Ok(none());
            }
            let Some(owed) = owed_work(
                &tx,
                &agent,
                candidate.reason,
                refused_turn.as_deref(),
                self.hierarchy_limits,
                self.startup_recovery,
                now,
            )?
            else {
                return Ok(none());
            };
            if agent.is_terminal() {
                // Another process's unfinished round can never complete.
                tx.execute(
                    "UPDATE goal_markers SET state = 'unknown', updated_at = ?1
                     WHERE agent = ?2 AND state = 'running' AND holder <> ?3",
                    params![now, num, self.goal_holder],
                )
                .map_err(sql_error!())?;
            }
            let request = SwitchRequest {
                id: Ulid::generate().to_string(),
                from: agent.id.clone(),
                from_generation: agent.generation,
                task_command: owed.task,
                commands: owed.commands,
                launch: SwitchLaunch::default(),
            };
            let checkout_key = agent.workspace.as_deref().map(core::workspace_path_key);
            if switch_blocker(&tx, &request, checkout_key.as_deref())?.is_some() {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(none());
            }
            let checked = if owed.overflow {
                Err(Error::new(
                    ErrorCode::FanoutLimit,
                    "more input is queued than one handoff can carry; move it by hand",
                ))
            } else {
                source_tx(&tx, &request, self.hierarchy_limits, policy, false).map(|_| ())
            };
            if let Err(error) = checked {
                if error.code == ErrorCode::Busy {
                    commit_transaction(tx, &self.write_faulted)?;
                    return Ok(none());
                }
                let message = core::bound_chars(&policy.redact_text(&error.message), 512);
                let mut events = vec![insert_daemon_event(
                    &tx,
                    now,
                    HANDOFF_SETTLED,
                    "handoff",
                    Some(num),
                    Some(agent.generation),
                    json!({
                        "reason": candidate.reason,
                        "kind": candidate.kind,
                        "state": "refused",
                        "error": core::bound_chars(error.code.as_str(), 128),
                        "message": message,
                    }),
                )?];
                if candidate.reason == HandoffReason::CyberPolicy {
                    events.push(insert_daemon_event(
                        &tx,
                        now,
                        HANDOFF_WAITING,
                        "handoff",
                        Some(num),
                        Some(agent.generation),
                        json!({
                            "reason": candidate.reason,
                            "message": message,
                            "refusal_event_seq": candidate.refusal_event_seq,
                        }),
                    )?);
                }
                Self::record_automatic_handoff_refusal_tx(&tx, &agent, now)?;
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value: None,
                    events,
                });
            }
            let mut args = serde_json::to_value(&request)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff"))?;
            args[CONTINUATION] = serde_json::to_value(SwitchContinuation {
                reason: candidate.reason,
                kind: candidate.kind,
                held_since: candidate.held_since,
                withheld_fresh_session,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff reason"))?;
            args[OWNER_AUTOMATION] = json!(true);
            let digest = canonical::digest(&args)?;
            let mut change = match reserve_switch_tx(&tx, &request, args, &digest, now, None, true)
            {
                Ok(change) => change,
                Err(error) if error.code == ErrorCode::SwitchBudgetUnavailable => {
                    commit_transaction(tx, &self.write_faulted)?;
                    return Ok(none());
                }
                Err(error) => return Err(error),
            };
            if withheld_fresh_session {
                let (lineage, _) = lineage_for(&tx, num, agent.generation)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "fresh session has no task lineage",
                    )
                })?;
                let changed = tx
                    .execute(
                        "UPDATE automatic_handoff_budgets SET withheld_fresh_session_at = ?1
                     WHERE lineage_agent = ?2 AND last_switch_command = ?3",
                        params![now, lineage, request.id],
                    )
                    .map_err(sql_error!())?;
                if changed != 1 {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "fresh session has no reserved switch budget",
                    ));
                }
            }
            change.events.push(insert_daemon_event(
                &tx,
                now,
                HANDOFF_QUEUED,
                "handoff",
                Some(num),
                Some(agent.generation),
                json!({
                    "switch_command": request.id,
                    "task_command": request.task_command,
                    "reason": candidate.reason,
                    "kind": candidate.kind,
                    "resume_blocker": owed.resume_blocker,
                    "refusal_event_seq": candidate.refusal_event_seq,
                }),
            )?);
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: Some(change.value),
                events: change.events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Record once why an owed handoff has no eligible successor right now.
    pub fn record_handoff_waiting(
        &mut self,
        candidate: &AutomaticHandoff,
        message: &str,
        withheld_routes_blocked: bool,
        fallback_empty: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let source = parse_agent_id(&candidate.agent.id)?;
            let Some(agent) = load_agent_by_num(&tx, source)?
                .filter(|agent| agent.generation == candidate.agent.generation && !agent.archived)
            else {
                return Ok(Vec::new());
            };
            let (waiting_turn, mut resume_blocker) = match candidate.reason {
                HandoffReason::SessionLost | HandoffReason::SessionBroken => {
                    let broken = super::super::native_session_failure::is_broken(
                        &tx,
                        source,
                        agent.generation,
                    )?;
                    let current = if candidate.reason == HandoffReason::SessionBroken {
                        broken
                    } else {
                        !broken && matches!(agent.state, AgentState::Lost | AgentState::Failed)
                    };
                    if !current || handoff::current_successor(&tx, source)?.is_some() {
                        return Ok(Vec::new());
                    }
                    let Some(owed) = owed_work(
                        &tx,
                        &agent,
                        candidate.reason,
                        None,
                        self.hierarchy_limits,
                        self.startup_recovery,
                        now,
                    )?
                    else {
                        return Ok(Vec::new());
                    };
                    (
                        handoff::last_unfinished_turn(&tx, source, agent.generation)?,
                        owed.resume_blocker,
                    )
                }
                _ => (None, None),
            };
            if fallback_empty && let Some(reason) = resume_blocker.as_mut() {
                let blocker = format!("handoff:agent:{}:{}", agent.id, agent.generation);
                let mut resume = SubmitCommand::new(String::new(), "resume");
                resume.expected_generation = Some(agent.generation);
                let available =
                    match admission::require_resume_admission_tx(&tx, &agent, &resume, true)
                        .and_then(|()| {
                            config_overlay::require_settled_native_configure(&tx, &agent, source)
                        })
                        .and_then(|()| definitions::resolve_current_route(&tx, &agent))
                    {
                        Ok(_) => safe_failed_resume_predecessor(&tx, &agent)?.is_none(),
                        Err(error) if error.code == ErrorCode::Internal => return Err(error),
                        Err(error) => {
                            *reason = *error.message;
                            false
                        }
                    };
                let configure = format!(
                    "Configure routing.handoff_fallback to continue Agent {} in a fresh session.",
                    agent.id
                );
                let owner_action = if available {
                    format!(
                        "Run `swarm resume {}` to reopen the retained session. {configure}",
                        agent.id
                    )
                } else {
                    configure
                };
                let wait = core::api::OwnerWait {
                    reason: reason.clone(),
                    next_step: format!(
                        "The handoff for Agent {} is waiting because no fallback route is configured.",
                        agent.id,
                    ),
                    next_at_ms: None,
                    owner_action: Some(owner_action),
                };
                super::super::coordination::sync_owner_wait_tx(&tx, &blocker, Some(&wait), now)?;
            }
            let mut data = json!({
                "reason": candidate.reason,
                "kind": candidate.kind,
                "message": core::bound_chars(message, 512),
                "withheld_routes_blocked": withheld_routes_blocked,
                "waiting_turn": waiting_turn,
                "resume_blocker": resume_blocker,
            });
            if candidate.reason == HandoffReason::CyberPolicy
                && let Some(seq) = candidate.refusal_event_seq
            {
                data["refusal_event_seq"] = json!(seq);
            }
            let event = insert_daemon_event(
                &tx,
                now,
                HANDOFF_WAITING,
                "handoff",
                Some(source),
                Some(candidate.agent.generation),
                data,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(vec![event])
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// The newest handoff fact for this exact generation, using the partial
    /// index so an absent handoff needs no scan of the Agent's wider journal.
    pub fn latest_handoff_event(&self, agent: &str, generation: i64) -> Result<Option<Event>> {
        self.ensure_committed_reads()?;
        let row = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_handoff_generation
                 WHERE agent = ?1 AND generation = ?2
                   AND kind IN ('handoff.queued', 'handoff.settled', 'handoff.waiting')
                 ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(event_from_record).transpose()
    }
}

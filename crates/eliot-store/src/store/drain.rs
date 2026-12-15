use super::*;

/// Legacy subject copies have the daemon's thread and report or recovery
/// envelope for this recipient. A matching thread alone can be ordinary mail.
pub(crate) const LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE: &str =
    "sender IN ('owner', 'swarm') AND thread GLOB 'attention-*-advisory'
     AND (text GLOB ('Eliot attention report for Agent a' || recipient || ' generation *. Incident *')
          OR text GLOB ('Eliot attention recovery for Agent a' || recipient || ' generation *. Incident *'))
     AND text GLOB '*See the structured x.user.agent.attention event for details.'";

/// Rows that still block drain, excluding passive Swarm notes and pruned
/// observer attach/detach noise. Shared by the bounded list and its total so the
/// drain report can mark truncation honestly for any omission (the list
/// bound or the page byte bound trimming full command rows).
const UNSETTLED_COMMANDS_WHERE: &str = concat!(
    "state IN ('accepted', 'queued', 'dispatched', 'unknown') AND NOT ",
    undispatched_swarm_note_sql!(),
    "
                  AND NOT (state = 'unknown' AND verb IN ('attach','detach')
                    AND EXISTS(SELECT 1 FROM agents a WHERE a.id = commands.target AND a.observe_only = 1)
                    AND NOT EXISTS(SELECT 1 FROM source_state s WHERE s.agent = commands.target
                        AND s.source NOT IN ('daemon','os','git','workspace_process') AND s.state = 'open'))
                  AND NOT (state = 'queued' AND target IS NOT NULL AND EXISTS (
                    SELECT 1 FROM agents a WHERE a.id = commands.target
                      AND (commands.generation < a.generation OR (
                        commands.generation = a.generation AND (
                          a.state IN ('stopped','failed','lost')
                          OR EXISTS(SELECT 1 FROM agent_successors h WHERE h.agent = a.id
                              AND h.generation = commands.generation))))))"
);
// Deferred Swarm notes can wait for a post-restart safe point. A claimed
// note is dispatched and remains subject to the ordinary settlement gate.
// Older-generation queued rows cannot dispatch. Future-generation inputs
// may still acquire their binding and must retain their drain gate.
const RESTART_COMMANDS_WHERE: &str = "state = 'dispatched'
    OR (state IN ('accepted', 'queued') AND NOT (
            verb = 'inject' AND principal GLOB 'swarm_note:*'
            AND COALESCE(json_extract(args, '$.point'), '') IN ('next_input', 'turn_safe_point')
        ) AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id = commands.id)
        AND NOT (state = 'queued' AND target IS NOT NULL AND EXISTS (
            SELECT 1 FROM agents a WHERE a.id = commands.target
              AND (commands.generation < a.generation OR (
                commands.generation = a.generation AND (
                  a.state IN ('stopped','failed','lost')
                  OR EXISTS(SELECT 1 FROM agent_successors h WHERE h.agent = a.id
                      AND h.generation = commands.generation))))
        )))";

/// Only unsettled commands still awaiting dispatch. Keep the sparse index
/// predicate and all drain exclusions, even for project-scoped overviews.
pub(crate) fn queued_commands(conn: &Connection, project: Option<&str>) -> Result<usize> {
    let sql = format!(
        "SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}
         AND state IN ('accepted','queued')
         AND (?1 IS NULL OR EXISTS (
             SELECT 1 FROM agents a WHERE a.id = commands.target AND a.project = ?1))"
    );
    conn.query_row(&sql, [project], |row| row.get::<_, i64>(0))
        .map(|count| count as usize)
        .map_err(sql_error!())
}

pub struct RestartCommandBlocker {
    pub id: String,
    pub verb: String,
    pub state: String,
    pub stage: String,
    pub agent: Option<String>,
    pub workspace_stop: Option<String>,
}

pub(super) fn restart_exited_agents_on(
    connection: &Connection,
    owned: &[(String, i64)],
) -> Result<Vec<(String, i64)>> {
    let mut statement = connection
        .prepare_cached(
            "SELECT id,generation FROM agents
             WHERE observe_only=0 AND state IN ('busy','waiting') AND generation>0 ORDER BY id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
        .map_err(sql_error!())?;
    let mut exited = Vec::new();
    for row in rows {
        let (agent, generation) = row.map_err(sql_error!())?;
        let key = (format_agent_id(agent), generation);
        if !owned.contains(&key)
            && capacity::has_process_custody_exit_tx(connection, agent, generation)?
        {
            exited.push(key);
        }
    }
    Ok(exited)
}

pub(super) fn has_restart_work_on(
    connection: &Connection,
    lossless: bool,
    exited: &[(String, i64)],
) -> Result<bool> {
    let needs_idle = core::api::SUPPORTED_HARNESSES
        .iter()
        .filter(|harness| core::api::HarnessCapabilities::of(harness).restart_requires_idle)
        .collect::<Vec<_>>();
    let exited = encode_json(&exited)?;
    let active: bool = connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM agents WHERE observe_only=0 AND
           (state IN ('created','starting') OR
            ((active_turn IS NOT NULL OR state IN ('busy','waiting'))
              AND (?1 OR harness IN (SELECT value FROM json_each(?2)))))
           AND NOT EXISTS (SELECT 1 FROM json_each(?3)
               WHERE json_extract(value,'$[0]')='a'||agents.id
                 AND json_extract(value,'$[1]')=agents.generation))",
        )
        .map_err(sql_error!())?
        .query_row(
            params![lossless, encode_json(&needs_idle)?, exited],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if active {
        return Ok(true);
    }
    // The advisory gate may skip exact generations the seal will settle.
    // The seal reruns this gate after settlement with an empty list.
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM commands WHERE ({RESTART_COMMANDS_WHERE})
         AND NOT EXISTS (SELECT 1 FROM json_each(?1)
             WHERE json_extract(value,'$[0]')='a'||commands.target
               AND json_extract(value,'$[1]')=commands.generation))"
    );
    connection
        .prepare_cached(&sql)
        .map_err(sql_error!())?
        .query_row([exited], |row| row.get(0))
        .map_err(sql_error!())
}

// Startup scans after Runtime adoption and loss reconciliation. A live Agent
// can recover a planned-update SEND for its exact native binding even when
// adoption kept its generation. A process-loss SEND still needs an applied
// Resume admitted after it.
const RECOVER_ACCEPTED_COMMAND_FILTER: &str =
    "(((
       (((state = 'accepted' AND (principal = 'owner' OR verb = 'send'))
          OR (state = 'queued' AND verb = 'send')) AND parent_command IS NULL
        AND selector IS NULL
        AND NOT EXISTS (SELECT 1 FROM workspaces w
            WHERE w.agent = commands.target AND w.start_command_id = commands.id))
       OR (link_kind = 'handoff' AND state IN ('accepted','queued'))
       OR (verb = 'worktree.remove' AND state = 'queued')
       OR (link_kind = 'switch' AND ordinal = 0 AND verb = 'launch' AND state = 'accepted'
           AND EXISTS (SELECT 1 FROM commands p WHERE p.id = commands.parent_command
                       AND p.method = 'swarm.switch' AND p.state = 'dispatched')
           AND NOT EXISTS (SELECT 1 FROM workspaces w WHERE w.agent = commands.target AND w.start_command_id = commands.id))
       OR (link_kind = 'switch' AND ordinal = 2 AND verb = 'stop' AND state = 'accepted'
           AND EXISTS (SELECT 1 FROM commands p WHERE p.id = commands.parent_command
                       AND p.method = 'swarm.switch' AND p.state = 'failed')))
       AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=commands.id))
       OR (verb = 'send' AND state IN ('accepted', 'queued') AND turn_id IS NULL
           AND EXISTS (SELECT 1 FROM restart_deferred_sends d
               JOIN agents a ON a.id=commands.target AND a.generation=commands.generation
                 AND a.state IN ('idle','busy','waiting') AND a.archived=0 AND a.observe_only=0
                 AND a.native_scope=d.native_scope AND a.native_ref=d.native_ref
               WHERE d.command_id=commands.id AND d.sealed=1
                 AND (d.restart_id NOT GLOB 'process-loss:*' OR EXISTS (
                     SELECT 1 FROM commands resumed
                     WHERE resumed.target=a.id AND resumed.generation=a.generation
                       AND resumed.verb='resume' AND resumed.state='applied'
                       AND resumed.rowid>commands.rowid)))))";

// The local event and Applied receipt commit together. A targetless user
// event still in Dispatched has no committed effect and can finish at startup.
pub(super) const RECOVER_DISPATCHED_USER_EVENT_FILTER: &str =
    "state = 'dispatched' AND verb IN ('notify', 'emit') AND target IS NULL AND generation IS NULL";

/// Retained-unresolved unknowns as a SQL predicate over durable Store facts
/// (on the `commands` table, without alias): a stored `unknown` command whose
/// target Agent generation has no live process, no open turn or reader behind
/// exactly that generation. Terminal generations (`stopped`/`failed`/`lost`)
/// retire unconditionally; rows on fenced generations are residue, so an open
/// source or a live turn only backs the command while the Agent is still on
/// that generation. Only a recorded turn matching the Agent's live turn
/// backs the command; an unknown with no turn never reads as turn-backed.
/// The predicate is exhaustive over all unknowns (no page cap) and
/// binds no id lists, so excluding it never approaches the SQLite variable
/// limit no matter how many unknowns are retained.
const RETAINED_UNKNOWN_PREDICATE: &str = "state = 'unknown'
    AND target IS NOT NULL AND generation IS NOT NULL
    AND EXISTS (
        SELECT 1 FROM agents a WHERE a.id = commands.target
        AND NOT EXISTS (
            SELECT 1 FROM processes p
            WHERE (p.owner = 'agent:a' || commands.target || '#' || commands.generation
                OR p.owner = 'workspace:a' || commands.target || '#' || commands.generation)
              AND p.state IN ('running', 'unknown')
        )
        AND NOT (commands.turn_id IS NOT NULL AND commands.turn_id IS a.active_turn)
        AND NOT (a.generation = commands.generation AND a.active_turn IS NOT NULL)
        AND (
            a.state IN ('stopped', 'failed', 'lost')
            OR a.generation != commands.generation
            OR NOT EXISTS (
                SELECT 1 FROM source_state s
                WHERE s.agent = a.id AND s.generation = commands.generation
                  AND s.source NOT IN ('daemon', 'os', 'git', 'workspace_process')
                  AND s.state = 'open'
            )
        )
    )";

impl Store {
    /// Candidates for journal readback. The seal rechecks process exit within its transaction.
    pub fn restart_exited_agents(&self, owned: &[(String, i64)]) -> Result<Vec<(String, i64)>> {
        self.ensure_committed_reads()?;
        restart_exited_agents_on(&self.connection, owned)
    }

    /// Advisory gate before backing up. The seal repeats it after settling the candidates.
    pub fn has_restart_work(&self, lossless: bool, exited: &[(String, i64)]) -> Result<bool> {
        has_restart_work_on(&self.connection, lossless, exited)
    }

    pub fn restart_command_blockers(&self, limit: i64) -> Result<Vec<RestartCommandBlocker>> {
        let sql = format!(
            "WITH blockers AS (
                SELECT id, verb, state, target, generation, outcome, parent_command, link_kind, created_at
                FROM commands WHERE {RESTART_COMMANDS_WHERE} ORDER BY created_at, id LIMIT ?1
             )
             SELECT b.id, b.verb, b.state, b.target,
                    json_extract(b.outcome, '$.stage'), w.phase,
                    json_extract(w.outcome, '$.stop_command_id')
             FROM blockers b LEFT JOIN workspaces w ON w.agent = b.target AND (
                (w.start_command_id = b.id AND w.target_generation = b.generation + 1)
                OR (b.link_kind = 'send' AND w.start_command_id = b.parent_command
                    AND w.target_generation = b.generation))
             ORDER BY b.created_at, b.id"
        );
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit], |row| {
                let verb: String = row.get(1)?;
                let state: String = row.get(2)?;
                let stage: Option<String> = row.get(4)?;
                let phase: Option<String> = row.get(5)?;
                let stage = match (verb.as_str(), phase) {
                    ("launch" | "resume", Some(phase)) => format!("workspace.{phase}"),
                    ("send", Some(phase)) => format!("waiting for workspace.{phase}"),
                    _ => stage
                        .filter(|stage| {
                            !stage.is_empty()
                                && stage.len() <= 64
                                && stage.bytes().all(|byte| {
                                    byte.is_ascii_alphanumeric() || b"._-".contains(&byte)
                                })
                        })
                        .unwrap_or_else(|| match state.as_str() {
                            "accepted" => "pre_dispatch".to_owned(),
                            "queued" => "dispatch_queue".to_owned(),
                            _ => "dispatched".to_owned(),
                        }),
                };
                Ok(RestartCommandBlocker {
                    id: row.get(0)?,
                    verb,
                    state,
                    stage,
                    agent: row.get::<_, Option<i64>>(3)?.map(format_agent_id),
                    workspace_stop: row.get(6)?,
                })
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Exact fleet count shared by desktop sidebar and daemon status.
    pub fn count_queued_commands(&self) -> Result<usize> {
        queued_commands(&self.connection, None)
    }

    /// Total unsettled commands ignoring the drain list bound and the page
    /// byte bound. Compare with the bounded list to mark truncation honestly
    /// for any omission reason.
    pub fn count_unsettled_commands(&self) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}");
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Live custody snapshot from the Store source of truth: distinct process
    /// owners with at least one non-exited (`running`/`unknown`) process
    /// record, ordered by owner. Returns the bounded prefix and the total
    /// distinct owner count; the caller reports truncation as
    /// `owners.len() < total`, so no omission can read back as completeness.
    /// A held workspace operation lock alone writes no process record and
    /// never appears here; only observed live children do.
    /// Pin the live-only index: without statistics SQLite can prefer the
    /// full owner/state index and visit every retained exited incarnation.
    pub fn live_process_owners(&self, limit: usize) -> Result<(Vec<LiveProcessOwner>, usize)> {
        validate_limit(limit)?;
        let total: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM (SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown'))",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown')
                 ORDER BY owner LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?;
        let mut owners = Vec::new();
        for row in rows {
            if let Some(owner) = parse_live_process_owner(&row.map_err(sql_error!())?) {
                owners.push(owner);
            }
        }
        Ok((owners, usize::try_from(total.max(0)).unwrap_or(0)))
    }

    /// Last retained-event watermark for status and retention readback: the
    /// same `rule_history_coverage.pruned_through` the event bounds report.
    pub fn retention_watermark(&self) -> Result<i64> {
        retention::coverage_pruned_through(&self.connection)
    }

    /// Classify the daemon's current unknown IDs using the same durable
    /// predicate as the drain page and count.
    pub fn retained_unknown_ids(&self, ids: &[String]) -> Result<HashSet<String>> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let sql = format!(
            "SELECT commands.id FROM json_each(?1) AS requested
             CROSS JOIN commands ON commands.id = requested.value
             WHERE {RETAINED_UNKNOWN_PREDICATE}"
        );
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        statement
            .query_map([encode_json(&ids)?], |row| row.get(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    /// Total retained-unresolved unknowns, exhaustive over all stored
    /// unknowns: no page cap, so an older retained unknown can never hide
    /// behind the classification bound and block drain forever.
    pub fn count_retained_unknown_commands(&self) -> Result<i64> {
        let sql = format!(
            "SELECT COUNT(*) FROM commands INDEXED BY commands_retained_unknown_page
             WHERE {RETAINED_UNKNOWN_PREDICATE}"
        );
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Bounded retained-unresolved page for the drain receipt, oldest first,
    /// with the same predicate as the total. The caller marks truncation
    /// honestly against the total for any omission reason.
    pub fn list_retained_unknown_commands(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(RETAINED_UNKNOWN_PREDICATE, limit)
    }

    /// Observation mode for one bounded drain page. Read it with the page in
    /// one committed snapshot or under the writer lock.
    pub fn drain_agent_observation_modes(
        &self,
        page: &[Command],
    ) -> Result<BTreeMap<String, bool>> {
        let agents = page
            .iter()
            .filter_map(|command| command.target.as_deref())
            .map(parse_agent_id)
            .collect::<Result<Vec<_>>>()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT id,observe_only FROM agents WHERE id IN (SELECT value FROM json_each(?1))",
            )
            .map_err(sql_error!())?;
        statement
            .query_map([encode_json(&agents)?], |row| {
                Ok((format_agent_id(row.get(0)?), row.get(1)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()
            .map_err(sql_error!())
    }

    /// Return unsettled commands without letting terminal history consume the limit.
    pub fn list_unsettled_commands(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(UNSETTLED_COMMANDS_WHERE, limit)
    }

    /// Return unsettled commands with retained-unresolved unknowns excluded in
    /// SQL before `ORDER BY`/`LIMIT`, so retained entries can never occupy the
    /// bounded drain prefix and hide a live command behind it. The predicate
    /// binds no ids, so the exclusion never approaches the SQLite variable
    /// limit. Callers compare the companion excluding count against the
    /// returned page and keep blocking while unlisted commands remain: an
    /// unlisted id is never excused.
    pub fn list_unsettled_commands_excluding_retained(&self, limit: usize) -> Result<Vec<Command>> {
        self.list_commands_matching(
            &format!("{UNSETTLED_COMMANDS_WHERE} AND NOT ({RETAINED_UNKNOWN_PREDICATE})"),
            limit,
        )
    }

    fn list_commands_matching(&self, predicate: &str, limit: usize) -> Result<Vec<Command>> {
        validate_limit(limit)?;
        let sql = format!(
            "{COMMAND_RECORD_SELECT} WHERE {predicate} ORDER BY created_at, rowid LIMIT ?1"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], command_record_from_row)
            .map_err(sql_error!())?;
        let mut commands = Vec::new();
        for row in rows {
            commands.push(command_from_raw(row.map_err(sql_error!())?)?.command);
        }
        enforce_page_bytes(&mut commands)?;
        Ok(commands)
    }

    /// Total unsettled commands with retained-unresolved unknowns excluded in
    /// SQL, ignoring the drain list bound and the page byte bound. Compare
    /// with the excluding bounded list to mark truncation honestly for any
    /// reason. The predicate binds no ids: at any retained count the query
    /// still prepares with a single `LIMIT` bind.
    pub fn count_unsettled_commands_excluding_retained(&self) -> Result<i64> {
        let sql = format!(
            "SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE} AND NOT ({RETAINED_UNKNOWN_PREDICATE})"
        );
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Enumerate only boot admissions, in the same order as the per-key
    /// recovery pass. The writer rechecks eligibility before dispatch.
    pub fn boot_admission_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT id FROM commands INDEXED BY commands_boot_admissions
             WHERE (state IN ('accepted','queued') OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
               AND (({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
             ORDER BY created_at, rowid"
        );
        let mut statement = db!(self.connection.prepare(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Only boot and missed observations need the full evidence stream.
    pub fn command_controller_keys(
        &self,
        scopes: Option<&HashSet<(String, i64)>>,
        ids: &HashSet<String>,
    ) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        const EVIDENCE: &str = "method='command.submit' AND state IN ('unknown','dispatched')
            AND verb IN ('resume','stop','attention.emit','inject','send','steer','interrupt')";
        if let Some(scopes) = scopes {
            // Drive both seeks from the wake keys. The four-state predicate
            // matches the partial index even though evidence needs only two.
            // A noncanonical hint cannot match a stored Agent. Keep the
            // remaining generations and independently supplied command IDs.
            let scopes: Vec<_> = scopes
                .iter()
                .filter_map(|(agent, generation)| Some((parse_agent_id(agent).ok()?, *generation)))
                .collect();
            let sql = format!(
                "SELECT commands.id FROM json_each(?1) AS scope
                 CROSS JOIN commands INDEXED BY commands_turn_unknown
                 WHERE target=json_extract(scope.value,'$[0]')
                   AND generation=json_extract(scope.value,'$[1]')
                   AND state IN ('accepted','queued','dispatched','unknown') AND {EVIDENCE}
                 UNION
                 SELECT commands.id FROM json_each(?2) AS requested
                 CROSS JOIN commands WHERE commands.id=requested.value AND {EVIDENCE}"
            );
            let mut statement = db!(self.connection.prepare_cached(&sql));
            let rows = db!(statement
                .query_map(params![encode_json(&scopes)?, encode_json(ids)?], |row| row
                    .get(0)));
            return rows.collect::<rusqlite::Result<_>>().map_err(sql_error!());
        }
        let sql = format!(
            "SELECT id FROM commands INDEXED BY commands_unsettled_created
             WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown')
               AND {EVIDENCE}"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Recheck one key under the Store lock before handing it to the scheduler.
    /// Full retained commands are loaded individually, not as a wire-sized page.
    pub fn recover_accepted_admission(&self, id: &str) -> Result<Option<Admission>> {
        self.ensure_writer_healthy()?;
        let eligible = format!(
            "({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER})"
        );
        let Some(row) = load_command_row_if(&self.connection, id, Some(&eligible))? else {
            return Ok(None);
        };
        let command = command_from_raw(row)?.command;
        let linked_command = load_linked_command(&self.connection, id)?
            .filter(|linked| matches!(linked.state, CommandState::Accepted | CommandState::Queued));
        Ok(Some(Admission {
            command,
            linked_command,
            events: Vec::new(),
            is_new: false,
        }))
    }
}

/// One live custody owner: an Agent generation with at least one
/// non-exited process record. `workspace` distinguishes live workspace
/// children (`workspace:` owners) from controlled native children
/// (`agent:` owners).
pub struct LiveProcessOwner {
    pub agent: String,
    pub generation: i64,
    pub workspace: bool,
}

/// Parse a stored process owner (`agent:<id>#<generation>` or
/// `workspace:<id>#<generation>`). Anything else is a corrupt row the drain
/// report must not fabricate custody from.
fn parse_live_process_owner(owner: &str) -> Option<LiveProcessOwner> {
    let (scope, rest) = owner.split_once(':')?;
    let workspace = match scope {
        "agent" => false,
        "workspace" => true,
        _ => return None,
    };
    let (agent, generation) = rest.rsplit_once('#')?;
    let generation = generation.parse::<i64>().ok()?;
    if agent.trim().is_empty() || generation < 0 {
        return None;
    }
    Some(LiveProcessOwner {
        agent: agent.to_owned(),
        generation,
        workspace,
    })
}

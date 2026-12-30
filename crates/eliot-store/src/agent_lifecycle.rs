//! Explicit owner tree operations, sharing retention's command deletion.
use super::*;
use context::{UNDISPATCHED_SWARM_NOTE_SQL, withdraw_swarm_notes_tx};
use eliot_core::NativeChildActivityState;
use eliot_core::{ErrorCode, api::AgentTreeResponse};

fn delete_sql_error(error: rusqlite::Error, statement: &'static str) -> Error {
    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
        return Error::new(
            ErrorCode::SourceIntegrity,
            "Agent deletion violates a Store constraint",
        );
    }
    translate_sql_error(error, statement, false)
}

macro_rules! delete_sql_error {
    () => {
        |error| delete_sql_error(error, sql_site!())
    };
}

macro_rules! delete_db {
    ($expression:expr) => {
        $expression.map_err(delete_sql_error!())?
    };
}

fn current_agent_tree_tx(
    tx: &Transaction<'_>,
    root: i64,
    archived: Option<bool>,
    before_cleanup: bool,
) -> Result<(Vec<i64>, Vec<Agent>)> {
    if load_agent_by_num(tx, root)?.is_none() {
        return Err(Error::new(ErrorCode::NotFound, "Agent was not found"));
    }
    let members = hierarchy::subtree_member_nums(tx, root, MAX_PAGE_ENTRIES as i64)?;
    if members.len() > MAX_PAGE_ENTRIES {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Agent tree exceeds operation bound",
        ));
    }
    let method = if archived.is_some() {
        "agent.archive"
    } else {
        "agent.delete"
    };
    let blocking_command_sql = format!(
        "SELECT c.id,c.state,c.generation FROM commands c WHERE c.target=?1
           AND (c.state IN ('accepted','queued','dispatched') OR (c.state='unknown' AND NOT ?2))
           AND NOT {UNDISPATCHED_SWARM_NOTE_SQL}
           AND NOT (?3 AND c.state='unknown' AND (c.verb IN ('launch','stop') OR (c.verb='send' AND c.probe=1)))
         ORDER BY c.created_at,c.id LIMIT 1"
    );
    let mut agents = Vec::with_capacity(members.len());
    for num in &members {
        let row = load_agent_by_num(tx, *num)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Agent tree changed"))?;
        // Archive hides a tree that is not working: idle, ended
        // (stopped, failed or lost), or detached external observation.
        // Delete needs a settled end or a detached observer. A detached
        // observer is an observe-only Unknown row with no live reader:
        // the custody check below still refuses an attached observer
        // with an open source, and the turn/command checks still apply.
        // A terminal child turn can qualify as idle while its producer still
        // owns the live reader.
        let idle = row.state == AgentState::Idle
            || row.activity.as_ref().is_some_and(|activity| {
                !activity.has_open_turn
                    && matches!(
                        activity.state,
                        NativeChildActivityState::Idle | NativeChildActivityState::Interrupted
                    )
            });
        let detached_observer = row.observe_only
            && row.origin == core::AgentOrigin::External
            && row.state == AgentState::Unknown;
        let probe_cleanup = archived.is_none() && row.is_automatic_provider_probe();
        let check_cleanup = archived.is_none() && row.is_harness_check();
        let allowed = if archived.is_some() {
            idle || row.state.is_terminal() || detached_observer
        } else {
            matches!(row.state, AgentState::Stopped | AgentState::Failed)
                || ((probe_cleanup || check_cleanup) && row.state == AgentState::Lost)
                || detached_observer
        };
        if !allowed {
            if archived.is_some()
                && let Some(message) = native_children::archive_blocker(tx, &row)?
            {
                return Err(Error::new(ErrorCode::Busy, message));
            }
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} is {:?}; {} requires {}",
                    row.id,
                    row.state,
                    method,
                    if archived.is_some() {
                        "idle or ended (stopped, failed or lost)"
                    } else {
                        "stopped or failed"
                    },
                ),
            ));
        }
        // Archive changes visibility only. It must not reserve cleanup or
        // depend on process, artifact, command, or native-session custody.
        if archived.is_some() {
            agents.push(row);
            continue;
        }
        project_transfer::require_deletable(tx, &row)?;
        workspace::require_workspace_owner_deletable(tx, &row)?;
        if probe_cleanup {
            let bound: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds h JOIN commands c ON c.id=h.probe_command
                               WHERE c.target=?1)",
                [num], |r| r.get(0),
            ).map_err(sql_error!())?;
            if bound {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "provider probe hold is still bound",
                ));
            }
        }
        if let Some(turn) = row.active_turn.as_deref() {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} generation {} has active turn {turn}",
                    row.id, row.generation
                ),
            ));
        }
        if !row.pending.is_empty() {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} generation {} has {} pending requests",
                    row.id,
                    row.generation,
                    row.pending.len()
                ),
            ));
        }
        let allow_drained_unknowns = check_cleanup
            && !row.observe_only
            && row.state.is_terminal()
            && unknown_generations_drained(tx, *num)?;
        let command: Option<(String, String, Option<i64>)> = tx
            .prepare_cached(&blocking_command_sql)
            .map_err(sql_error!())?
            .query_row(params![num, allow_drained_unknowns, probe_cleanup,], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()
            .map_err(sql_error!())?;
        if let Some((command, state, generation)) = command {
            let generation =
                generation.map_or_else(|| "unassigned".to_owned(), |value| value.to_string());
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} has {state} command {command} (generation {generation})",
                    row.id
                ),
            ));
        }
        // A stopped native observation preserves unknown turns after its
        // producer grant ended. A running turn still blocks even if an
        // earlier unknown turn is retained.
        let ended_observation = row.activity.is_some() && row.state == AgentState::Stopped;
        let turn: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT t.turn_id,t.state,t.generation FROM turns t WHERE t.agent=?1
             AND (t.state='running' OR (t.state='unknown' AND NOT ?3))
             AND NOT (?2 AND t.state='unknown' AND EXISTS(
                 SELECT 1 FROM commands c WHERE c.target=t.agent AND c.generation=t.generation
                   AND c.turn_id=t.turn_id AND c.verb='send' AND c.probe=1))
             ORDER BY t.generation,t.turn_id LIMIT 1",
                params![
                    num,
                    probe_cleanup,
                    allow_drained_unknowns || ended_observation
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((turn, state, generation)) = turn {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("{} generation {generation} has {state} turn {turn}", row.id),
            ));
        }
        let workspace_cleanup_generation = if before_cleanup {
            workspace::load_workspace(tx, *num)?
                .filter(|workspace| {
                    workspace.target_generation == row.generation
                        && matches!(
                            workspace.phase,
                            core::WorkspacePhase::Ready | core::WorkspacePhase::Failed
                        )
                })
                .map(|workspace| workspace.target_generation)
        } else {
            None
        };
        if let Some(blocker) =
            agent_custody::custody_blocker_tx(tx, *num, true, workspace_cleanup_generation)?
        {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("{} still has {}", row.id, blocker.detail),
            ));
        }
        agents.push(row);
    }
    Ok((members, agents))
}

/// Daemon-owned harness checks can be discarded after that same proof.
fn unknown_generations_drained(tx: &Transaction<'_>, agent: i64) -> Result<bool> {
    let mut statement = tx
        .prepare(
            "SELECT generation FROM commands WHERE target=?1 AND state='unknown'
             UNION SELECT generation FROM turns WHERE agent=?1 AND state='unknown'
             LIMIT ?2",
        )
        .map_err(sql_error!())?;
    let generations = statement
        .query_map(params![agent, MAX_PAGE_ENTRIES as i64 + 1], |row| {
            row.get::<_, Option<i64>>(0)
        })
        .map_err(sql_error!())?;
    for (index, generation) in generations.enumerate() {
        let Some(generation) = generation.map_err(sql_error!())? else {
            return Ok(false);
        };
        if index == MAX_PAGE_ENTRIES
            || !super::capacity::has_owned_exit_and_reader_drain_tx(tx, agent, generation)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn preflight_agent_delete_tx(
    tx: &Transaction<'_>,
    id: &str,
    agent: &str,
    native_subtree_generation: Option<i64>,
    now: i64,
) -> Result<Vec<Agent>> {
    validate_id_age(id, now)?;
    let root = parse_agent_id(agent)?;
    let (members, current) = current_agent_tree_tx(tx, root, None, true)?;
    if let Some(generation) = native_subtree_generation
        && !current
            .iter()
            .any(|member| member.id == agent && member.generation == generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "the Agent changed after its native subtree was approved",
        ));
    }
    prepare_delete_tree_tx(tx, &members)?;
    Ok(current)
}

impl Store {
    /// Return the current deletable Agent tree without reserving a cleanup
    /// receipt. External effects are performed by the caller before deletion.
    pub fn inspect_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        generation: Option<i64>,
        now: i64,
    ) -> Result<Vec<Agent>> {
        let tx = db!(self.connection.transaction());
        preflight_agent_delete_tx(&tx, id, agent, generation, now)
    }

    /// Delete Agent rows after the caller has removed their owned external
    /// resources. Store changes and events commit together.
    pub fn delete_agent_tree(
        &mut self,
        agent: &str,
        now: i64,
    ) -> Result<Change<AgentTreeResponse>> {
        self.ensure_committed_reads()?;
        self.ensure_writer_healthy()?;
        let outcome = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let root = parse_agent_id(agent)?;
            let (members, _) = current_agent_tree_tx(&tx, root, None, false)?;
            let events = delete_tree_tx(&tx, &members, now)?;
            let result = AgentTreeResponse {
                agent: agent.to_owned(),
                affected: members.len(),
                archived: None,
                deleted: true,
            };
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: result,
                events,
            })
        })();
        self.fault_on_persistence_error(&outcome);
        outcome
    }

    pub fn agent_unknowns(&self, agent: &str) -> Result<(Option<Command>, Option<Turn>)> {
        let num = parse_agent_id(agent)?;
        let command: Option<String> = self.connection.query_row(
            "SELECT id FROM commands WHERE target=?1 AND state='unknown' ORDER BY created_at,id LIMIT 1",
            [num], |row| row.get(0),
        ).optional().map_err(sql_error!())?;
        let turn: Option<(i64, String)> = self.connection.query_row(
            "SELECT generation,turn_id FROM turns WHERE agent=?1 AND state='unknown' ORDER BY generation,turn_id LIMIT 1",
            [num], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(sql_error!())?;
        Ok((
            command
                .map(|id| self.get_command(&id))
                .transpose()?
                .flatten(),
            turn.map(|(generation, id)| self.get_turn(agent, generation, &id))
                .transpose()?
                .flatten(),
        ))
    }

    pub fn archive_agent_tree(
        &mut self,
        id: &str,
        agent: &str,
        archived: bool,
        now: i64,
    ) -> Result<Change<AgentTreeResponse>> {
        const METHOD: &str = "agent.archive";
        self.ensure_committed_reads()?;
        let payload = json!({"agent":agent,"archived":archived});
        self.ensure_writer_healthy()?;
        let result = (|| {
            validate_ulid(id)?;
            let root = parse_agent_id(agent)?;
            let digest = canonical::digest(&payload)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(result) = super::replay_owner_write(&tx, "owner", id, METHOD, &digest)? {
                return Ok(Change {
                    value: result,
                    events: Vec::new(),
                });
            }
            validate_id_age(id, now)?;
            let (members, _) = current_agent_tree_tx(&tx, root, Some(archived), false)?;
            for num in &members {
                db!(set_archived(&tx, archived, now, *num));
            }
            let events = Vec::new();
            let result = AgentTreeResponse {
                agent: agent.to_owned(),
                affected: members.len(),
                archived: Some(archived),
                deleted: false,
            };
            insert_write_tx(
                &tx,
                id,
                "owner",
                METHOD,
                &digest,
                &encode_json(&result)?,
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: result,
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn prepare_delete_tree_tx(tx: &Transaction<'_>, members: &[i64]) -> Result<Vec<String>> {
    const MAX_DELETE_COMMANDS: usize = 10_000;
    // Temporary selection is transaction-local and is never a second deletion ledger.
    delete_db!(tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS deleted_agents(id INTEGER PRIMARY KEY);
         CREATE TEMP TABLE IF NOT EXISTS deleted_commands(id TEXT PRIMARY KEY NOT NULL);
         DELETE FROM deleted_agents;
         DELETE FROM deleted_commands;"
    ));
    for num in members {
        delete_db!(tx.execute("INSERT INTO deleted_agents VALUES (?1)", [num]));
    }
    // Drive lookups from the selected IDs. On a fresh preflight connection
    // SQLite otherwise scans Agent and command history for each tree.
    let retained_root: bool = delete_db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM deleted_agents d CROSS JOIN agents a ON a.root=d.id
                       WHERE a.observe_only=1 AND a.id NOT IN (SELECT id FROM deleted_agents))",
        [],
        |row| row.get(0),
    ));
    if retained_root {
        return Err(Error::new(
            ErrorCode::Busy,
            "a retained native observation still refers to this root",
        ));
    }
    let mut command_count = delete_db!(tx.execute(
        "INSERT INTO deleted_commands
         SELECT id FROM commands WHERE target IN (SELECT id FROM deleted_agents) LIMIT ?1",
        [MAX_DELETE_COMMANDS as i64 + 1],
    ));
    if command_count <= MAX_DELETE_COMMANDS {
        // Include targetless admission ancestors. Shared ancestors are removed below.
        command_count += delete_db!(tx.execute(
            "WITH RECURSIVE selected(id) AS (
                 SELECT id FROM deleted_commands
                 UNION
                 SELECT p.id FROM selected s
                 JOIN commands c ON c.id=s.id JOIN commands p ON p.id=c.parent_command
                 WHERE p.target IS NULL AND p.state IN ('applied','failed','rejected','cancelled')
                   AND ((p.parent_command IS NULL AND (
                            (c.link_kind=?1 AND p.selector IS NOT NULL)
                         OR (c.link_kind='rule_action' AND p.verb IN ('rule','timer.run','rule.catch_up'))
                         OR (c.link_kind='switch' AND p.method='swarm.switch')))
                     OR (c.link_kind='handoff' AND p.method='swarm.handoff'))
             )
             INSERT INTO deleted_commands
             SELECT s.id FROM selected s CROSS JOIN commands p ON p.id=s.id
             WHERE p.target IS NULL LIMIT ?2",
            params![
                hierarchy::SELECTOR_LINK_KIND,
                (MAX_DELETE_COMMANDS - command_count) as i64 + 1
            ],
        ));
    }
    if command_count > MAX_DELETE_COMMANDS {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Agent command tree exceeds deletion bound",
        ));
    }
    command_count -= delete_db!(tx.execute(
        "WITH RECURSIVE shared(id) AS (
             SELECT p.id FROM deleted_commands d CROSS JOIN commands p ON p.id=d.id
             WHERE p.target IS NULL AND EXISTS (
                 SELECT 1 FROM commands c WHERE c.parent_command=p.id
                   AND c.id NOT IN (SELECT id FROM deleted_commands))
             UNION
             SELECT p.id FROM shared s JOIN commands c ON c.id=s.id
             JOIN commands p ON p.id=c.parent_command JOIN deleted_commands d ON d.id=p.id
             WHERE p.target IS NULL
         ) DELETE FROM deleted_commands WHERE id IN (SELECT id FROM shared)",
        [],
    ));
    let crossing: Option<String> = delete_db!(
        tx.query_row(
            "SELECT p.id FROM deleted_commands d CROSS JOIN commands p ON p.id=d.id
         WHERE EXISTS (SELECT 1 FROM commands c WHERE c.parent_command=p.id
                       AND c.id NOT IN (SELECT id FROM deleted_commands))
         UNION ALL
         SELECT p.id FROM deleted_commands d CROSS JOIN commands c ON c.id=d.id
         JOIN commands p ON p.id=c.parent_command
         WHERE p.id NOT IN (SELECT id FROM deleted_commands)
           AND (p.state NOT IN ('applied','failed','rejected','cancelled')
             OR p.target IS NOT NULL)
         LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()
    );
    if let Some(command) = crossing {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "command {command} crosses the selected Agent tree and still needs its linked history"
            ),
        ));
    }
    let ids: Vec<String> = tx
        .prepare(
            "WITH RECURSIVE tree(id,depth) AS (
                 SELECT c.id,0 FROM deleted_commands d CROSS JOIN commands c ON c.id=d.id
                 WHERE c.parent_command IS NULL
                    OR c.parent_command NOT IN (SELECT id FROM deleted_commands)
                 UNION ALL
                 SELECT c.id,t.depth+1 FROM commands c JOIN tree t ON c.parent_command=t.id
                 JOIN deleted_commands d ON d.id=c.id
                 WHERE t.depth<1000
             ) SELECT id FROM tree ORDER BY depth DESC",
        )
        .map_err(delete_sql_error!())?
        .query_map([], |r| r.get(0))
        .map_err(delete_sql_error!())?
        .collect::<rusqlite::Result<_>>()
        .map_err(delete_sql_error!())?;
    if ids.len() != command_count {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "command tree is incomplete or exceeds its depth bound",
        ));
    }
    Ok(ids)
}

fn delete_tree_tx(tx: &Transaction<'_>, members: &[i64], now: i64) -> Result<Vec<Event>> {
    let ids = prepare_delete_tree_tx(tx, members)?;
    let events = capacity::deleted_account_releases_tx(tx, now)?;
    for agent in members {
        // Delete prunes the tree's history in this transaction.
        withdraw_swarm_notes_tx(tx, *agent, "agent_deleted", now, None)?;
    }
    delete_db!(processes::delete_tree_processes(tx));
    delete_db!(tx.execute("DELETE FROM child_process_counts WHERE EXISTS(SELECT 1 FROM deleted_agents d WHERE child_process_counts.owner GLOB 'agent:a'||d.id||'#*' OR child_process_counts.owner GLOB 'workspace:a'||d.id||'#*')",[]));
    // Preserve existing mutation receipts. Create retry tombstones only
    // for commands whose identities would otherwise disappear.
    delete_db!(retain_deleted_command_write_tombstones(tx, now));
    // A deleted probe binding is proven settled (the tree guard above admits
    // no live or unknown command), so its claim falls back to the
    // conservative held restriction instead of violating the held/probing
    // CHECK or silently dropping the restriction. Genuinely unknown ongoing
    // probes never reach this statement: they block the delete above.
    delete_db!(provider_holds::clear_deleted_probe_claims_tx(tx, now));
    // A deleted holder passes the worktree on to its own successor, so an
    // earlier source in the chain never regains a worktree someone else holds.
    for _ in 0..64 {
        let moved = delete_db!(switch::advance_deleted_successor_chain_tx(tx));
        if moved == 0 {
            break;
        }
    }
    // A deleted terminal successor still proves that a surviving source
    // generation handed off. Keep that no-FK row as its durable fence.
    delete_db!(switch::delete_agent_tree_successors_tx(tx));
    delete_db!(config_overlay::delete_agent_tree_configs_tx(tx));
    delete_db!(agent_edits::delete_agent_tree_edits_tx(tx));
    delete_db!(workspace::delete_agent_tree_workspaces_tx(tx));
    delete_db!(background_wakes::delete_agent_tree_background_wakes_tx(tx));
    delete_db!(delete_agent_tree_turns(tx));
    delete_db!(native_events::delete_agent_tree_pending_requests_tx(tx));
    delete_db!(delete_agent_tree_source_owners_tx(tx));
    delete_db!(crate::source_state::delete_agent_tree_rows(tx));
    delete_db!(native_events::delete_agent_tree_session_usage_tx(tx));
    delete_db!(tx.execute(
        "DELETE FROM goals WHERE agent IN (SELECT id FROM deleted_agents)",
        []
    ));
    delete_db!(attribution::delete_agent_tree_claims_tx(tx));
    delete_db!(capacity::delete_agent_tree_owned_exits_tx(tx));
    delete_db!(chat_organization::delete_agent_tree_chat_overlays_tx(tx));
    delete_db!(native_children::delete_agent_tree_registrations_tx(tx));
    delete_db!(coordination::delete_agent_tree_messages(tx));
    // Mark a conservative history floor before removing individual retained events.
    delete_db!(retention::advance_rule_history_for_deleted_agents_tx(tx));
    delete_db!(crate::event_coverage::record_event_pruning_tx(
        tx,
        "agent IN (SELECT id FROM deleted_agents)",
        [],
    ));
    delete_db!(delete_agent_tree_events_tx(tx));
    // Keep every surviving child and its original ordinal. Readback must
    // report a gap for the parent whose admitted expansion is now incomplete.
    delete_db!(mark_deleted_children_pruned(tx));
    delete_db!(retention::delete_commands_tx(
        tx,
        ids.iter().map(String::as_str)
    ));
    delete_db!(clear_deleted_agent_links(tx));
    delete_db!(delete_selected_agents(tx));
    delete_db!(tx.execute_batch("DELETE FROM deleted_commands; DELETE FROM deleted_agents;"));
    Ok(events)
}

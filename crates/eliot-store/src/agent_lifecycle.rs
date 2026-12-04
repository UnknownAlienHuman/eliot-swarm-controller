//! Explicit owner tree operations, sharing retention's command deletion.
use super::*;
use context::{UNDISPATCHED_SWARM_NOTE_SQL, withdraw_swarm_notes_tx};
use eliot_core::ErrorCode;
use eliot_core::NativeChildActivityState;
use eliot_core::api::AgentTreeResponse;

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

#[derive(serde::Deserialize)]
#[serde(from = "StoredAgentDeleteReceipt")]
enum AgentDeleteReceipt {
    Pending,
    Completed(AgentTreeResponse),
    Refused(Error),
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum StoredAgentDeleteReceipt {
    Staged {
        #[serde(rename = "__eliot_agent_delete")]
        stage: AgentDeleteStage,
    },
    Completed(AgentTreeResponse),
}

#[derive(serde::Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum AgentDeleteStage {
    Pending,
    Refused { error: AgentDeleteError },
}

#[derive(serde::Deserialize)]
struct AgentDeleteError {
    code: String,
    message: String,
}

impl From<StoredAgentDeleteReceipt> for AgentDeleteReceipt {
    fn from(receipt: StoredAgentDeleteReceipt) -> Self {
        match receipt {
            StoredAgentDeleteReceipt::Completed(result) => Self::Completed(result),
            StoredAgentDeleteReceipt::Staged {
                stage: AgentDeleteStage::Pending,
            } => Self::Pending,
            StoredAgentDeleteReceipt::Staged {
                stage: AgentDeleteStage::Refused { error },
            } => {
                let Some(code) = ErrorCode::decode_wire(&error.code) else {
                    return Self::Refused(Error::new(
                        ErrorCode::InvalidReply,
                        "stored agent deletion error code is invalid",
                    ));
                };
                Self::Refused(Error::new(code, error.message))
            }
        }
    }
}

fn agent_delete_payload(agent: &str) -> Value {
    json!({"agent":agent,"archived":null})
}

fn agent_delete_pending_value() -> Value {
    json!({"__eliot_agent_delete":{"state":"pending"}})
}

fn agent_delete_error_value(error: &Error) -> Value {
    json!({
        "__eliot_agent_delete": {
            "state": "refused",
            "error": {
                "code": &error.code,
                "message": error.message.as_str()
            }
        }
    })
}

fn agent_delete_replay_result(receipt: AgentDeleteReceipt) -> Result<AgentTreeResponse> {
    match receipt {
        AgentDeleteReceipt::Pending => Err(Error::new(
            ErrorCode::Unknown,
            "Agent deletion has an unsettled external cleanup receipt",
        )),
        AgentDeleteReceipt::Completed(value) => Ok(value),
        AgentDeleteReceipt::Refused(error) => Err(error),
    }
}

fn agent_delete_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    digest: &[u8],
) -> Result<Option<AgentDeleteReceipt>> {
    super::cleanup::replay_cleanup_write(tx, "owner", id, "agent.delete", digest)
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
           AND NOT (?4 AND c.generation<=?5 AND c.verb='send' AND c.turn_id IS NULL
                    AND c.state IN ('accepted','queued') AND EXISTS (
                        SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id AND d.sealed=1))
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
        if archived.is_none() {
            project_transfer::require_deletable(tx, &row)?;
            workspace::require_workspace_owner_deletable(tx, &row)?;
        }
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
        let allow_drained_unknowns = (archived.is_some() || check_cleanup)
            && !row.observe_only
            && row.state.is_terminal()
            && unknown_generations_drained(tx, *num)?;
        let command: Option<(String, String, Option<i64>)> = tx
            .prepare_cached(&blocking_command_sql)
            .map_err(sql_error!())?
            .query_row(
                params![
                    num,
                    allow_drained_unknowns,
                    probe_cleanup,
                    archived == Some(true),
                    row.generation
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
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
        // Delete needs drained custody. Archive of an ended member needs
        // resolved custody, so it never hides a process, artifact or
        // native source the owner must still resolve; Eliot's own os, git
        // and workspace-process observers of a resumable Agent may stay
        // open. An idle member keeps its live custody (archive never
        // stops a generation); unarchive only reveals.
        let guard = match archived {
            None => Some(true),
            Some(true) if !idle => Some(false),
            Some(_) => None,
        };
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
        if let Some(observers) = guard
            && let Some(blocker) =
                custody_blocker_tx(tx, *num, observers, workspace_cleanup_generation)?
        {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "{} still has {}; {method} requires {} custody",
                    row.id,
                    blocker.detail,
                    if observers { "drained" } else { "resolved" }
                ),
            ));
        }
        agents.push(row);
    }
    Ok((members, agents))
}

/// Archive preserves unknown history after exact process exit and reader drain.
/// Daemon-owned harness checks can also be discarded after that same proof.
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

fn verify_agent_delete_snapshot(expected: &[Agent], current: &[Agent]) -> Result<()> {
    let mut expected_ids = expected
        .iter()
        .map(|agent| Ok((parse_agent_id(&agent.id)?, agent.generation)))
        .collect::<Result<Vec<_>>>()?;
    let mut current_ids = current
        .iter()
        .map(|agent| Ok((parse_agent_id(&agent.id)?, agent.generation)))
        .collect::<Result<Vec<_>>>()?;
    expected_ids.sort_unstable();
    current_ids.sort_unstable();
    if expected_ids.windows(2).any(|pair| pair[0].0 == pair[1].0) || expected_ids != current_ids {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Agent tree membership or generation changed since delete inspection",
        ));
    }
    Ok(())
}

impl Store {
    /// Read and preflight a tree before the manager plans external cleanup.
    /// An exact completed write replays; a reserved write stays unknown until
    /// the manager settles it.
    pub fn inspect_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        now: i64,
    ) -> Result<(Option<AgentTreeResponse>, Vec<Agent>)> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent);
        if let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? {
            return Ok((Some(agent_delete_replay_result(result)?), Vec::new()));
        }
        self.ensure_writer_healthy()?;

        let digest = canonical::digest(&payload)?;
        let outcome = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(receipt) = agent_delete_receipt_tx(&tx, id, &digest)? {
                return agent_delete_replay_result(receipt)
                    .map(|result| (Some(result), Vec::new()));
            }
            validate_id_age(id, now)?;
            let root = parse_agent_id(agent)?;
            let (members, current) = current_agent_tree_tx(&tx, root, None, true)?;
            prepare_delete_tree_tx(&tx, &members)?;
            tx.rollback().map_err(sql_error!(@ "ROLLBACK"))?;
            Ok((None, current))
        })();
        self.fault_on_persistence_error(&outcome);
        if outcome.is_err() && !self.connection.is_autocommit() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent delete inspection rollback could not be verified",
            ));
        }
        outcome
    }

    /// Recheck the inspected tree and reserve its agent.delete write before
    /// the manager dispatches native or worktree cleanup.
    pub fn reserve_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        expected: &[Agent],
        now: i64,
    ) -> Result<()> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent);
        if let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? {
            return match result {
                AgentDeleteReceipt::Pending => Err(Error::new(
                    ErrorCode::Unknown,
                    "Agent deletion already has an unsettled external cleanup receipt",
                )),
                AgentDeleteReceipt::Completed(_) => Err(Error::new(
                    ErrorCode::BadState,
                    "Agent deletion is already complete; inspect its retained result",
                )),
                AgentDeleteReceipt::Refused(error) => Err(error),
            };
        }
        self.ensure_writer_healthy()?;
        let outcome = self.reserve_agent_delete_inner(id, agent, expected, now, &payload);
        self.fault_on_persistence_error(&outcome);
        if outcome.is_err() && !self.connection.is_autocommit() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent delete reservation rollback could not be verified",
            ));
        }
        outcome
    }

    fn reserve_agent_delete_inner(
        &mut self,
        id: &str,
        agent: &str,
        expected: &[Agent],
        now: i64,
        payload: &Value,
    ) -> Result<()> {
        let digest = canonical::digest(payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if let Some(receipt) = agent_delete_receipt_tx(&tx, id, &digest)? {
            return match receipt {
                AgentDeleteReceipt::Pending => Err(Error::new(
                    ErrorCode::Unknown,
                    "Agent deletion already has an unsettled external cleanup receipt",
                )),
                AgentDeleteReceipt::Completed(_) => Err(Error::new(
                    ErrorCode::BadState,
                    "Agent deletion is already complete; inspect its retained result",
                )),
                AgentDeleteReceipt::Refused(error) => Err(error),
            };
        }
        validate_id_age(id, now)?;
        let root = parse_agent_id(agent)?;
        let (members, current) = current_agent_tree_tx(&tx, root, None, true)?;
        verify_agent_delete_snapshot(expected, &current)?;
        prepare_delete_tree_tx(&tx, &members)?;
        tx.execute_batch("DELETE FROM deleted_agents; DELETE FROM deleted_commands;")
            .map_err(sql_error!())?;
        let result = encode_json(&agent_delete_pending_value())?;
        insert_write_tx(&tx, id, "owner", "agent.delete", &digest, &result, now)
            .map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// Finish a reserved delete after external cleanup. The retained write,
    /// generation snapshot, lifecycle guards and tree command preflight are
    /// all rechecked in the deletion transaction.
    pub fn finish_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        expected: &[Agent],
        now: i64,
    ) -> Result<AgentTreeResponse> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent);
        if let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? {
            match result {
                AgentDeleteReceipt::Pending => {}
                AgentDeleteReceipt::Completed(result) => return Ok(result),
                AgentDeleteReceipt::Refused(error) => return Err(error),
            }
        }
        self.ensure_writer_healthy()?;
        let outcome = self.finish_agent_delete_inner(id, agent, expected, now, &payload);
        self.fault_on_persistence_error(&outcome);
        if outcome.is_err() && !self.connection.is_autocommit() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent deletion rollback could not be verified",
            ));
        }
        outcome
    }

    fn finish_agent_delete_inner(
        &mut self,
        id: &str,
        agent: &str,
        expected: &[Agent],
        now: i64,
        payload: &Value,
    ) -> Result<AgentTreeResponse> {
        let digest = canonical::digest(payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        match agent_delete_receipt_tx(&tx, id, &digest)? {
            Some(AgentDeleteReceipt::Pending) => {}
            Some(AgentDeleteReceipt::Completed(result)) => return Ok(result),
            Some(AgentDeleteReceipt::Refused(error)) => return Err(error),
            None => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Agent deletion has no cleanup reservation",
                ));
            }
        }
        let root = parse_agent_id(agent)?;
        let (members, current) = current_agent_tree_tx(&tx, root, None, false)?;
        verify_agent_delete_snapshot(expected, &current)?;
        delete_tree_tx(&tx, &members, now)?;
        let result = AgentTreeResponse {
            agent: agent.to_owned(),
            affected: members.len(),
            archived: None,
            deleted: true,
        };
        let changed = tx
            .execute(
                "UPDATE writes SET result=?1
                 WHERE id=?2 AND principal='owner' AND method='agent.delete'
                   AND payload_digest=?3 AND result=?4",
                params![
                    encode_json(&result)?,
                    id,
                    digest,
                    encode_json(&agent_delete_pending_value())?
                ],
            )
            .map_err(delete_sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::BadState,
                "Agent delete reservation changed before settlement",
            ));
        }
        if let Err(error) = commit_sql(&tx) {
            if tx.is_autocommit()
                && error.sqlite_error_code() != Some(rusqlite::ErrorCode::ConstraintViolation)
            {
                self.write_faulted.defer_recovery();
                return Err(sql_error!(error, "COMMIT").with_code(ErrorCode::Unknown));
            }
            return Err(delete_sql_error(error, sql_site!("COMMIT")));
        }
        Ok(result)
    }

    /// Retain a definite cleanup refusal while leaving the Agent tree intact.
    /// An unknown outcome deliberately leaves the reservation unsettled.
    pub fn fail_agent_delete(&mut self, id: &str, agent: &str, error: &Error) -> Result<()> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent);
        let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Agent deletion has no cleanup reservation to fail",
            ));
        };
        match result {
            AgentDeleteReceipt::Pending if error.code == ErrorCode::Unknown => return Ok(()),
            AgentDeleteReceipt::Pending => {}
            AgentDeleteReceipt::Completed(_) | AgentDeleteReceipt::Refused(_) => return Ok(()),
        }
        self.ensure_writer_healthy()?;
        let outcome = self.fail_agent_delete_inner(id, agent, error, &payload);
        self.fault_on_persistence_error(&outcome);
        if outcome.is_err() && !self.connection.is_autocommit() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent delete refusal rollback could not be verified",
            ));
        }
        outcome
    }

    fn fail_agent_delete_inner(
        &mut self,
        id: &str,
        agent: &str,
        error: &Error,
        payload: &Value,
    ) -> Result<()> {
        let digest = canonical::digest(payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        match agent_delete_receipt_tx(&tx, id, &digest)? {
            Some(AgentDeleteReceipt::Pending) => {}
            Some(AgentDeleteReceipt::Completed(_) | AgentDeleteReceipt::Refused(_)) => {
                return Ok(());
            }
            None => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Agent deletion has no cleanup reservation to fail",
                ));
            }
        }
        let root = parse_agent_id(agent)?;
        if load_agent_by_num(&tx, root)?.is_none() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent deletion is reserved but its Agent row is absent",
            ));
        }
        let changed = tx
            .execute(
                "UPDATE writes SET result=?1
                 WHERE id=?2 AND principal='owner' AND method='agent.delete'
                   AND payload_digest=?3 AND result=?4",
                params![
                    encode_json(&agent_delete_error_value(error))?,
                    id,
                    digest,
                    encode_json(&agent_delete_pending_value())?
                ],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::BadState,
                "Agent delete reservation changed before refusal settlement",
            ));
        }
        commit_transaction(tx, &self.write_faulted)
    }

    /// First retained unknown of each kind across all generations. Lifecycle
    /// deletion checks historical work too; diagnosis must use the same scope,
    /// independent of its bounded recent-turn page.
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
        if let Some(result) = self.cleanup_replay("owner", id, METHOD, &payload)? {
            return Ok(Change {
                value: result,
                events: Vec::new(),
            });
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            validate_ulid(id)?;
            let root = parse_agent_id(agent)?;
            let digest = canonical::digest(&payload)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(result) =
                super::cleanup::replay_cleanup_write(&tx, "owner", id, METHOD, &digest)?
            {
                return Ok(Change {
                    value: result,
                    events: Vec::new(),
                });
            }
            validate_id_age(id, now)?;
            let (members, agents) = current_agent_tree_tx(&tx, root, Some(archived), false)?;
            let mut events = Vec::new();
            for (num, member) in members.iter().zip(agents) {
                if archived {
                    withdraw_swarm_notes_tx(&tx, *num, "agent_archived", now, Some(&mut events))?;
                    events.extend(super::restart_queue::retire_sealed(
                        &tx,
                        *num,
                        member.generation,
                        None,
                        "restart_agent_archived",
                        now,
                    )?);
                }
                db!(tx.execute(
                    "UPDATE agents SET archived=?1,updated_at=?2 WHERE id=?3",
                    params![archived, now, num],
                ));
            }
            let result = AgentTreeResponse {
                agent: agent.to_owned(),
                affected: members.len(),
                archived: Some(archived),
                deleted: false,
            };
            db!(insert_write_tx(
                &tx,
                id,
                "owner",
                METHOD,
                &digest,
                &encode_json(&result)?,
                now
            ));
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

/// The ended states in which a custody-held archived Agent stays visible
/// under the default archived exclusion. `agent.list` rows and counts and
/// the organization projection's members and totals all apply this list
/// with [`default_list_custody_agents`], so a row lists exactly where the
/// projection counts it.
pub(crate) const CUSTODY_VISIBLE_STATES: &str = "'stopped','failed','lost'";

/// Distinct Agent numbers holding unresolved custody for the default
/// `agent.list` exclusion (the same blockers as [`custody_blocker_tx`]
/// with observers disabled): an unexited owned process, an `unknown`
/// artifact, or an open non-daemon, non-observer source. Each leg seeks its
/// own table instead of scanning archived history per row, so the archived
/// branch and its counts stay bounded by live custody rather than by the
/// retained fleet size.
pub(crate) fn default_list_custody_agents(connection: &Connection) -> Result<Vec<i64>> {
    use std::collections::BTreeSet;
    let mut agents = BTreeSet::new();
    let mut statement = connection
        // Without planner statistics SQLite can scan the covering index over
        // every retained process, including exited ones.
        .prepare(
            "SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner
             WHERE state IN ('running','unknown')",
        )
        .map_err(sql_error!())?;
    let owners = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for owner in owners {
        let owner = owner.map_err(sql_error!())?;
        let num = owner
            .strip_prefix("agent:a")
            .or_else(|| owner.strip_prefix("workspace:a"))
            .and_then(|rest| rest.split('#').next())
            .and_then(|num| num.parse::<i64>().ok());
        if let Some(num) = num {
            agents.insert(num);
        }
    }
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT agent FROM artifacts INDEXED BY artifacts_unknown_agent
             WHERE json_extract(body,'$.state')='unknown'",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(sql_error!())?;
    for row in rows {
        agents.insert(row.map_err(sql_error!())?);
    }
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT agent FROM source_state
             WHERE state='open' AND source!='daemon'
               AND source NOT IN ('os','git','workspace_process')",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(sql_error!())?;
    for row in rows {
        agents.insert(row.map_err(sql_error!())?);
    }
    Ok(agents.into_iter().collect())
}

pub(super) struct CustodyBlocker {
    pub(super) detail: String,
    pub(super) unknown_artifact: bool,
}

/// A settled managed workspace keeps its process source open until removal.
/// Only delete preflight can defer that exact generation's source. Every
/// live process remains a blocker, and record deletion requires closure.
pub(super) fn custody_blocker_tx(
    tx: &Connection,
    agent: i64,
    observers: bool,
    workspace_cleanup_generation: Option<i64>,
) -> Result<Option<CustodyBlocker>> {
    tx.query_row(
        "SELECT state||' '||role||' process '||pid||' ('||owner||')',0 AS unknown_artifact FROM processes
             WHERE state IN ('running','unknown')
               AND (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*')
         UNION ALL SELECT 'unknown artifact '||id,1 FROM artifacts WHERE agent=?1 AND json_extract(body,'$.state')='unknown'
         UNION ALL SELECT 'open '||source||' source (generation '||generation||')',0 FROM source_state
             WHERE agent=?1 AND state='open' AND source!='daemon'
               AND (?2 OR source NOT IN ('os','git','workspace_process'))
               AND NOT (source='workspace_process' AND generation IS ?3)
         ORDER BY unknown_artifact LIMIT 1",
        params![agent, observers, workspace_cleanup_generation],
        |row| Ok(CustodyBlocker {
            detail: row.get(0)?,
            unknown_artifact: row.get(1)?,
        }),
    )
    .optional()
    .map_err(sql_error!())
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
    let retained_root: bool = delete_db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM deleted_agents d JOIN agents a ON a.root=d.id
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
        // Include targetless admission ancestors, including a handoff nested
        // inside a switch. Shared ancestors are removed from this selection below.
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
             SELECT s.id FROM selected s JOIN commands p ON p.id=s.id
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
             SELECT p.id FROM deleted_commands d JOIN commands p ON p.id=d.id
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
            "SELECT p.id FROM deleted_commands d JOIN commands p ON p.id=d.id
         WHERE EXISTS (SELECT 1 FROM commands c WHERE c.parent_command=p.id
                       AND c.id NOT IN (SELECT id FROM deleted_commands))
            OR EXISTS (SELECT 1 FROM switch_checkout_owners f
                       WHERE f.switch_command IN (p.id,p.parent_command))
         UNION ALL
         SELECT p.id FROM deleted_commands d JOIN commands c ON c.id=d.id
         JOIN commands p ON p.id=c.parent_command
         WHERE p.id NOT IN (SELECT id FROM deleted_commands)
           AND (p.state NOT IN ('applied','failed','rejected','cancelled')
             OR p.target IS NOT NULL
             OR EXISTS (SELECT 1 FROM switch_checkout_owners f
                        WHERE f.switch_command IN (p.id,p.parent_command)))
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
    let latest: i64=tx.query_row("SELECT COALESCE(MAX(seq),0) FROM events WHERE agent IN (SELECT id FROM deleted_agents)",[],|r|r.get(0)).map_err(delete_sql_error!())?;
    // Rules traverse the global log. Per-Agent sources consume only their own
    // generation's history; the stopped-and-drained guard already excludes
    // every live source in the selected tree.
    let pin: Option<(String, String)> = delete_db!(
        tx.query_row(
            "SELECT principal,rule FROM rule_state WHERE enabled=1
         AND (current_cursor<?1 OR (retiring_cursor<?1 AND retiring_cursor<retire_through))
         ORDER BY principal,rule LIMIT 1",
            [latest],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
    );
    if let Some((principal, rule)) = pin {
        return Err(Error::new(
            ErrorCode::Busy,
            format!("retained history is pinned by a live rule cursor ({principal}/{rule}); retry after it catches up or remove the obsolete rule"),
        ).with_where(AGENT_DELETE_RULE_CURSOR));
    }
    let ids: Vec<String> = tx
        .prepare(
            "WITH RECURSIVE tree(id,depth) AS (
                 SELECT c.id,0 FROM deleted_commands d JOIN commands c ON c.id=d.id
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

pub const AGENT_DELETE_RULE_CURSOR: &str = "store.agent_delete.rule_cursor";

fn delete_tree_tx(tx: &Transaction<'_>, members: &[i64], now: i64) -> Result<()> {
    let ids = prepare_delete_tree_tx(tx, members)?;
    for agent in members {
        // Delete prunes the tree's history in this transaction.
        withdraw_swarm_notes_tx(tx, *agent, "agent_deleted", now, None)?;
    }
    delete_db!(tx.execute("DELETE FROM processes WHERE EXISTS(SELECT 1 FROM deleted_agents d WHERE processes.owner GLOB 'agent:a'||d.id||'#*' OR processes.owner GLOB 'workspace:a'||d.id||'#*')",[]));
    delete_db!(tx.execute("DELETE FROM child_process_counts WHERE EXISTS(SELECT 1 FROM deleted_agents d WHERE child_process_counts.owner GLOB 'agent:a'||d.id||'#*' OR child_process_counts.owner GLOB 'workspace:a'||d.id||'#*')",[]));
    // Preserve existing mutation receipts. Create retry tombstones only
    // for commands whose identities would otherwise disappear.
    delete_db!(tx.execute(
        "INSERT INTO writes(id,principal,method,payload_digest,result,created_at)
         SELECT c.id,c.principal,c.method,c.payload_digest,'{}',?1
         FROM deleted_commands d JOIN commands c ON c.id=d.id
         WHERE NOT EXISTS (SELECT 1 FROM writes w WHERE w.id=c.id)",
        [now],
    ));
    // A deleted probe binding is proven settled (the tree guard above admits
    // no live or unknown command), so its claim falls back to the
    // conservative held restriction instead of violating the held/probing
    // CHECK or silently dropping the restriction. Genuinely unknown ongoing
    // probes never reach this statement: they block the delete above.
    delete_db!(tx.execute("UPDATE provider_holds SET probe_command=NULL, state='held', updated_at=?1 WHERE probe_command IN (SELECT id FROM deleted_commands)",[now]));
    // Active cleanup attempts already block. Deleting the Agent supersedes
    // plan items that never acquired an attempt fence.
    // A deleted holder passes the worktree on to its own successor, so an
    // earlier source in the chain never regains a worktree someone else holds.
    for _ in 0..64 {
        let moved = delete_db!(tx.execute(
            "UPDATE agent_successors SET successor =
                 (SELECT next.successor FROM agent_successors next
                  WHERE next.agent = agent_successors.successor)
             WHERE successor IN (SELECT id FROM deleted_agents)
               AND agent NOT IN (SELECT id FROM deleted_agents)
               AND EXISTS (SELECT 1 FROM agent_successors next
                           WHERE next.agent = agent_successors.successor)",
            []
        ));
        if moved == 0 {
            break;
        }
    }
    delete_db!(tx.execute(
        "DELETE FROM agent_successors WHERE agent IN (SELECT id FROM deleted_agents)
             OR successor IN (SELECT id FROM deleted_agents)",
        []
    ));
    for (table, column) in [
        ("agent_config", "agent"),
        ("agent_edits", "agent"),
        ("workspaces", "agent"),
        ("agent_wakes", "agent"),
        ("background_process_wakes", "agent"),
        ("turns", "agent"),
        ("pending_requests", "agent"),
        ("source_owners", "agent"),
        ("source_state", "agent"),
        ("session_usage", "agent"),
        ("goals", "agent"),
        ("goal_markers", "agent"),
        ("claims", "agent"),
        ("owned_exits", "agent"),
        ("mail_notices", "recipient"),
        ("attention_wakes", "recipient"),
        ("completion_digests", "parent"),
        ("artifacts", "agent"),
        ("chat_organization", "agent"),
        ("git_checkpoints", "agent"),
        ("git_checkpoint_restore_points", "agent"),
        ("git_work_tasks", "agent"),
    ] {
        delete_db!(tx.execute(
            &format!("DELETE FROM {table} WHERE {column} IN (SELECT id FROM deleted_agents)"),
            []
        ));
    }
    delete_db!(tx.execute("DELETE FROM native_child_registrations WHERE producer IN (SELECT id FROM deleted_agents) OR parent IN (SELECT id FROM deleted_agents) OR child IN (SELECT id FROM deleted_agents)",[]));
    delete_db!(tx.execute("DELETE FROM messages WHERE recipient IN (SELECT id FROM deleted_agents) OR sender IN (SELECT 'a'||id FROM deleted_agents)",[]));
    // Mark a conservative history floor before removing individual retained events.
    delete_db!(tx.execute("UPDATE rule_history_coverage SET pruned_through=MAX(pruned_through,COALESCE((SELECT MAX(seq) FROM events WHERE agent IN (SELECT id FROM deleted_agents)),0)) WHERE singleton=1",[]));
    delete_db!(crate::event_coverage::record_event_pruning_tx(
        tx,
        "agent IN (SELECT id FROM deleted_agents)",
        [],
    ));
    delete_db!(tx.execute(
        "DELETE FROM events WHERE agent IN (SELECT id FROM deleted_agents)",
        []
    ));
    // Keep every surviving child and its original ordinal. Readback must
    // report a gap for the parent whose admitted expansion is now incomplete.
    delete_db!(tx.execute(
        "UPDATE commands SET children_pruned=1 WHERE id IN (
             SELECT c.parent_command FROM deleted_commands d JOIN commands c ON c.id=d.id
             WHERE c.parent_command NOT IN (SELECT id FROM deleted_commands))",
        [],
    ));
    delete_db!(retention::delete_commands_tx(
        tx,
        ids.iter().map(String::as_str)
    ));
    delete_db!(tx.execute(
        "UPDATE agents SET parent=NULL,root=NULL WHERE id IN (SELECT id FROM deleted_agents)",
        []
    ));
    delete_db!(tx.execute(
        "DELETE FROM agents WHERE id IN (SELECT id FROM deleted_agents)",
        []
    ));
    delete_db!(tx.execute_batch("DELETE FROM deleted_commands; DELETE FROM deleted_agents;"));
    Ok(())
}

/// Bounded sparse quota update range. `truncated` means the final page was
/// full, so more rows may follow the returned observations.
pub struct QuotaObservationRange {
    pub observations: Vec<core::api::harness::QuotaObservation>,
    pub truncated: bool,
}

/// Maximum sparse quota pages per read; more rows mark the range truncated.
const MAX_QUOTA_PAGES: usize = 16;

impl Store {
    pub fn latest_quota_observation(
        &self,
        harness: &str,
        route_identity: &str,
        snapshot: &Value,
        now: i64,
    ) -> Result<Option<core::api::harness::QuotaObservation>> {
        Ok(self
            .quota_observations(harness, route_identity, snapshot, now, None)?
            .observations
            .pop())
    }

    /// Read the bounded sparse update sequence since a confirmed read, oldest
    /// first. At most [`MAX_QUOTA_PAGES`] pages are read; `truncated` tells
    /// the caller to mark the affected windows unknown instead of applying
    /// a partial range.
    pub fn quota_observations_after(
        &self,
        harness: &str,
        route_identity: &str,
        snapshot: &Value,
        now: i64,
        login_changed_at: i64,
        fetched_at: i64,
    ) -> Result<QuotaObservationRange> {
        self.quota_observations(
            harness,
            route_identity,
            snapshot,
            now,
            Some((login_changed_at, fetched_at)),
        )
    }

    fn quota_observations(
        &self,
        harness: &str,
        route_identity: &str,
        snapshot: &Value,
        now: i64,
        read_bound: Option<(i64, i64)>,
    ) -> Result<QuotaObservationRange> {
        self.ensure_committed_reads()?;
        const MAX_QUOTA_ROWS_PER_PAGE: i64 = 64;
        let complete = |observations| {
            Ok(QuotaObservationRange {
                observations,
                truncated: false,
            })
        };
        let Some((login_changed_at, observed_after)) = read_bound else {
            let mut query = self.connection.prepare_cached(
                "SELECT e.data FROM events e JOIN agents a ON a.id=e.agent
             WHERE e.kind='quota.observed' AND a.harness=?1 AND a.generation=e.generation
               AND json_extract(a.profile_snapshot,'$.native_route_identity')=?2
               AND json_extract(a.profile_snapshot,'$.account') IS json_extract(?3,'$.account')
               AND json_extract(a.profile_snapshot,'$.pass_env') IS json_extract(?3,'$.pass_env')
               AND json_extract(a.profile_snapshot,'$.api_key_env') IS json_extract(?3,'$.api_key_env')
               AND json_extract(a.profile_snapshot,'$.literal_env') IS json_extract(?3,'$.literal_env')
               AND json_extract(a.profile_snapshot,'$.route_binding') IS json_extract(?3,'$.route_binding')
               AND json_extract(e.data,'$.observation.observedAtMs') <= ?4
             ORDER BY json_extract(e.data,'$.observation.observedAtMs') DESC,e.seq DESC LIMIT 1",
            ).map_err(sql_error!())?;
            let rows = query
                .query_map(
                    params![harness, route_identity, encode_json(snapshot)?, now,],
                    |row| row.get::<_, String>(0),
                )
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            return complete(
                rows.into_iter()
                    .rev()
                    .map(decode_quota_observation)
                    .collect::<Result<_>>()?,
            );
        };
        // Page ascending from the read bound so every sparse update applies in
        // order, up to MAX_QUOTA_PAGES. The cursor is the last returned
        // (observedAtMs, seq) pair; seq is globally unique, so pages neither
        // overlap nor skip. Starting past every sequence at the bound
        // timestamp keeps the read bound strict on the first page. A full
        // final page means more rows may follow: stop and report the range
        // truncated so the caller marks the affected windows unknown instead
        // of applying a partial range.
        let mut observations = Vec::new();
        let mut cursor_ms = observed_after;
        let mut cursor_seq = i64::MAX;
        for _ in 0..MAX_QUOTA_PAGES {
            let mut query = self.connection.prepare_cached(
                "SELECT e.data, e.seq FROM events e JOIN agents a ON a.id=e.agent
             WHERE e.kind='quota.observed' AND a.harness=?1 AND a.generation=e.generation
               AND json_extract(a.profile_snapshot,'$.native_route_identity')=?2
               AND json_extract(a.profile_snapshot,'$.account') IS json_extract(?3,'$.account')
               AND json_extract(a.profile_snapshot,'$.pass_env') IS json_extract(?3,'$.pass_env')
               AND json_extract(a.profile_snapshot,'$.api_key_env') IS json_extract(?3,'$.api_key_env')
               AND json_extract(a.profile_snapshot,'$.literal_env') IS json_extract(?3,'$.literal_env')
               AND json_extract(a.profile_snapshot,'$.route_binding') IS json_extract(?3,'$.route_binding')
               AND json_extract(e.data,'$.observation.observedAtMs') <= ?4
               AND (json_extract(e.data,'$.observation.observedAtMs')>?6
                    OR (json_extract(e.data,'$.observation.observedAtMs')=?6 AND e.seq>?7))
               AND (?5 IS NULL OR EXISTS (
                 SELECT 1 FROM events ready INDEXED BY events_agent
                  WHERE ready.agent=e.agent AND ready.generation=e.generation
                    AND ready.kind='session.ready' AND ready.source='stream'
                    AND ready.seq<e.seq AND ready.ts>?5))
             ORDER BY json_extract(e.data,'$.observation.observedAtMs') ASC,e.seq ASC LIMIT ?8",
            ).map_err(sql_error!())?;
            let rows = query
                .query_map(
                    params![
                        harness,
                        route_identity,
                        encode_json(snapshot)?,
                        now,
                        login_changed_at,
                        cursor_ms,
                        cursor_seq,
                        MAX_QUOTA_ROWS_PER_PAGE
                    ],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            let page_full = rows.len() >= MAX_QUOTA_ROWS_PER_PAGE as usize;
            for (data, seq) in rows {
                let observation = decode_quota_observation(data)?;
                cursor_ms = observation.observed_at_ms;
                cursor_seq = seq;
                observations.push(observation);
            }
            if !page_full {
                return complete(observations);
            }
        }
        Ok(QuotaObservationRange {
            observations,
            truncated: true,
        })
    }
}

fn decode_quota_observation(data: String) -> Result<core::api::harness::QuotaObservation> {
    let value: Value = decode_json(&data)?;
    let observation: core::api::harness::QuotaObservation = serde_json::from_value(
        value.get("observation").cloned().unwrap_or(Value::Null),
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "retained quota observation invalid",
        )
    })?;
    observation.validate()?;
    Ok(observation)
}

//! Explicit owner tree operations, sharing retention's command deletion.
use super::*;
use context::{UNDISPATCHED_SWARM_NOTE_SQL, withdraw_swarm_notes_tx};
use eliot_core::ErrorCode;
use eliot_core::NativeChildActivityState;
use eliot_core::api::{AgentTreeResponse, CleanupApplyRequest, CleanupApplyResponse, CleanupPlan};

type AgentDeleteAttempt = (CleanupApplyRequest, CleanupApplyResponse, Arc<Vec<String>>);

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
    Pending(Value),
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
    Pending {
        #[serde(default)]
        binding: Value,
    },
    Refused {
        error: AgentDeleteError,
    },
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
                stage: AgentDeleteStage::Pending { binding },
            } => Self::Pending(binding),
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

fn agent_delete_payload(agent: &str, native_subtree_generation: Option<i64>) -> Value {
    let mut payload = json!({"agent":agent,"archived":null});
    if let Some(generation) = native_subtree_generation {
        payload["native_subtree"] = json!(true);
        payload["native_subtree_generation"] = json!(generation);
    }
    payload
}

fn agent_delete_pending_value(binding: &impl serde::Serialize) -> Value {
    json!({"__eliot_agent_delete":{"state":"pending", "binding":binding}})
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

fn agent_delete_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    digest: &[u8],
) -> Result<Option<AgentDeleteReceipt>> {
    super::replay_cleanup_write(tx, "owner", id, "agent.delete", digest)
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
    if archived != Some(false) {
        let pending = cleanup::pending_native_only_agents(tx)?;
        if let Some(agent) = members.iter().find(|id| pending.contains(id)) {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("a{agent} has unsettled native descendants"),
            ));
        }
    }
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
            // A reserved switch still needs its source before it has a linked Stop.
            switch::require_no_active_checkout_switch(tx, *num)?;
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
            && let Some(blocker) = agent_custody::custody_blocker_tx(
                tx,
                *num,
                observers,
                workspace_cleanup_generation,
            )?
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

fn agent_delete_tree(agents: &[Agent]) -> Result<Vec<(i64, i64)>> {
    let mut tree = agents
        .iter()
        .map(|agent| Ok((parse_agent_id(&agent.id)?, agent.generation)))
        .collect::<Result<Vec<_>>>()?;
    tree.sort_unstable();
    Ok(tree)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AgentDeleteBinding {
    tree: Vec<(i64, i64)>,
    cleanup: cleanup::AgentDeleteCleanup,
}

type DeleteInspection = Change<(Option<AgentTreeResponse>, Vec<Agent>)>;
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
    /// Preflight only. The ordinary delete path owns reservation and any
    /// exact-ID settlement, including a pending receipt.
    pub fn inspect_provider_probe_delete(
        path: &std::path::Path,
        id: &str,
        agent: &str,
        now: i64,
    ) -> Result<Option<Vec<Agent>>> {
        let mut reader = Self::open_read_only(path)?;
        // Tree selection uses TEMP tables. Only this private connection may
        // write TEMP, and SQLITE_OPEN_READ_ONLY still protects the main DB.
        db!(reader.connection.pragma_update(None, "query_only", false));
        let tx = db!(reader.connection.transaction());
        let digest = canonical::digest(&agent_delete_payload(agent, None))?;
        let tree = match agent_delete_receipt_tx(&tx, id, &digest)? {
            Some(AgentDeleteReceipt::Refused(error)) => return Err(error),
            Some(_) => None,
            None => Some(preflight_agent_delete_tx(&tx, id, agent, None, now)?),
        };
        tx.rollback().map_err(sql_error!(@ "ROLLBACK"))?;
        Ok(tree)
    }

    /// Read and preflight a tree before the manager plans external cleanup.
    /// A retry can only settle from the original reservation. It never plans
    /// another cleanup, even when the retained evidence is incomplete.
    pub fn inspect_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        native_subtree_generation: Option<i64>,
        now: i64,
    ) -> Result<DeleteInspection> {
        self.inspect_or_finish_agent_delete(id, agent, native_subtree_generation, now, true)
    }

    /// Only inspection may return an unreserved tree for planning. Both the
    /// live finisher and exact-ID replay settle inside the same transaction.
    fn inspect_or_finish_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        native_subtree_generation: Option<i64>,
        now: i64,
        allow_inspection: bool,
    ) -> Result<DeleteInspection> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent, native_subtree_generation);
        let digest = canonical::digest(&payload)?;
        // Completed reads remain available even when writes are faulted.
        let preflight =
            match replay_cleanup_write(&self.connection, "owner", id, "agent.delete", &digest)? {
                Some(AgentDeleteReceipt::Completed(result)) => {
                    return Ok(Change::without_events((Some(result), Vec::new())));
                }
                Some(AgentDeleteReceipt::Refused(error)) => return Err(error),
                Some(AgentDeleteReceipt::Pending(_)) => false,
                None => allow_inspection,
            };
        self.ensure_writer_healthy()?;
        let outcome = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            match agent_delete_receipt_tx(&tx, id, &digest)? {
                Some(AgentDeleteReceipt::Pending(binding)) => {
                    let result = Self::finish_agent_delete_tx(
                        tx,
                        &self.write_faulted,
                        id,
                        agent,
                        &digest,
                        binding,
                        now,
                    )?;
                    return Ok(Change {
                        value: (Some(result.value), Vec::new()),
                        events: result.events,
                    });
                }
                Some(AgentDeleteReceipt::Completed(result)) => {
                    return Ok(Change::without_events((Some(result), Vec::new())));
                }
                Some(AgentDeleteReceipt::Refused(error)) => return Err(error),
                None if !preflight => return Err(cleanup::unproven_agent_delete()),
                None => {}
            }
            let current =
                preflight_agent_delete_tx(&tx, id, agent, native_subtree_generation, now)?;
            tx.rollback().map_err(sql_error!(@ "ROLLBACK"))?;
            Ok(Change::without_events((None, current)))
        })();
        self.fault_on_persistence_error(&outcome);
        if outcome.is_err() && !self.connection.is_autocommit() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent deletion rollback could not be verified",
            ));
        }
        outcome
    }

    /// Reserve the tree and admit its cleanup together. Before commit a
    /// crash leaves neither receipt, so the original ID can start over.
    /// After commit a retry must prove every effect from the frozen binding.
    pub fn reserve_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        native_subtree_generation: Option<i64>,
        expected: &[Agent],
        plan: &CleanupPlan,
        now: i64,
    ) -> Result<Option<AgentDeleteAttempt>> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent, native_subtree_generation);
        if let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? {
            return match result {
                AgentDeleteReceipt::Pending(_) => Err(Error::new(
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
        let outcome = self.reserve_agent_delete_inner(id, agent, expected, plan, now, &payload);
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
        plan: &CleanupPlan,
        now: i64,
        payload: &Value,
    ) -> Result<Option<AgentDeleteAttempt>> {
        let digest = canonical::digest(payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if let Some(receipt) = agent_delete_receipt_tx(&tx, id, &digest)? {
            return match receipt {
                AgentDeleteReceipt::Pending(_) => Err(Error::new(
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
        let tree = agent_delete_tree(expected)?;
        if tree.windows(2).any(|pair| pair[0].0 == pair[1].0)
            || tree != agent_delete_tree(&current)?
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Agent tree membership or generation changed since delete inspection",
            ));
        }
        prepare_delete_tree_tx(&tx, &members)?;
        tx.execute_batch("DELETE FROM deleted_agents; DELETE FROM deleted_commands;")
            .map_err(sql_error!())?;
        let binding = AgentDeleteBinding {
            tree,
            cleanup: cleanup::AgentDeleteCleanup::freeze(plan)?,
        };
        let result = encode_json(&agent_delete_pending_value(&binding))?;
        let request = binding.cleanup.into_request();
        let effect = WriteEffect {
            id,
            effect_id: request.as_ref().map_or(id, |r| r.id.as_str()),
            settled_at: None,
        };
        insert_effect_write_tx(&tx, effect, "owner", "agent.delete", &digest, &result, now)?;
        let attempt = if let Some(request) = request {
            request.validate()?;
            validate_external_call_id(&tx, &request.id, now)?;
            if write_exists(&tx, &request.id)? || command_binding(&tx, &request.id)?.is_some() {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "cleanup id is already in use",
                ));
            }
            Self::retain_cleanup_plan_tx(&tx, "owner", plan, None)?;
            let response = Self::admit_cleanup_apply_tx(
                &tx,
                "owner",
                &request,
                plan,
                None,
                now,
                cleanup::CleanupAdmission::Explicit,
            )?;
            Some((request, response))
        } else {
            None
        };
        commit_transaction(tx, &self.write_faulted)?;
        Ok(attempt.map(|(request, response)| {
            let paths = self.track_cleanup_attempt(plan, &response);
            (request, response, paths)
        }))
    }

    /// Finish a reserved delete after external cleanup. The retained write,
    /// generation snapshot, lifecycle guards and tree command preflight are
    /// all rechecked in the deletion transaction.
    pub fn finish_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        native_subtree_generation: Option<i64>,
        now: i64,
    ) -> Result<Change<AgentTreeResponse>> {
        let change =
            self.inspect_or_finish_agent_delete(id, agent, native_subtree_generation, now, false)?;
        Ok(Change {
            value: change.value.0.ok_or_else(cleanup::unproven_agent_delete)?,
            events: change.events,
        })
    }

    fn finish_agent_delete_tx(
        tx: Transaction<'_>,
        write_faulted: &WriterFault,
        id: &str,
        agent: &str,
        digest: &[u8],
        pending: Value,
        now: i64,
    ) -> Result<Change<AgentTreeResponse>> {
        // A legacy pending marker has no binding and cannot authorize deletion.
        let binding: AgentDeleteBinding = serde::Deserialize::deserialize(&pending)
            .map_err(|_| cleanup::unproven_agent_delete())?;
        binding.cleanup.require_settled(&tx)?;
        let root = parse_agent_id(agent)?;
        let (members, current) =
            current_agent_tree_tx(&tx, root, None, false).map_err(|error| match error.code {
                ErrorCode::NotFound | ErrorCode::Busy | ErrorCode::StaleGeneration => {
                    cleanup::unproven_agent_delete()
                }
                _ => error,
            })?;
        if binding.tree != agent_delete_tree(&current)? {
            return Err(cleanup::unproven_agent_delete());
        }
        let events = delete_tree_tx(&tx, &members, &current, now)?;
        let result = AgentTreeResponse {
            agent: agent.to_owned(),
            affected: members.len(),
            archived: None,
            deleted: true,
        };
        let changed = settle_agent_delete_write(
            &tx,
            AgentDeleteWriteResult {
                result_json: &encode_json(&result)?,
                id,
                digest,
                pending_json: &encode_json(&agent_delete_pending_value(&pending))?,
            },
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
                write_faulted.defer_recovery();
                return Err(sql_error!(error, "COMMIT").with_code(ErrorCode::Unknown));
            }
            return Err(delete_sql_error(error, sql_site!("COMMIT")));
        }
        Ok(Change {
            value: result,
            events,
        })
    }

    /// Retain a definite cleanup refusal while leaving the Agent tree intact.
    /// An unknown outcome deliberately leaves the reservation unsettled.
    pub fn fail_agent_delete(
        &mut self,
        id: &str,
        agent: &str,
        native_subtree_generation: Option<i64>,
        error: &Error,
    ) -> Result<()> {
        self.ensure_committed_reads()?;
        let payload = agent_delete_payload(agent, native_subtree_generation);
        let Some(result) = self.cleanup_replay("owner", id, "agent.delete", &payload)? else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Agent deletion has no cleanup reservation to fail",
            ));
        };
        match result {
            AgentDeleteReceipt::Pending(_) if error.code == ErrorCode::Unknown => return Ok(()),
            AgentDeleteReceipt::Pending(_) => {}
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
        let pending = match agent_delete_receipt_tx(&tx, id, &digest)? {
            Some(AgentDeleteReceipt::Pending(binding)) => binding,
            Some(AgentDeleteReceipt::Completed(_) | AgentDeleteReceipt::Refused(_)) => {
                return Ok(());
            }
            None => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Agent deletion has no cleanup reservation to fail",
                ));
            }
        };
        let root = parse_agent_id(agent)?;
        if load_agent_by_num(&tx, root)?.is_none() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Agent deletion is reserved but its Agent row is absent",
            ));
        }
        let changed = settle_agent_delete_write(
            &tx,
            AgentDeleteWriteResult {
                result_json: &encode_json(&agent_delete_error_value(error))?,
                id,
                digest: &digest,
                pending_json: &encode_json(&agent_delete_pending_value(&pending))?,
            },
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
            if let Some(result) = super::replay_cleanup_write(&tx, "owner", id, METHOD, &digest)? {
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
                db!(set_archived(&tx, archived, now, *num));
                if archived {
                    coordination::close_retired_workspace_resume_waits_tx(&tx, Some(*num), now)?;
                }
            }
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

/// The ended states in which a custody-held archived Agent stays visible
/// under the default archived exclusion. `agent.list` rows and counts and
/// the organization projection's members and totals all apply this list
/// with [`default_list_custody_agents`], so a row lists exactly where the
/// projection counts it.
pub(crate) const CUSTODY_VISIBLE_STATES: &str = "'stopped','failed','lost'";

/// Distinct Agent numbers holding unresolved custody for the default
/// `agent.list` exclusion (the same blockers as [`agent_custody::custody_blocker_tx`]
/// with observers disabled): an unexited owned process, an `unknown`
/// artifact, or an open non-daemon, non-observer source. Each leg seeks its
/// own table instead of scanning archived history per row, so the archived
/// branch and its counts stay bounded by live custody rather than by the
/// retained fleet size.
pub(crate) fn default_list_custody_agents(connection: &Connection) -> Result<Vec<i64>> {
    use std::collections::BTreeSet;
    let mut agents = BTreeSet::new();
    agents.extend(cleanup::pending_native_only_agents(connection)?);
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
             WHERE json_valid(body) AND json_extract(body,'$.state')='unknown' AND agent IS NOT NULL",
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
            OR EXISTS (SELECT 1 FROM switch_checkout_owners f
                       WHERE f.switch_command IN (p.id,p.parent_command))
         UNION ALL
         SELECT p.id FROM deleted_commands d CROSS JOIN commands c ON c.id=d.id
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

fn delete_tree_tx(
    tx: &Transaction<'_>,
    members: &[i64],
    current: &[Agent],
    now: i64,
) -> Result<Vec<Event>> {
    let ids = prepare_delete_tree_tx(tx, members)?;
    let events = capacity::deleted_account_releases_tx(tx, now)?;
    switch::release_deleted_checkout_owners_tx(tx, current)?;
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
    // Active cleanup attempts already block. Deleting the Agent supersedes
    // plan items that never acquired an attempt fence.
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
    for (table, column) in [("goals", "agent"), ("goal_markers", "agent")] {
        delete_db!(tx.execute(
            &format!("DELETE FROM {table} WHERE {column} IN (SELECT id FROM deleted_agents)"),
            []
        ));
    }
    delete_db!(attribution::delete_agent_tree_claims_tx(tx));
    delete_db!(capacity::delete_agent_tree_owned_exits_tx(tx));
    delete_db!(coordination::delete_agent_tree_notices(tx));
    delete_db!(coordination::delete_agent_tree_attention_wakes_tx(tx));
    cleanup::delete_agent_tree_artifacts_tx(tx, now)?;
    delete_db!(chat_organization::delete_agent_tree_chat_overlays_tx(tx));
    if !retention::restore_needs_refs(tx)? {
        delete_db!(work_truth::delete_agent_tree_git_checkpoints_tx(tx));
        delete_db!(tx.execute(
            "DELETE FROM git_checkpoint_restore_points WHERE agent IN (SELECT id FROM deleted_agents)",
            []
        ));
    }
    delete_db!(work_truth::delete_agent_tree_git_work_tasks_tx(tx));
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

impl Store {
    pub fn latest_quota_observation(
        &self,
        harness: &str,
        route_identity: &str,
        snapshot: &Value,
        now: i64,
    ) -> Result<Option<core::api::harness::QuotaObservation>> {
        self.ensure_committed_reads()?;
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
        let row = query
            .query_row(
                params![harness, route_identity, encode_json(snapshot)?, now],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(decode_quota_observation).transpose()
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

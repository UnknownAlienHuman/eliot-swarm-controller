//! Task transfer is one Store transaction and ordinary generation-bound SENDs.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    CommandCancelRequest, CommandCancelResponse, HandoffRequest, HandoffResponse, ReparentRequest,
    SendTransfer,
};

pub(super) mod brief;
pub(super) use brief::{last_turn_uncertain, last_unfinished_turn};

/// Committed when a generation's task inputs, claims, Goal and children move.
pub const AGENT_HANDED_OFF: &str = "agent.handed_off";

/// What the Router read from Git and the file system for one brief.
#[derive(Clone, Debug, Default)]
pub struct BriefFacts {
    pub original_task_missing: bool,
    pub task_sources_truncated: bool,
    pub git_summary: Option<String>,
    pub git: Option<String>,
    /// Exact original SEND bound to the task record read for this brief.
    pub task_command: Option<String>,
    pub task_ref: Option<String>,
    /// Where the task's own saved files can be read, shown with the task.
    pub task_note: Option<String>,
    pub saved_sources: Option<usize>,
    /// The task text from the Git record, used when the Store retains none.
    pub task_text: Option<String>,
    pub task_inputs: TaskInputs,
}

impl BriefFacts {
    pub fn applied_task_text(&self) -> Option<&str> {
        self.task_inputs
            .original
            .as_ref()
            .filter(|original| original.state == CommandState::Applied)
            .and(self.task_text.as_deref())
    }
}

/// Exact retained command provenance, independent of prior rendered briefs.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskInstruction {
    pub command_id: String,
    pub source: String,
    pub generation: i64,
    pub principal: String,
    pub verb: String,
    pub state: CommandState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_order: Option<(i64, i64)>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
}

impl TaskInstruction {
    pub fn from_command(command: &Command, text: String) -> Option<Self> {
        Some(Self {
            command_id: command.id.clone(),
            source: command.target.clone()?,
            generation: command.generation?,
            principal: command.principal.clone(),
            verb: command.verb.clone(),
            state: command.state,
            admission_order: None,
            text,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskInputs {
    pub original: Option<TaskInstruction>,
    pub corrections: Vec<TaskInstruction>,
    /// Known omissions by source generation, so recapture does not double-count.
    pub omitted: std::collections::BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub omitted_through: std::collections::BTreeMap<String, (i64, i64)>,
    /// Legacy lower bound without contributing source identities.
    #[serde(default)]
    pub compacted_omissions: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compacted: Option<CompactedTaskOmissions>,
    pub history_incomplete: bool,
    #[serde(default)]
    pub history_unresolved: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct CompactedTaskOmissions {
    pub through: (i64, i64),
    pub count: usize,
}

#[derive(Clone, Copy)]
pub struct TaskOmissionObservation {
    pub count: usize,
    pub through: (i64, i64),
}

/// Allow fixed H2 framing and Store facts even when all optional excerpts
/// have been reduced to completeness markers.
pub const MAX_HANDOFF_TASK_BYTES: usize = MAX_TEXT_BYTES - 32 * 1024;

/// Bound on following a chain of same-worktree handoffs.
const MAX_SUCCESSOR_CHAIN: usize = 64;
const METHOD: &str = "swarm.handoff";

#[derive(Debug)]
pub struct HandoffAdmission {
    pub value: HandoffResponse,
    pub events: Vec<Event>,
    pub is_new: bool,
}

impl Store {
    /// Render the same bounded brief for an interrupted generation's linked
    /// restart SEND. There is no transfer to another Agent.
    pub fn prepare_restart_brief(
        &self,
        source: &Agent,
        turn: Option<&str>,
        resume_id: &str,
        facts: &BriefFacts,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(sql_error!())?;
        let request = HandoffRequest {
            id: format!("{resume_id}/send"),
            from: source.id.clone(),
            from_generation: source.generation,
            to: source.id.clone(),
            to_generation: i64::MAX,
            task_command: facts.task_command.clone().unwrap_or_default(),
            commands: Vec::new(),
        };
        let task = (request.task_command.is_empty() && !facts.original_task_missing)
            .then(|| {
                tx.query_row(
                    "SELECT start_command_id FROM turns
                     WHERE agent=?1 AND generation=?2 AND turn_id=?3",
                    params![parse_agent_id(&source.id)?, source.generation, turn,],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map(|id| id.flatten())
                .map_err(sql_error!())
            })
            .transpose()?
            .flatten()
            .map(|id| load_command(&tx, &id))
            .transpose()?
            .flatten();
        let directive =
            core::format_restart_interrupted_turn_note_body(&source.id, source.generation, turn);
        Ok(brief::build(
            &tx,
            &request,
            task.as_ref(),
            policy,
            brief::BriefInput {
                saved_context: None,
                transferred: &[],
                facts: Some(facts),
                directive: Some(&directive),
                input_principal: None,
                restart: true,
                now,
            },
        )?
        .text)
    }

    pub fn continuation_stop_turn(
        &self,
        agent: &str,
        generation: i64,
        stop: &str,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        continuation_stop_turn_tx(&self.connection, agent, generation, stop)
    }

    pub fn handoff_history_unresolved(&self, agent: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        brief::has_unverified_instructions(&self.connection, agent)
    }

    /// An exact current successor may read an earlier Agent in its committed
    /// task-continuation lineage. Follow directed edges, not a shared root:
    /// the latter would also admit a sibling continuation. Every edge must
    /// stay within its immutable Agent Project scope; older brief-only
    /// assignment entries may still have a retained cross-Project edge.
    /// A manual handoff of selected inputs is not full-history inheritance.
    pub fn handoff_predecessor_generation(
        &self,
        successor: &str,
        successor_generation: i64,
        predecessor: &str,
    ) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        let successor_num = parse_agent_id(successor)?;
        let predecessor_num = parse_agent_id(predecessor)?;
        if successor_num == predecessor_num {
            return Ok(None);
        }
        let current = load_agent_by_num(&self.connection, successor_num)?.ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "successor Agent is no longer current",
            )
        })?;
        if current.generation != successor_generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "successor Agent generation is no longer current",
            ));
        }
        let handed_generation: Option<i64> = self
            .connection
            .query_row(
                "WITH RECURSIVE predecessors(agent, generation, lineage_agent, depth) AS (
                     SELECT source.agent, source.generation, source.lineage_agent, 1
                     FROM handoff_task_lineages source
                     JOIN handoff_task_lineages caller
                       ON caller.agent = ?1 AND caller.generation = ?2
                      AND caller.lineage_agent = source.lineage_agent
                     JOIN agents source_agent ON source_agent.id = source.agent
                     JOIN agents successor_agent ON successor_agent.id = source.successor_agent
                     WHERE source.successor_agent = ?1
                       AND COALESCE(source_agent.project_scope, source_agent.project)
                           = COALESCE(successor_agent.project_scope, successor_agent.project)
                     UNION ALL
                     SELECT source.agent, source.generation, source.lineage_agent,
                            predecessors.depth + 1
                     FROM handoff_task_lineages source
                     JOIN predecessors ON source.successor_agent = predecessors.agent
                       AND source.lineage_agent = predecessors.lineage_agent
                     JOIN agents source_agent ON source_agent.id = source.agent
                     JOIN agents successor_agent ON successor_agent.id = source.successor_agent
                     WHERE predecessors.depth < ?4
                       AND COALESCE(source_agent.project_scope, source_agent.project)
                           = COALESCE(successor_agent.project_scope, successor_agent.project)
                 )
                 SELECT generation FROM predecessors WHERE agent = ?3
                 ORDER BY depth LIMIT 1",
                params![
                    successor_num,
                    successor_generation,
                    predecessor_num,
                    MAX_SUCCESSOR_CHAIN as i64
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(handed_generation) = handed_generation else {
            return Ok(None);
        };
        // A predecessor cannot resume after transfer. If a repaired or
        // inconsistent row did advance, do not expose that later history.
        Ok(load_agent_by_num(&self.connection, predecessor_num)?
            .filter(|agent| agent.generation == handed_generation)
            .map(|_| handed_generation))
    }

    /// Router preflight permits retained retries during drain, before new admission.
    pub fn replay_handoff(
        &self,
        principal: &str,
        request: &HandoffRequest,
    ) -> Result<Option<HandoffResponse>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        let digest = canonical::digest(
            &serde_json::to_value(request)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff"))?,
        )?;
        let Some((p, method, binding)) = command_binding(&self.connection, &request.id)? else {
            if write_exists(&self.connection, &request.id)?
                || digest_id_bound(&self.connection, &request.id)?
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "handoff id used by another write",
                ));
            }
            if principal == "owner" || principal.starts_with("agent:") {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only Owner may hand off tasks",
            ));
        };
        if p != principal || method != METHOD || binding != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "handoff id has another binding",
            ));
        }
        let parent = load_command(&self.connection, &request.id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff parent missing"))?;
        let value = serde_json::from_value(
            parent
                .outcome
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff result missing"))?,
        )
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "handoff result malformed"))?;
        request.validate_response(&value)?;
        Ok(Some(value))
    }

    /// The caller's authority over this source, before any worktree read
    /// or record that the transfer would need.
    pub fn check_handoff_caller(&self, principal: &str, request: &HandoffRequest) -> Result<()> {
        self.ensure_committed_reads()?;
        let from = load_agent_by_num(&self.connection, parse_agent_id(&request.from)?)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
        if from.generation != request.from_generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "handoff generation moved",
            ));
        }
        let input_principal = if principal == "owner" {
            None
        } else {
            let caller = hierarchy::parse_caller(&self.connection, principal)?;
            hierarchy::caller_may_command(&self.connection, &caller, &from)?;
            Some(principal)
        };
        source_task(
            &self.connection,
            &from,
            &request.task_command,
            input_principal,
        )
        .map(|_| ())
    }

    pub fn handoff(
        &mut self,
        principal: &str,
        request: &HandoffRequest,
        policy: &core::SecretPolicy,
        owner_process: Option<&OwnerProcess>,
        facts: &BriefFacts,
        now: i64,
    ) -> Result<HandoffAdmission> {
        self.ensure_writer_healthy()?;
        let result = self.handoff_inner(principal, request, policy, owner_process, facts, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn handoff_inner(
        &mut self,
        principal: &str,
        request: &HandoffRequest,
        policy: &core::SecretPolicy,
        owner_process: Option<&OwnerProcess>,
        facts: &BriefFacts,
        now: i64,
    ) -> Result<HandoffAdmission> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut change = handoff_tx(
            &tx,
            principal,
            request,
            policy,
            now,
            self.hierarchy_limits,
            HandoffInput::Brief { facts },
        )?;
        annotate_owner_events(&tx, &mut change.events, owner_process)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(change)
    }

    /// Owner withdrawal of one undispatched handoff input, never a native cancel.
    pub fn cancel_handoff_input(
        &mut self,
        principal: &str,
        request: &CommandCancelRequest,
        now: i64,
    ) -> Result<Change<CommandCancelResponse>> {
        self.ensure_writer_healthy()?;
        let result = self.cancel_handoff_input_inner(principal, request, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn cancel_handoff_input_inner(
        &mut self,
        principal: &str,
        request: &CommandCancelRequest,
        now: i64,
    ) -> Result<Change<CommandCancelResponse>> {
        request.validate()?;
        let digest = canonical::digest(&json!({"command_id":request.command_id}))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if command_binding(&tx, &request.id)?.is_some() || digest_id_bound(&tx, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "cancel id used by another mutation",
            ));
        }
        if let Some((p, m, d, result)) = write_binding(&tx, &request.id)? {
            if p != principal || m != "command.cancel" || d != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "cancel id has another binding",
                ));
            }
            let value = serde_json::from_value(decode_json(&result)?)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cancel result"))?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        validate_id_age(&request.id, now)?;
        let record = load_command_record(&tx, &request.command_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "input missing"))?;
        let eligible:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM commands c JOIN commands p ON p.id=c.parent_command WHERE c.id=?1 AND c.link_kind='handoff' AND p.method='swarm.handoff')",[&request.command_id],|row|row.get(0)).map_err(sql_error!())?;
        let selector_eligible: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM commands c JOIN commands p ON p.id=c.parent_command WHERE c.id=?1 AND c.link_kind='selector' AND p.selector IS NOT NULL)",[&request.command_id],|row|row.get(0)).map_err(sql_error!())?;
        let reason = if principal == "owner" {
            if !eligible {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "command.cancel supports only handoff SEND children; launch/resume inputs and ordinary commands cannot be withdrawn",
                ));
            }
            if record.command.verb != "send"
                || !matches!(record.state, CommandState::Accepted | CommandState::Queued)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "cancel requires an undispatched handoff SEND",
                ));
            }
            "owner_handoff_no_effect"
        } else {
            // A manager may cancel a send it issued itself while still
            // accepted/queued, before dispatch. The target must be in the
            // caller's controlled scope; dispatched work is never withdrawn.
            let caller = hierarchy::parse_caller(&tx, principal)?;
            let caller_num = match &caller {
                hierarchy::Caller::Agent { num, .. } => *num,
                _ => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "only Owner may withdraw a handoff input",
                    ));
                }
            };
            let caller_agent = load_agent_by_num(&tx, caller_num)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "caller generation is no longer current",
                )
            })?;
            observer::require_controlled(&caller_agent)?;
            if record.command.principal != principal {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "only the send issuer may cancel its queued input",
                ));
            }
            let target_num = record
                .target
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "input target missing"))?;
            let target_agent = load_agent_by_num(&tx, target_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "cancel target is no longer retained")
            })?;
            observer::require_controlled(&target_agent)?;
            hierarchy::caller_may_command(&tx, &caller, &target_agent)?;
            let ordinary: bool = tx
                .query_row(
                    "SELECT parent_command IS NULL AND link_kind IS NULL FROM commands WHERE id=?1",
                    [&request.command_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if selector_eligible {
                let parent_principal: String = tx
                    .query_row(
                        "SELECT p.principal FROM commands c JOIN commands p ON p.id=c.parent_command WHERE c.id=?1",
                        [&request.command_id],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?;
                if parent_principal != principal {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "only the send issuer may cancel its queued input",
                    ));
                }
            }
            if !eligible && !ordinary && !selector_eligible {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "command.cancel supports only own handoff SEND children, own ordinary SENDs and own selector SEND children; launch/resume inputs cannot be withdrawn",
                ));
            }
            if record.command.verb != "send"
                || !matches!(record.state, CommandState::Accepted | CommandState::Queued)
                || record.command.turn_id.is_some()
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "cancel requires an undispatched SEND",
                ));
            }
            "manager_cancel_no_effect"
        };
        let mut events = Vec::new();
        cancel_pending_command_tx(
            &tx,
            record
                .target
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "input target missing"))?,
            record.command.generation.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "input generation missing")
            })?,
            &request.command_id,
            reason,
            now,
            &mut events,
        )?;
        let value = CommandCancelResponse {
            command_id: request.command_id.clone(),
            state: CommandState::Cancelled,
        };
        coordination::retain_write_tx(
            &tx,
            &request.id,
            principal,
            "command.cancel",
            &digest,
            &serde_json::to_value(&value)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode cancel"))?,
            now,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change { value, events })
    }
}

pub(super) fn continuation_stop_turn_tx(
    tx: &Connection,
    agent: &str,
    generation: i64,
    stop: &str,
) -> Result<String> {
    let record = load_command_record(tx, stop)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "continuation Stop is not retained"))?;
    let command = record.command;
    if command.verb == "stop"
        && command.principal == "owner"
        && command.state == CommandState::Applied
        && command.target.as_deref() == Some(agent)
        && command.generation == Some(generation)
        && command.outcome.as_ref().is_some_and(|outcome| {
            outcome["process_custody_exit_proven"] == true
                && outcome["native_source_drain_proven"] == true
        })
        && let Some(turn) = record.expected_turn_id
    {
        if command
            .args
            .get(core::UPDATE_STOP_PREPARATION_ARG)
            .is_some()
            && tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM commands newer, commands original
                 WHERE original.id=?1 AND newer.target=original.target
                   AND newer.generation=original.generation
                   AND newer.verb='stop' AND newer.principal='owner'
                   AND newer.state NOT IN ('rejected','cancelled','failed')
                   AND newer.rowid>original.rowid)",
                    [stop],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "a later Owner Stop superseded the update continuation",
            ));
        }
        return Ok(turn);
    }
    Err(Error::new(
        ErrorCode::NotAllowed,
        "continuation requires an applied exact-turn Owner Stop with proven custody exit",
    ))
}

/// Validate the retained source work before allocation and again in the transfer.
pub(super) fn source_inputs(
    connection: &Connection,
    from: &Agent,
    task_command: &str,
    commands: &[String],
    principal: Option<&str>,
    policy: &core::SecretPolicy,
) -> Result<(Option<Command>, Vec<Command>)> {
    let task = continuation_task(connection, from, task_command, principal)?;
    let transfer_commands =
        switch_transfer_commands(connection, from, commands, from.is_terminal())?;
    let originals = source_sends(
        connection,
        from,
        &transfer_commands,
        principal,
        policy,
        from.is_terminal(),
    )?;
    Ok((task, originals))
}

/// Preserve the caller's explicit order, then append every other SEND this
/// source can safely transfer in Store order.
pub(super) fn switch_transfer_commands(
    connection: &Connection,
    from: &Agent,
    commands: &[String],
    stopped_source: bool,
) -> Result<Vec<String>> {
    const SCAN_LIMIT: usize = 256;
    if commands.len() > core::api::MAX_HANDOFF_SENDS {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            "switch has more transferable SENDs than one handoff can carry; settle some before switching",
        ));
    }
    for id in commands {
        if is_brief_tx(connection, id)? {
            return Err(Error::new(
                ErrorCode::BadState,
                format!("handoff brief {id} is context, not a transferable task SEND"),
            ));
        }
    }
    let mut transfer_commands = commands.to_vec();

    let mut statement = connection
        .prepare(
            "SELECT id FROM commands INDEXED BY commands_target
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND state IN ('accepted','queued','cancelled','rejected')
             ORDER BY created_at, rowid LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![
                parse_agent_id(&from.id)?,
                from.generation,
                (SCAN_LIMIT + 1) as i64
            ],
            |row| row.get::<_, String>(0),
        )
        .map_err(sql_error!())?;
    for (index, row) in rows.enumerate() {
        if index == SCAN_LIMIT {
            return Err(Error::new(
                ErrorCode::FanoutLimit,
                "switch SEND inventory exceeds its safe scan bound; settle older SENDs before switching",
            ));
        }
        let id = row.map_err(sql_error!())?;
        if is_brief_tx(connection, &id)? {
            continue;
        }
        let record = load_command_record(connection, &id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "switch SEND disappeared"))?;
        if transferable_send(&record, stopped_source) && !transfer_commands.contains(&id) {
            if transfer_commands.len() == core::api::MAX_HANDOFF_SENDS {
                return Err(Error::new(
                    ErrorCode::FanoutLimit,
                    "switch has more transferable SENDs than one handoff can carry; settle some before switching",
                ));
            }
            transfer_commands.push(id);
        }
    }
    Ok(transfer_commands)
}

pub(super) fn source_task(
    connection: &Connection,
    from: &Agent,
    task_command: &str,
    principal: Option<&str>,
) -> Result<Option<Command>> {
    let binding =
        crate::Store::work_task_binding(connection, &from.id, from.generation, task_command)?;
    let Some(task) = load_command(connection, task_command)? else {
        if let Some((_, issuer)) = binding {
            if principal.is_some_and(|principal| issuer.as_deref() != Some(principal)) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "handoff transfers only SENDs issued by the caller",
                ));
            }
            return Ok(None);
        }
        return Err(Error::new(
            ErrorCode::NotFound,
            format!("original task SEND {task_command} is not retained"),
        ));
    };
    if task.verb != "send"
        || (task.target.as_deref() != Some(&from.id) || task.generation != Some(from.generation))
            && binding.is_none()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "original task {task_command} must be a SEND on {} generation {}",
                from.id, from.generation
            ),
        ));
    }
    if principal.is_some_and(|principal| task.principal != principal) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "handoff transfers only SENDs issued by the caller",
        ));
    }
    Ok(Some(task))
}

/// Resolve the selected original SEND, including a pruned command with a Git record.
fn continuation_task(
    connection: &Connection,
    from: &Agent,
    task_command: &str,
    principal: Option<&str>,
) -> Result<Option<Command>> {
    let selected = if task_command.is_empty() {
        crate::Store::selected_work_task_command(connection, &from.id, from.generation)?
    } else {
        Some(task_command.to_owned())
    };
    if let Some(id) = selected.filter(|id| !id.is_empty()) {
        if let Some((_, issuer)) =
            crate::Store::work_task_binding(connection, &from.id, from.generation, &id)?
        {
            if principal.is_some_and(|principal| issuer.as_deref() != Some(principal)) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "handoff transfers only SENDs issued by the caller",
                ));
            }
            return Ok(None);
        }
        if let Some(task) = load_command(connection, &id)? {
            if task.target.as_deref() != Some(&from.id)
                || !matches!(task.verb.as_str(), "send" | "launch")
                || task.args.get("text").and_then(Value::as_str).is_none()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("task {id} is not an instruction to {}", from.id),
                ));
            }
            if principal.is_some_and(|principal| task.principal != principal) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "handoff transfers only SENDs issued by the caller",
                ));
            }
            return Ok(Some(task));
        }
    }
    let id: Option<String> = connection
        .query_row(
            "SELECT id FROM commands INDEXED BY commands_target
             WHERE target = ?1 AND verb IN ('send', 'launch')
               AND principal NOT LIKE 'swarm_note:%'
               AND (?2 IS NULL OR principal = ?2)
               AND json_type(args, '$.text') = 'text'
             ORDER BY (link_kind IS 'handoff' AND ordinal = 0), state = 'rejected',
                      created_at, rowid
             LIMIT 1",
            params![parse_agent_id(&from.id)?, principal],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    id.map(|id| load_command(connection, &id))
        .transpose()
        .map(Option::flatten)
}

fn source_sends(
    connection: &Connection,
    from: &Agent,
    commands: &[String],
    principal: Option<&str>,
    policy: &core::SecretPolicy,
    stopped_source: bool,
) -> Result<Vec<Command>> {
    let mut originals = Vec::new();
    for id in commands {
        let record = load_command_record(connection, id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("selected SEND {id} is not retained"),
            )
        })?;
        let c = &record.command;
        if c.target.as_deref() != Some(&from.id)
            || c.generation != Some(from.generation)
            || !transferable_send(&record, stopped_source)
        {
            let required = if stopped_source {
                "a plain SEND stopped or fenced before dispatch"
            } else {
                "an undispatched plain SEND"
            };
            return Err(Error::new(
                ErrorCode::BadState,
                format!(
                    "selected command {id} must be {required} on {} generation {}",
                    from.id, from.generation
                ),
            ));
        }
        if principal.is_some_and(|principal| c.principal != principal) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "handoff transfers only SENDs issued by the caller",
            ));
        }
        if input_before_owner_rules(c).is_some_and(|text| policy.contains_text(text)) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "successor input contains a known secret",
            ));
        }
        originals.push(record.command);
    }
    Ok(originals)
}

/// A plain SEND that never reached the native session. From a stopped or lost
/// source this also covers input the generation's end cancelled without effect.
pub(super) fn transferable_send(record: &CommandRecord, stopped_source: bool) -> bool {
    let c = &record.command;
    let pending = matches!(c.state, CommandState::Accepted | CommandState::Queued);
    // A provider hold refused this input at dispatch, before any native effect.
    let held = c.state == CommandState::Rejected
        && c.outcome.as_ref().is_some_and(|outcome| {
            outcome.get("successor").is_none()
                && outcome["reason"] == "provider_held"
                && outcome["where"] == "router.dispatch.preflight"
        });
    let undelivered = pending
        || held
        || (stopped_source
            && c.outcome.as_ref().is_some_and(|outcome| {
                outcome.get("successor").is_none()
                    && match c.state {
                        CommandState::Cancelled => {
                            outcome["reason"] == "generation_stopped"
                                || outcome["reason"] == "generation_lost"
                        }
                        CommandState::Rejected => {
                            outcome["reason"] == "transfer_in_progress"
                                && outcome["where"] == "router.dispatch.preflight"
                        }
                        _ => false,
                    }
            }));
    c.verb == "send"
        && undelivered
        && c.turn_id.is_none()
        && record.expected_turn_id.is_none()
        && c.request_id.is_none()
        && !c.probe
        && c.selector.is_none()
        && c.args.as_object().is_some_and(|args| {
            args.keys()
                .all(|key| key == "text" || key == SEND_SOURCE_BASE_BYTES_ARG)
        })
        && input_before_owner_rules(c).is_some()
}

#[derive(Clone, Copy)]
pub(super) enum HandoffInput<'a> {
    /// Context for an existing destination, which waits for its own input.
    Brief { facts: &'a BriefFacts },
    /// Exact payload sized before dispatching the source stop.
    Switch(&'a crate::switch::PreparedSwitchBrief),
    /// The project transfer has proved source custody and performed the team edits.
    ProjectTransfer { saved_context: Option<&'a str> },
}

/// Shared transfer transaction. Caller commits, or rolls back the entire transfer.
pub(super) fn handoff_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &HandoffRequest,
    policy: &core::SecretPolicy,
    now: i64,
    limits: core::api::HierarchyLimits,
    input: HandoffInput<'_>,
) -> Result<HandoffAdmission> {
    let project_transfer = matches!(input, HandoffInput::ProjectTransfer { .. });
    let from_switch = matches!(input, HandoffInput::Switch(_));
    let enters_assignment = matches!(input, HandoffInput::Switch(plan) if plan.enters_assignment);
    if (!project_transfer && !from_switch) || !request.task_command.is_empty() {
        request.validate()?;
    }
    // Owner hands off anywhere with claims, Goal and children. A manager may
    // hand off only between two workers in its own controlled scope, never
    // itself, transferring only task inputs it issued itself. Agent handoffs
    // never move children, claims or Goals; moving children stays Owner-only.
    let manager_caller = if principal == "owner" {
        None
    } else {
        let caller = hierarchy::parse_caller(tx, principal)?;
        match &caller {
            hierarchy::Caller::Owner => None,
            hierarchy::Caller::Agent { num, .. } => {
                let caller_agent = load_agent_by_num(tx, *num)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleGeneration,
                        "caller generation is no longer current",
                    )
                })?;
                observer::require_controlled(&caller_agent)?;
                Some(caller)
            }
        }
    };
    let mut payload = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff"))?;
    if project_transfer
        && request.task_command.is_empty()
        && let Some(args) = payload.as_object_mut()
    {
        args.remove("task_command");
    }
    let digest = canonical::digest(&payload)?;
    // Resolve the immutable operation binding before all mutable Agent/history gates.
    if let Some((old_principal, method, old_digest)) = command_binding(tx, &request.id)? {
        if old_principal != principal || method != METHOD || old_digest != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "handoff id has another binding",
            ));
        }
        let parent = load_command(tx, &request.id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff parent missing"))?;
        let value: HandoffResponse = serde_json::from_value(
            parent
                .outcome
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff result missing"))?,
        )
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "handoff result malformed"))?;
        request.validate_response(&value)?;
        return Ok(HandoffAdmission {
            value,
            events: Vec::new(),
            is_new: false,
        });
    }
    if write_exists(tx, &request.id)? || digest_id_bound(tx, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "handoff id is used by another write",
        ));
    }
    validate_id_age(&request.id, now)?;
    if request.commands.len() as i64 > limits.max_selector_targets {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            "handoff selection exceeds configured bound",
        ));
    }
    let from = load_agent_by_num(tx, parse_agent_id(&request.from)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
    let to = load_agent_by_num(tx, parse_agent_id(&request.to)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "destination Agent missing"))?;
    if from.generation != request.from_generation || to.generation != request.to_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "handoff generation moved",
        ));
    }
    if enters_assignment {
        if principal != "owner"
            || !from.chat
            || !from.project_scope().is_empty()
            || to.project_scope().is_empty()
            || to.parent.is_none()
            || !request.commands.is_empty()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project continuation carries only an Owner-authorized brief",
            ));
        }
    } else if from.project_scope() != to.project_scope() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "handoff must stay in one project",
        ));
    }
    if let Some(hierarchy::Caller::Agent { id: caller_id, .. }) = &manager_caller
        && (request.from == *caller_id || request.to == *caller_id)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "handoff endpoints must be workers, not the caller",
        ));
    }
    if let Some(caller) = &manager_caller {
        hierarchy::caller_may_command(tx, caller, &from)?;
        hierarchy::caller_may_command(tx, caller, &to)?;
    }
    project_transfer::require_no_intent(tx, &from.project)?;
    project_transfer::require_no_intent(tx, &to.project)?;
    if project_transfer && from.is_terminal() {
        require_settled_input(tx, &from, parse_agent_id(&from.id)?)?;
    } else if from_switch {
        transfer_source_ready(tx, &from)?;
    } else {
        quiescent(tx, &from, false)?;
    }
    quiescent(tx, &to, true)?;
    let input_principal = manager_caller.as_ref().map(|_| principal);
    let binding = match input {
        HandoffInput::Brief { facts } => {
            facts.task_command.as_deref().zip(facts.task_ref.as_deref())
        }
        HandoffInput::Switch(plan) => plan
            .binding
            .as_ref()
            .map(|(command, reference)| (command.as_str(), reference.as_str())),
        HandoffInput::ProjectTransfer { .. } => None,
    };
    if let Some((command, reference)) = binding {
        let selected = Store::selected_work_task_command(tx, &from.id, from.generation)?;
        let bound = Store::work_task_binding(tx, &from.id, from.generation, command)?;
        if selected.as_deref() != Some(command)
            || bound.as_ref().map(|(reference, _)| reference.as_str()) != Some(reference)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "the source Git task binding changed after handoff preparation",
            ));
        }
    }
    let task = if from_switch || (project_transfer && request.task_command.is_empty()) {
        None
    } else {
        source_task(tx, &from, &request.task_command, input_principal)?
    };
    let originals = source_sends(
        tx,
        &from,
        &request.commands,
        input_principal,
        policy,
        project_transfer || (from_switch && from.is_terminal()),
    )?;
    let built = match input {
        HandoffInput::Brief { facts, .. } => brief::build(
            tx,
            request,
            task.as_ref(),
            policy,
            brief::BriefInput {
                saved_context: None,
                transferred: &originals,
                facts: Some(facts),
                directive: None,
                input_principal,
                restart: false,
                now,
            },
        )?,
        HandoffInput::Switch(plan) => {
            if policy.contains_text(&plan.brief.text) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "the frozen handoff input contains a known secret",
                ));
            }
            plan.brief.clone()
        }
        HandoffInput::ProjectTransfer { saved_context } => brief::build(
            tx,
            request,
            task.as_ref(),
            policy,
            brief::BriefInput {
                saved_context,
                transferred: &originals,
                facts: None,
                directive: None,
                input_principal,
                restart: false,
                now,
            },
        )?,
    };
    let mut events = Vec::new();
    // Agent authority never widens: an Agent handoff transfers only task
    // inputs the caller issued itself. Claims, Goals and children stay put;
    // moving children stays Owner-only.
    let (claims, claim_conflicts, conflicts_truncated, reparented) =
        if project_transfer || enters_assignment || manager_caller.is_some() {
            (Vec::new(), Vec::new(), false, Vec::new())
        } else {
            let (claims, claim_conflicts, conflicts_truncated) =
                attribution::transfer_claims_tx(tx, &from, &to, policy, now, &mut events)?;
            let moved = reparent::reparent_tx(
                tx,
                &ReparentRequest {
                    id: request.id.clone(),
                    agent: None,
                    children_of: Some(from.id.clone()),
                    expected_generation: from.generation,
                    parent: to.id.clone(),
                    parent_generation: to.generation,
                },
                limits,
                now,
                true,
            )?;
            events.extend(moved.events);
            (
                claims,
                claim_conflicts,
                conflicts_truncated,
                moved.value.moved,
            )
        };
    let brief_command = Ulid::generate().to_string();
    let transfers: Vec<SendTransfer> = originals
        .iter()
        .map(|c| SendTransfer {
            original: c.id.clone(),
            successor: Ulid::generate().to_string(),
        })
        .collect();
    let children = std::iter::once(brief_command.clone())
        .chain(transfers.iter().map(|t| t.successor.clone()))
        .collect::<Vec<_>>();
    let value = HandoffResponse {
        id: request.id.clone(),
        from: from.id.clone(),
        from_generation: from.generation,
        to: to.id.clone(),
        to_generation: to.generation,
        brief_command: brief_command.clone(),
        children: children.clone(),
        transfers: transfers.clone(),
        claims,
        claim_conflicts,
        conflicts_truncated,
        goal_revision: None,
        reparented,
        brief_truncated: built.truncated,
        brief_omitted_instructions: built.omitted_instructions,
        brief_history_incomplete: built.history_incomplete,
        brief_saved_sources: built.saved_sources,
        brief_state: CommandState::Accepted,
        successor_gate: "queued_until_brief_applied".into(),
    };
    let outcome = serde_json::to_value(&value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode handoff result"))?;
    if encode_json(&outcome)?.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "handoff result exceeds retained command budget",
        ));
    }
    let mut parent = SubmitCommand::new(request.id.clone(), "handoff");
    parent.args = payload;
    events.push(admit_command(
        tx,
        &CommandInsert {
            method: METHOD,
            state: CommandState::Applied,
            outcome: Some(&outcome),
            ..CommandInsert::targetless_admitted(principal, &parent, &digest, now)
        },
        json!({"command_id":request.id,"verb":"handoff"}),
    )?);
    for (original, transfer) in originals.iter().zip(&transfers) {
        let mut outcome = if original.state.is_terminal() {
            original.outcome.clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "no-effect SEND outcome disappeared",
                )
            })?
        } else {
            cancel_pending_command_tx(
                tx,
                parse_agent_id(&from.id)?,
                from.generation,
                &original.id,
                "handoff_no_effect",
                now,
                &mut events,
            )?;
            json!({"reason": "handoff_no_effect"})
        };
        outcome["no_effect"] = json!(true);
        outcome["handoff"] = json!(request.id);
        outcome["successor"] = json!(transfer.successor);
        set_command_outcome(tx, &encode_json(&outcome)?, &original.id).map_err(sql_error!())?;
    }
    for (ordinal, id) in children.iter().enumerate() {
        let mut child = SubmitCommand::new(id.clone(), "send");
        child.target = Some(to.id.clone());
        child.expected_generation = Some(to.generation);
        let (child_principal, args) = if ordinal == 0 {
            (principal, json!({"text":built.text}))
        } else {
            let original = &originals[ordinal - 1];
            let text = input_before_owner_rules(original).ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "transferable SEND lost its original input",
                )
            })?;
            (original.principal.as_str(), json!({"text": text}))
        };
        child.args = args;
        let child_digest = admission::command_payload_digest(&child)?;
        admission::admit_send_member(
            tx,
            child_principal,
            &child,
            &child_digest,
            &to,
            now,
            &mut events,
        )?;
        link_handoff_child(tx, &request.id, ordinal as i64, id).map_err(sql_error!())?;
    }
    events.extend(super::restart_queue::retire_sealed(
        tx,
        parse_agent_id(&from.id)?,
        from.generation,
        None,
        "restart_agent_handed_off",
        now,
    )?);
    // The durable fact that this generation's work has moved. Automatic
    // handoff reads it so the same work is never moved twice.
    events.push(insert_daemon_event(
        tx,
        now,
        AGENT_HANDED_OFF,
        "handoff",
        Some(parse_agent_id(&from.id)?),
        Some(from.generation),
        json!({"handoff": request.id, "to": to.id, "to_generation": to.generation}),
    )?);
    if matches!(input, HandoffInput::Brief { .. }) {
        super::work_truth::inherit_work_task_tx(tx, &from, &to, &transfers, now)?;
    }
    super::result_page::record_handoff_origin_tx(tx, parse_agent_id(&to.id)?, to.generation)?;
    refresh_parent_tx(tx, &brief_command, now)?;
    let parent = load_command(tx, &request.id)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "handoff parent disappeared"))?;
    // A missing outcome must error like the replay siblings below, never
    // panic: json_set on a NULL outcome keeps it NULL, and this store runs
    // in the daemon process.
    let value = serde_json::from_value(
        parent
            .outcome
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "handoff result missing"))?,
    )
    .map_err(|_| Error::new(ErrorCode::Internal, "handoff result malformed"))?;
    request.validate_response(&value)?;
    Ok(HandoffAdmission {
        value,
        events,
        is_new: true,
    })
}

/// A continuation source is idle, or an ended session whose processes have
/// fully drained. Unknown outcomes of an ended generation cannot still land:
/// they stay recorded, are named in the brief and are never replayed.
pub(super) fn transfer_source_ready(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    observer::require_controlled(agent)?;
    if !agent.is_terminal() {
        return live_source_ready(tx, agent);
    }
    if let Some(blocker) = session_exit_blocker(tx, agent)? {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "Agent {} may still be writing to its worktree: {blocker}",
                agent.id
            ),
        ));
    }
    Ok(())
}

/// Only the running generation can still act on an uncertain command or
/// turn, so only that blocks a live source, and stopping it clears the block.
fn live_source_ready(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    require_idle(agent, false)?;
    let num = parse_agent_id(&agent.id)?;
    let open: Option<String> = tx
        .query_row(
            "SELECT verb || ' ' || id || ' (' || state || ')' FROM commands
             WHERE target = ?1 AND generation = ?2 AND state IN ('dispatched', 'unknown')
             UNION ALL
             SELECT 'turn ' || turn_id || ' (' || state || ')' FROM turns
             WHERE agent = ?1 AND generation = ?2 AND state IN ('running', 'unknown')
             LIMIT 1",
            params![num, agent.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some(open) = open {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "the running session of Agent {} may still apply {open}. Run `swarm stop {}`, then retry; the brief will name it",
                agent.id, agent.id
            ),
        ));
    }
    require_no_pending_request(tx, agent, num)
}

/// Last successor in the same-worktree handoff chain. A deleted terminal
/// successor remains recorded so the source cannot regain its generation.
pub(crate) fn current_successor(connection: &Connection, agent: i64) -> Result<Option<String>> {
    let mut statement = connection
        .prepare_cached("SELECT successor FROM agent_successors WHERE agent = ?1")
        .map_err(sql_error!())?;
    let (mut current, mut cursor) = (None, agent);
    for _ in 0..MAX_SUCCESSOR_CHAIN {
        let Some(next) = statement
            .query_row([cursor], |row| row.get::<_, i64>(0))
            .optional()
            .map_err(sql_error!())?
        else {
            break;
        };
        current = Some(next);
        cursor = next;
    }
    Ok(current.map(format_agent_id))
}

/// New input to a handed-off Agent is refused. Suggest the destination only
/// while it still exists; a deleted successor still fences the source.
pub(crate) fn require_not_handed_off(connection: &Connection, agent: i64) -> Result<()> {
    match current_successor(connection, agent)? {
        Some(successor) => {
            let detail = if load_agent_by_num(connection, parse_agent_id(&successor)?)?.is_some() {
                format!(
                    "Agent {} handed its work to {successor}; send to {successor} instead",
                    format_agent_id(agent)
                )
            } else {
                format!(
                    "Agent {} already handed off; its successor was deleted and this Agent cannot resume",
                    format_agent_id(agent)
                )
            };
            Err(Error::new(ErrorCode::HandedOff, detail))
        }
        None => Ok(()),
    }
}

/// What still prevents treating an ended generation's process tree as gone.
/// A lost state alone proves nothing: orphaned harness children can keep
/// writing until custody records the whole family's exit.
pub(super) fn session_exit_blocker(tx: &Connection, agent: &Agent) -> Result<Option<String>> {
    let num = parse_agent_id(&agent.id)?;
    if let Some(blocker) = agent_lifecycle::custody_blocker_tx(tx, num, false, None)? {
        return Ok(Some(blocker.detail));
    }
    if super::failed_custody::failed_generation_exit_basis_tx(tx, num, agent.generation)?.is_some()
    {
        return Ok(None);
    }
    let proof = capacity::owned_exit_proof_tx(tx, num, agent.generation)?;
    if proof.is_complete() {
        return Ok(None);
    }
    // A generation refused before any process started has nothing to drain.
    let started: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM processes WHERE owner = ?1)",
            [format!("agent:{}#{}", agent.id, agent.generation)],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !started {
        return Ok(None);
    }
    Ok(Some(
        proof
            .missing_reason()
            .unwrap_or("process exit is unproven")
            .to_owned(),
    ))
}

pub(super) fn quiescent(tx: &Transaction<'_>, agent: &Agent, destination: bool) -> Result<()> {
    observer::require_controlled(agent)?;
    let num = parse_agent_id(&agent.id)?;
    require_idle(agent, destination)?;
    require_settled_input(tx, agent, num)?;
    let open: Option<String> = tx
        .query_row(
            "SELECT id FROM commands WHERE target=?1 AND
              (state IN ('dispatched','unknown') OR (?2 AND state IN ('accepted','queued')))
             ORDER BY created_at,id LIMIT 1",
            params![num, destination],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some(command) = open {
        return Err(Error::new(
            ErrorCode::Busy,
            format!("Agent {} has unresolved command {command}", agent.id),
        ));
    }
    require_no_pending_request(tx, agent, num)
}

fn require_idle(agent: &Agent, destination: bool) -> Result<()> {
    if agent.state == AgentState::Idle && agent.active_turn.is_none() && agent.pending.is_empty() {
        return Ok(());
    }
    let remedy = if destination {
        String::new()
    } else {
        format!(". Run `swarm interrupt {}`, then retry", agent.id)
    };
    Err(Error::new(
        ErrorCode::Busy,
        format!(
            "handoff requires idle Agent {} generation {} with no active turn or pending request; its state is {}{remedy}",
            agent.id,
            agent.generation,
            agent_state_name(agent.state),
        ),
    ))
}

fn require_no_pending_request(tx: &Transaction<'_>, agent: &Agent, num: i64) -> Result<()> {
    let pending: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_requests WHERE agent=?1 AND state='pending')",
            [num],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if pending {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "Agent {} has an unresolved request blocking handoff",
                agent.id
            ),
        ));
    }
    Ok(())
}

fn require_settled_input(tx: &Transaction<'_>, agent: &Agent, num: i64) -> Result<()> {
    if has_unknown_gate(tx, num)? || !send_outcome_gate_open(tx, num, agent.generation)? {
        return Err(Error::new(
            ErrorCode::Busy,
            format!(
                "Agent {} generation {} has an unresolved outcome blocking handoff",
                agent.id, agent.generation
            ),
        ));
    }
    Ok(())
}

/// Only ordinal-zero SEND is the brief; links are the existing command representation.
pub(super) fn is_brief_tx(tx: &Connection, id: &str) -> Result<bool> {
    tx.query_row("SELECT EXISTS(SELECT 1 FROM commands c JOIN commands p ON p.id=c.parent_command
        WHERE c.id=?1 AND c.link_kind='handoff' AND c.ordinal=0 AND c.verb='send' AND p.method='swarm.handoff' AND p.verb='handoff')",[id],|row|row.get(0)).map_err(sql_error!())
}

/// Automatic native loss cannot discard withheld work. Explicit Owner cancellation
/// and generation/lifecycle actions keep their normal no-effect cancellation rules.
pub(super) fn held_successor_tx(tx: &Transaction<'_>, id: &str) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands c JOIN commands brief
        ON brief.parent_command=c.parent_command AND brief.link_kind='handoff' AND brief.ordinal=0
        WHERE c.id=?1 AND c.link_kind='handoff' AND c.ordinal>0 AND brief.state<>'applied')",
        [id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Keep only delivery readback mutable in the parent result. No new receipt table.
pub(super) fn refresh_parent_tx(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    if !is_brief_tx(tx, id)? {
        return Ok(());
    }
    let (parent, brief_state): (String, String) = tx
        .query_row(
            "SELECT parent_command,state FROM commands WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    let state: CommandState = parse_enum(&brief_state, "command state")?;
    let gate = match state {
        CommandState::Applied => "released",
        CommandState::Unknown => "queued_brief_unknown",
        CommandState::Failed | CommandState::Rejected | CommandState::Cancelled => {
            "queued_brief_failed"
        }
        _ => "queued_until_brief_applied",
    };
    refresh_handoff_parent(tx, &brief_state, gate, now, &parent).map_err(sql_error!())?;
    Ok(())
}

/// A failed or unknown brief holds successors, never cancels or replays them.
pub(super) fn gate_tx(
    tx: &Transaction<'_>,
    command: &CommandRecord,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<bool> {
    let link: Option<(String, i64)> = tx
        .query_row(
            "SELECT parent_command,ordinal FROM commands WHERE id=?1 AND link_kind='handoff'",
            [&command.command.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((parent, ordinal)) = link else {
        return Ok(false);
    };
    let brief_id: String = tx
        .query_row(
            "SELECT id FROM commands WHERE parent_command=?1 AND link_kind='handoff' AND ordinal=0",
            [&parent],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !is_brief_tx(tx, &brief_id)? {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "invalid handoff child set",
        ));
    }
    if ordinal == 0 {
        return Ok(false);
    }
    let ready: bool = tx
        .query_row(
            "SELECT state='applied' FROM commands WHERE id=?1",
            [&brief_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if ready {
        return Ok(false);
    }
    if command.state == CommandState::Accepted {
        update_command_state(
            tx,
            &command.command.id,
            CommandState::Queued,
            None,
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.queued",
            command.target,
            command.command.generation,
            &command.command.id,
            json!({"reason":"handoff_brief_not_applied","brief":brief_id}),
        )?);
    }
    Ok(true)
}

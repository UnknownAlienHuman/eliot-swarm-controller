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

/// Git state collected before the handoff transaction.
#[derive(Clone, Debug, Default)]
pub struct BriefFacts {
    pub git: String,
}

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
    pub fn task_card_message(&self, agent: &Agent) -> Result<Option<Command>> {
        source_task(&self.connection, agent, "", None)
    }

    /// Render the same bounded brief for an interrupted generation's linked
    /// restart SEND. There is no transfer to another Agent.
    pub fn prepare_restart_brief(
        &self,
        source: &Agent,
        turn: Option<&str>,
        facts: &BriefFacts,
        policy: &core::SecretPolicy,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(sql_error!())?;
        let agent_num = parse_agent_id(&source.id)?;
        let task = turn
            .map(|id| load_turn_record(&tx, agent_num, source.generation, id))
            .transpose()?
            .flatten()
            .and_then(|turn| turn.start_command_id)
            .map(|id| load_command(&tx, &id))
            .transpose()?
            .flatten();
        let directive =
            core::format_restart_interrupted_turn_note_body(&source.id, source.generation, turn);
        let (text, _) = brief::build(&tx, source, task.as_ref(), policy, Some(facts), &directive)?;
        Ok(core::swarm_note(&text, core::RESTART_PRINCIPAL))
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

    /// Resolve a predecessor only along the committed successor chain.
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
        self.connection.query_row(
            "WITH RECURSIVE chain(agent,generation,scope) AS (
                SELECT id,generation,coalesce(project_scope,project) FROM agents WHERE id=?1 AND generation=?2
                UNION
                SELECT a.id,a.generation,c.scope FROM chain c
                JOIN agent_successors s ON s.successor=c.agent
                JOIN agents a ON a.id=s.agent AND a.generation=s.generation
                WHERE coalesce(a.project_scope,a.project)=c.scope
            ) SELECT generation FROM chain WHERE agent=?3",
            params![successor_num,successor_generation,predecessor_num], |row|row.get(0)
        ).optional().map_err(sql_error!())
    }

    /// The caller's authority over this source, before any worktree read
    /// or record that the transfer would need.
    pub fn handoff_source(&self, principal: &str, request: &HandoffRequest) -> Result<Agent> {
        let from = self
            .get_agent(&request.from)?
            .filter(|a| a.generation == request.from_generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "handoff source generation moved",
                )
            })?;
        let caller = hierarchy::parse_caller(&self.connection, principal)?;
        hierarchy::caller_may_command(&self.connection, &caller, &from)?;
        Ok(from)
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
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let mut change = handoff_tx(
                tx,
                principal,
                request,
                policy,
                now,
                limits,
                HandoffInput::Brief { facts },
            )?;
            annotate_owner_events(tx, &mut change.events, owner_process)?;
            Ok(change)
        })
    }

    /// Owner withdrawal of one undispatched handoff input, never a native cancel.
    pub fn cancel_handoff_input(
        &mut self,
        principal: &str,
        request: &CommandCancelRequest,
        now: i64,
    ) -> Result<Change<CommandCancelResponse>> {
        request.validate()?;
        let digest = canonical::digest(&json!({"command_id":request.command_id}))?;
        self.task_write(|tx| {
            let method = "command.cancel";
            if let Some((caller, verb, payload, result)) = write_binding(tx, &request.id)? {
                if caller != principal
                    || verb != method
                    || payload != digest
                    || principal == "owner" && remote_receipt_on(tx, &request.id, method)?
                {
                    return Err(Error::new(ErrorCode::IdConflict, "cancel id already used"));
                }
                return decode_typed_json(&result).map(Change::without_events);
            }
            validate_id_age(&request.id, now)?;
            if command_binding(tx, &request.id)?.is_some() {
                return Err(Error::new(ErrorCode::IdConflict, "cancel id already used"));
            }
            let record = load_command_record(tx, &request.command_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "input missing"))?;
            let command = &record.command;
            let (Some(target), Some(generation)) = (record.target, command.generation) else {
                return Err(Error::new(ErrorCode::BadState, "input has no target"));
            };
            if command.verb != "send"
                || command.turn_id.is_some()
                || !matches!(record.state, CommandState::Accepted | CommandState::Queued)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "cancel requires an undispatched SEND",
                ));
            }
            let link = record.link_kind.as_deref();
            let reason = if principal == "owner" {
                if link != Some("handoff") {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "only a handoff SEND can be withdrawn",
                    ));
                }
                "owner_handoff_no_effect"
            } else {
                let caller = hierarchy::parse_caller(tx, principal)?;
                if command.principal != principal
                    || !matches!(link, None | Some("handoff" | "selector"))
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "a manager may cancel only its own queued SEND",
                    ));
                }
                let to = load_agent_by_num(tx, target)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "target is gone"))?;
                observer::require_controlled(&to)?;
                hierarchy::caller_may_command(tx, &caller, &to)?;
                "manager_cancel_no_effect"
            };
            let mut events = Vec::new();
            cancel_pending_command_tx(
                tx,
                target,
                generation,
                &command.id,
                reason,
                now,
                &mut events,
            )?;
            let value = CommandCancelResponse {
                command_id: command.id.clone(),
                state: CommandState::Cancelled,
            };
            coordination::retain_write_tx(
                tx,
                &request.id,
                principal,
                method,
                &digest,
                &json!(value),
                now,
            )?;
            Ok(Change { value, events })
        })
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

/// Preserve the caller's explicit order, then append every other SEND this
/// source can safely transfer in Store order.
pub(super) fn switch_transfer_commands(
    connection: &Connection,
    from: &Agent,
    commands: &[String],
    stopped_source: bool,
) -> Result<Vec<String>> {
    let mut selected = commands.to_vec();
    let mut query = db!(connection.prepare(
        "SELECT id FROM commands WHERE target=?1 AND generation=?2 AND verb='send'
         AND state IN ('accepted','queued','cancelled','rejected')
         AND NOT (link_kind IS 'handoff' AND ordinal IS 0)
         ORDER BY created_at,rowid"
    ));
    let ids = db!(
        query.query_map(params![parse_agent_id(&from.id)?, from.generation], |r| {
            r.get::<_, String>(0)
        })
    );
    for row in ids {
        let id = db!(row);
        if !selected.contains(&id)
            && let Some(record) = load_command_record(connection, &id)?
            && transferable_send(&record, stopped_source)
        {
            selected.push(id);
            if selected.len() > core::api::MAX_HANDOFF_SENDS {
                return Err(Error::new(
                    ErrorCode::FanoutLimit,
                    "settle waiting messages before switching",
                ));
            }
        }
    }
    Ok(selected)
}

fn source_task(
    connection: &Connection,
    from: &Agent,
    task_command: &str,
    principal: Option<&str>,
) -> Result<Option<Command>> {
    let mut task = load_command(connection, task_command)?;
    if task.is_none() && principal.is_none() {
        let num = parse_agent_id(&from.id)?;
        let id: Option<String> = db!(connection
            .query_row(
                "SELECT c.id FROM commands c JOIN agents a ON a.id=c.target
             WHERE c.target=?1 AND c.verb IN ('launch','send') AND c.state='applied'
               AND json_type(c.args,'$.text')='text' AND c.principal NOT LIKE 'swarm_note:%'
             ORDER BY (c.id IS a.first_owner_command) DESC, c.created_at DESC,c.rowid DESC LIMIT 1",
                [num],
                |row| row.get(0)
            )
            .optional());
        task = id
            .map(|id| load_command(connection, &id))
            .transpose()?
            .flatten();
    }
    if let Some(task) = &task {
        if !matches!(task.verb.as_str(), "send" | "launch")
            || task.target.as_deref() != Some(&from.id)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "selected message does not belong to the source Agent",
            ));
        }
        if principal
            .is_some_and(|p| task.principal != p || task.generation != Some(from.generation))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "a manager can transfer only its own inputs",
            ));
        }
    } else if principal.is_some() {
        return Err(Error::new(
            ErrorCode::NotFound,
            "selected message was not retained",
        ));
    }
    Ok(task)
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
            || is_brief_tx(connection, id)?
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
        if input_before_owner_rules(c).is_some_and(|text| policy.contains_native_secret(text)) {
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
    /// A stopped source switched to a new generation; only project entry differs.
    Switch {
        facts: &'a BriefFacts,
        enters_assignment: bool,
    },
    /// The project transfer has proved source custody and performed the team edits.
    ProjectTransfer {
        saved_context: Option<&'a str>,
        read_decisions: bool,
    },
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
    let enters_assignment = matches!(
        input,
        HandoffInput::Switch {
            enters_assignment: true,
            ..
        }
    );
    if matches!(input, HandoffInput::Brief { .. }) || !request.task_command.is_empty() {
        request.validate()?;
    }
    let manager_caller = if principal == "owner" {
        None
    } else {
        Some(hierarchy::parse_caller(tx, principal)?)
    };
    let mut parent = SubmitCommand::new(&request.id, "handoff");
    parent.args = json!(request);
    if let Some(old) = load_command(tx, &request.id)? {
        if old.principal != principal || old.method != METHOD || old.args != parent.args {
            return Err(Error::new(ErrorCode::IdConflict, "handoff id already used"));
        }
        let value = serde_json::from_value(old.outcome.unwrap_or_default())
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "missing handoff outcome"))?;
        return Ok(HandoffAdmission {
            value,
            events: vec![],
            is_new: false,
        });
    }
    if write_exists(tx, &request.id)? {
        return Err(Error::new(ErrorCode::IdConflict, "handoff id already used"));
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
    if from.is_terminal() {
        observer::require_controlled(&from)?;
    } else {
        quiescent(tx, &from, false)?;
    }
    quiescent(tx, &to, true)?;
    let input_principal = manager_caller.as_ref().map(|_| principal);
    let task = if project_transfer && request.task_command.is_empty() {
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
        from.is_terminal(),
    )?;
    let (text, brief_truncated) = match input {
        HandoffInput::ProjectTransfer {
            saved_context,
            read_decisions,
        } => {
            let mut text = policy
                .payload_text(saved_context.unwrap_or("Project handoff."))
                .to_owned();
            if read_decisions {
                text.push_str("\nFollow the registered project decisions.");
            }
            brief::build(tx, &from, task.as_ref(), policy, None, &text)?
        }
        HandoffInput::Brief { facts } | HandoffInput::Switch { facts, .. } => {
            let directive = if matches!(input, HandoffInput::Brief { .. }) {
                "Handoff context only. Wait for the next task input."
            } else {
                "Continue the task in this workspace. Check the current files before repeating work."
            };
            let context = (manager_caller.is_none() && !enters_assignment).then_some(facts);
            brief::build(tx, &from, task.as_ref(), policy, context, directive)?
        }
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
        brief_truncated,
        brief_state: CommandState::Accepted,
        successor_gate: "released".into(),
    };
    let outcome = json!(value);
    let digest = admission::command_payload_digest(&parent)?;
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
            (principal, json!({"text":text}))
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
    super::result_page::record_handoff_origin_tx(tx, parse_agent_id(&to.id)?, to.generation)?;
    Ok(HandoffAdmission {
        value,
        events,
        is_new: true,
    })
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
            let detail = if load_agent_record(connection, parse_agent_id(&successor)?)?.is_some() {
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

pub(super) fn quiescent(tx: &Transaction<'_>, agent: &Agent, destination: bool) -> Result<()> {
    observer::require_controlled(agent)?;
    let num = parse_agent_id(&agent.id)?;
    let busy = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND
          (state IN ('dispatched','unknown') OR (?2 AND state IN ('accepted','queued'))))
         OR EXISTS(SELECT 1 FROM pending_requests WHERE agent=?1 AND state='pending')",
        params![num, destination],
        |row| row.get::<_, bool>(0)
    ));
    if busy
        || agent.state != AgentState::Idle
        || agent.active_turn.is_some()
        || !agent.pending.is_empty()
    {
        return Err(Error::new(
            ErrorCode::Busy,
            format!("{} needs to be idle before handoff", agent.id),
        ));
    }
    Ok(())
}

/// Only ordinal-zero SEND is the brief; links are the existing command representation.
pub(super) fn is_brief_tx(tx: &Connection, id: &str) -> Result<bool> {
    Ok(load_command_row(tx, id)?.is_some_and(|row| is_brief(&row)))
}

pub(super) fn refresh_parent_tx(
    tx: &Transaction<'_>,
    brief: &CommandRecordRaw,
    now: i64,
) -> Result<()> {
    if is_brief(brief)
        && let Some(parent) = brief.parent_command.as_deref()
    {
        db!(refresh_handoff_parent(tx, &brief.state, now, parent));
    }
    Ok(())
}

fn is_brief(row: &CommandRecordRaw) -> bool {
    row.link_kind.as_deref() == Some("handoff") && row.ordinal == Some(0) && row.verb == "send"
}

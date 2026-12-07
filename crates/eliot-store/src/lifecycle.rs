use super::*;
use eliot_core::ErrorCode;
use eliot_core::{
    FailureOrigin,
    api::{
        ATTENTION_EVENT_KIND, AttentionEventBinding, MailDefinitionArgs, MailLimits,
        UserEventCommand, VarDefinitionArgs,
    },
    is_attachment_verb, is_start_verb,
};

pub enum UserEventDispatch {
    Applied(Vec<Event>),
    Rejected(Error),
}

/// A validated user-event effect waiting for its writes.
pub(crate) struct ReadyUserEvent {
    record: CommandRecord,
    kind: String,
    data: Value,
    attention: bool,
}

/// Validation outcome for a user-event effect. Rejected and Failed settle
/// without effect writes; Replay is already applied; Ready carries the
/// validated effect. Nothing here writes; persistence errors propagate.
pub(crate) enum PreparedUserEvent {
    Rejected(Error),
    Failed(Error),
    Replay,
    Ready(Box<ReadyUserEvent>),
}

/// Validate a user-event effect without writing: decode, gates, replay and
/// state checks. Reads only; the caller commits as documented per variant.
pub(crate) fn prepare_user_event_tx(
    tx: &Transaction<'_>,
    command_id: &str,
) -> Result<PreparedUserEvent> {
    let Some(record) = load_command_record(tx, command_id)? else {
        return Ok(PreparedUserEvent::Failed(Error::new(
            ErrorCode::NotFound,
            "user-event command was not found",
        )));
    };
    let (kind, data, attention) =
        match UserEventCommand::decode(&record.command.verb, record.command.args.clone()).and_then(
            |event| {
                let (kind, data) = event.event()?;
                Ok((
                    kind,
                    data,
                    matches!(event, UserEventCommand::AttentionEmit(_)),
                ))
            },
        ) {
            Ok(event) => event,
            Err(error) => return Ok(PreparedUserEvent::Rejected(error)),
        };
    match (attention, kind.as_str()) {
        // Retained public emits may predate the admission gate.
        (false, ATTENTION_EVENT_KIND) => {
            return Ok(PreparedUserEvent::Rejected(
                Error::new(
                    ErrorCode::Invalid,
                    "the reserved attention topic is never bound through emit",
                )
                .with_origin(
                    FailureOrigin::Swarm,
                    "user event gate: reserved attention topic through emit",
                ),
            ));
        }
        (true, kind) if kind != ATTENTION_EVENT_KIND => {
            return Ok(PreparedUserEvent::Failed(Error::new(
                ErrorCode::Invalid,
                "not an attention user-event command",
            )));
        }
        _ => {}
    }
    if record.target.is_some() || record.command.generation.is_some() {
        return Ok(PreparedUserEvent::Failed(Error::new(
            ErrorCode::Invalid,
            "user-event command must be targetless",
        )));
    }
    if applied_user_event_replay(&record, &kind) {
        return Ok(PreparedUserEvent::Replay);
    }
    if record.state != CommandState::Dispatched {
        return Ok(PreparedUserEvent::Failed(Error::new(
            ErrorCode::BadState,
            "user-event command is not dispatched",
        )));
    }
    Ok(PreparedUserEvent::Ready(Box::new(ReadyUserEvent {
        record,
        kind,
        data,
        attention,
    })))
}

/// Apply a validated user-event effect: bind, insert and settle Applied.
/// Runs inside the caller's transaction under its savepoint discipline.
pub(crate) fn apply_user_event_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    ready: ReadyUserEvent,
    redact: impl FnOnce(&mut Value),
    now: i64,
) -> Result<UserEventDispatch> {
    let ReadyUserEvent {
        record,
        kind,
        mut data,
        attention,
    } = ready;
    redact(&mut data);
    let (agent, generation) = if attention {
        let (agent, generation) = bind_attention_event_tx(tx, &mut data)?;
        (Some(agent), Some(generation))
    } else {
        (None, None)
    };
    let mut events = vec![insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(now, &kind, "user", agent, generation, data),
    )?];
    let outcome = json!({"kind": kind, "seq": events[0].seq});
    settle_applied_tx(tx, &record, command_id, outcome, now, &mut events)?;
    Ok(UserEventDispatch::Applied(events))
}
pub struct RuleCoordinationDispatch {
    pub events: Vec<Event>,
    pub mail_recipients: Vec<String>,
}

enum RuleCoordinationDefinition {
    Mail(MailDefinitionArgs),
    Variable(VarDefinitionArgs),
}

/// Validated coordination input captured from the dispatched command.
pub struct PreparedRuleCoordination<'a> {
    command: &'a Command,
    subject: &'static str,
    definition: RuleCoordinationDefinition,
}

impl<'a> PreparedRuleCoordination<'a> {
    /// Validate command shape before acquiring the Store writer.
    pub fn decode(command: &'a Command) -> Result<Self> {
        if command.target.is_some() || command.generation.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "coordination command must be targetless",
            ));
        }
        let (subject, definition) = match command.verb.as_str() {
            "mail.send" => {
                let definition: MailDefinitionArgs = serde_json::from_value(command.args.clone())
                    .map_err(|_| {
                    Error::new(ErrorCode::Invalid, "mail.send definition is malformed")
                })?;
                definition.validate()?;
                ("mail", RuleCoordinationDefinition::Mail(definition))
            }
            "var.set" => {
                let definition: VarDefinitionArgs = serde_json::from_value(command.args.clone())
                    .map_err(|_| {
                        Error::new(ErrorCode::Invalid, "var.set definition is malformed")
                    })?;
                definition.validate()?;
                ("variable", RuleCoordinationDefinition::Variable(definition))
            }
            _ => return Err(Error::new(ErrorCode::Invalid, "not a coordination command")),
        };
        Ok(Self {
            command,
            subject,
            definition,
        })
    }
}

impl Store {
    pub(super) fn settle_inner(
        &mut self,
        id: &str,
        state: CommandState,
        outcome: Option<Value>,
        now: i64,
        start_not_spawned: bool,
    ) -> Result<Change<Command>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let change = Self::settle_command_tx(&tx, id, state, outcome, now, start_not_spawned)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(change)
    }

    pub(super) fn settle_command_tx(
        tx: &Transaction<'_>,
        id: &str,
        state: CommandState,
        mut outcome: Option<Value>,
        now: i64,
        start_not_spawned: bool,
    ) -> Result<Change<Command>> {
        validate_settle_outcome(state, &outcome)?;
        let mut record = load_command_record(tx, id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("command {id} was not found"))
        })?;
        check_settle_verb_guards(tx, &record, state, &outcome, id)?;
        if record.command.verb == "inject" {
            let args = context::decode_inject_args(&record.command.args)?;
            if state == CommandState::Rejected
                && record.state == CommandState::Dispatched
                && args.point == InjectPoint::ActiveTurn
                && args.expires_at_ms.is_none_or(|expires| expires > now)
                && context::allows_next_input_fallback(tx, &record, &args)?
                && let Some(target) = record.target
                && let Some(agent) = load_agent_by_num(tx, target)?
                && Some(agent.generation) == record.command.generation
                && context::next_input_available(&agent)
            {
                let outcome = context::move_context_to_next_input(tx, id, now, outcome.as_ref())?;
                let event = insert_daemon_command_event(
                    tx,
                    now,
                    "context.moved",
                    Some(target),
                    Some(agent.generation),
                    id,
                    json!({"command_id": id, "outcome": outcome}),
                )?;
                let value = load_command(tx, id)?.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "moved context disappeared")
                })?;
                return Ok(Change {
                    value,
                    events: vec![event],
                });
            }
            let delivery = match state {
                CommandState::Applied => Some("delivered_in_turn"),
                CommandState::Rejected | CommandState::Failed | CommandState::Cancelled => {
                    Some("cancelled")
                }
                _ => None,
            };
            if let Some(delivery) = delivery {
                outcome.get_or_insert_with(|| json!({}))["delivery"] = json!(delivery);
            }
        }
        if let Some(command) = check_settle_idempotent(&record, state, outcome.as_ref())? {
            return Ok(Change {
                value: command,
                events: Vec::new(),
            });
        }
        if !core::command_transition_allowed(record.state, state) {
            return Err(Error::new(
                ErrorCode::BadState,
                "command state transition is not allowed for ordinary settlement",
            ));
        }
        if start_not_spawned {
            let agent_num = record
                .target
                .ok_or_else(|| Error::new(ErrorCode::BadState, "unspawned start has no Agent"))?;
            let generation = record.command.generation.ok_or_else(|| {
                Error::new(ErrorCode::BadState, "unspawned start has no generation")
            })?;
            let agent = load_agent_by_num(tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "unspawned Agent was not found"))?;
            let has_processes: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM processes WHERE owner=?1)",
                    [format!("agent:{}#{generation}", agent.id)],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if state != CommandState::Failed
                || record.state != CommandState::Dispatched
                || !is_start_verb(record.command.verb.as_str())
                || agent.generation != generation
                || agent.state != AgentState::Starting
                || has_processes
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "unspawned start proof does not match the current starting generation",
                ));
            }
            tx.execute(
                "UPDATE source_state SET state='closed', health='error', updated_at=?1
                WHERE agent=?2 AND generation=?3 AND source NOT IN ('git','workspace_process')",
                params![now, agent_num, generation],
            )
            .map_err(sql_error!())?;
            // This generation never owned a Job. In particular a conflicting
            // existing name must not authorize a later force-stop of its owner.
            tx.execute(
                "UPDATE agents SET custody_namespace=NULL WHERE id=?1 AND generation=?2",
                params![agent_num, generation],
            )
            .map_err(sql_error!())?;
            capacity::release_unstarted_tx(tx, agent_num, generation, id)?;
        }
        if state == CommandState::Applied
            && record.command.verb == "send"
            && record.command.turn_id.is_none()
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "send is applied only after exact turn association is committed",
            ));
        }
        if state == CommandState::Applied && is_turn_control(&record.command.verb) {
            validate_control_applied_outcome(&record.command, id, outcome.as_ref())?;
        }

        let target = record.target;
        let generation = record.command.generation;
        let initial_launch_never_dispatched = if record.command.verb == "launch"
            && generation == Some(0)
            && matches!(record.state, CommandState::Accepted | CommandState::Queued)
            && let Some(agent_num) = target
        {
            load_agent_by_num(tx, agent_num)?
                .is_some_and(|agent| agent.generation == 0 && agent.state == AgentState::Created)
        } else {
            false
        };
        update_command_state(tx, id, state, outcome.as_ref(), None, now)?;
        let mut events = Vec::new();
        let state_name = command_state_name(state);
        events.push(insert_daemon_command_event(
            tx,
            now,
            &format!("command.{state_name}"),
            target,
            generation,
            id,
            json!({"command_id": id, "state": state_name, "outcome": outcome}),
        )?);
        events.extend(super::native_session_failure::record_broken_session(
            tx,
            &record,
            state,
            outcome.as_ref(),
            now,
        )?);
        if state == CommandState::Rejected && record.command.method == "swarm.switch" {
            if super::switch::release_rejected_switch_fence_tx(tx, &record.command, now)? {
                events.push(insert_daemon_command_event(
                    tx, now, "switch.checkout_released", None, None, id,
                    json!({"command_id":id,"state":"rejected","reason":"Rejected switch reservation released."}),
                )?);
            }
            if let Some(event) = super::switch::rejected_switch_waiting_tx(
                tx,
                &record.command,
                outcome.as_ref(),
                now,
            )? {
                events.push(event);
            }
        }
        if state == CommandState::Applied
            && record.command.is_owner_interrupt()
            && outcome
                .as_ref()
                .is_some_and(|value| value["reason"] == "interrupted_by_owner")
            && let (Some(agent), Some(generation), Some(turn_id)) =
                (target, generation, record.command.turn_id.as_deref())
        {
            settle_owner_interrupted_turn_tx(
                tx,
                (agent, generation, turn_id),
                id,
                "interrupted_by_owner",
                now,
                &mut events,
            )?;
        }

        if state == CommandState::Applied {
            super::restart_queue::settle_applied_resume_tx(tx, &record, now, &mut events)?;
        }

        if record.command.verb == "send" && state != CommandState::Applied {
            context::settle_send_claims_tx(tx, &record, state, now, &mut events)?;
        }

        if is_attachment_verb(record.command.verb.as_str()) {
            observer::settle_failure(tx, &record.command, now, &mut events)?;
        }

        release_settle_capacity(
            tx,
            &record,
            state,
            id,
            initial_launch_never_dispatched,
            now,
            &mut events,
        )?;

        apply_settle_agent_transition(
            tx,
            &record,
            state,
            id,
            initial_launch_never_dispatched,
            None,
            now,
            &mut events,
        )?;
        if start_not_spawned && let (Some(agent), Some(generation)) = (target, generation) {
            events.extend(super::failed_custody::record_failed_exit(
                tx,
                agent,
                generation,
                super::failed_custody::NEVER_SPAWNED,
                "Start settled with exact daemon proof that no process spawned",
                now,
            )?);
        }

        record = load_command_record(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "settled command disappeared"))?;
        Ok(Change {
            value: record.command,
            events,
        })
    }

    /// Commit a notice for an ACL repair already performed by the daemon.
    /// The caller publishes the event while holding the writer guard.
    pub fn commit_acl_repair_notice(
        &mut self,
        notice: &core::api::NotifyDefinitionArgs,
        now: i64,
    ) -> Result<Event> {
        notice.validate()?;
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let event = insert_daemon_event(
                &tx,
                now,
                "x.user.notify",
                "daemon",
                None,
                None,
                json!({"title": notice.title, "message": notice.message}),
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(event)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit one daemon-observed diagnostic event with optional
    /// Agent/generation binding, in a single
    /// transaction. Kinds are closed: anything else rejects as invalid so no
    /// new surface can smuggle one in. A bound generation must equal the
    /// Agent's current generation; mismatched evidence rejects with
    /// `stale_generation` instead of committing under a dead binding.
    /// Returns the committed event for bus publication.
    pub fn commit_observe_event(
        &mut self,
        agent: Option<&str>,
        generation: Option<i64>,
        kind: &str,
        data: Value,
        now: i64,
    ) -> Result<Event> {
        if !matches!(
            kind,
            core::ACTIVITY_HEAVY_KIND | "agent.restart_resume_blocked"
        ) {
            return Err(Error::new(ErrorCode::Invalid, "unknown observe event kind"));
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let (agent_num, generation) = match (agent, generation) {
                (Some(id), Some(bound)) => {
                    let num = core::parse_agent_id(id)?;
                    let current = load_agent_by_num(&tx, num)?.ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "observe event Agent was not found")
                    })?;
                    if current.generation != bound {
                        return Err(Error::new(
                            ErrorCode::StaleGeneration,
                            "observe event generation is no longer current",
                        ));
                    }
                    (Some(num), Some(bound))
                }
                (None, None) => (None, None),
                _ => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "observe event needs both agent and generation or neither",
                    ));
                }
            };
            let event =
                insert_daemon_event(&tx, now, kind, "observe", agent_num, generation, data)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(event)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Decode the dispatched local event from its durable command and commit
    /// the event and Applied settlement together. The redactor runs before
    /// binding an attention report or persisting any payload.
    /// Commit one user-event effect and its Applied settlement together.
    /// Single-shot path for uncontended dispatch; grouped dispatch shares
    /// the same prepare/apply steps.
    pub fn commit_user_event(
        &mut self,
        command_id: &str,
        redact: impl FnOnce(&mut Value),
        now: i64,
    ) -> Result<UserEventDispatch> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            match prepare_user_event_tx(&tx, command_id)? {
                PreparedUserEvent::Rejected(error) => Ok(UserEventDispatch::Rejected(error)),
                PreparedUserEvent::Failed(error) => Err(error),
                PreparedUserEvent::Replay => {
                    commit_transaction(tx, &self.write_faulted)?;
                    Ok(UserEventDispatch::Applied(Vec::new()))
                }
                PreparedUserEvent::Ready(ready) => {
                    let outcome = apply_user_event_tx(&tx, command_id, *ready, redact, now)?;
                    commit_transaction(tx, &self.write_faulted)?;
                    Ok(outcome)
                }
            }
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit a rule coordination effect and its Applied settlement together.
    pub fn commit_rule_coordination(
        &mut self,
        prepared: PreparedRuleCoordination<'_>,
        limits: MailLimits,
        now: i64,
    ) -> Result<RuleCoordinationDispatch> {
        self.ensure_writer_healthy()?;
        let PreparedRuleCoordination {
            command,
            subject,
            definition,
        } = prepared;
        let command_id = &command.id;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let record = load_command_record(&tx, command_id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!("{subject} command was not found"),
                )
            })?;
            if record.command.verb != command.verb {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("not a rule {subject} command"),
                ));
            }
            if record.command.target != command.target
                || record.command.generation != command.generation
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("{subject} command must be targetless"),
                ));
            }
            let principal = &record.command.principal;
            if principal != &command.principal || record.command.args != command.args {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "rule coordination command binding changed after dispatch",
                ));
            }
            let var_scope = match &definition {
                RuleCoordinationDefinition::Mail(definition) => {
                    Self::load_rule_mail_recipients_tx(&tx, principal, &definition.to)?;
                    String::new()
                }
                RuleCoordinationDefinition::Variable(definition) => {
                    Self::resolve_rule_var_scope(principal, definition.scope.as_deref())?
                }
            };
            if record.state == CommandState::Applied {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(RuleCoordinationDispatch {
                    events: Vec::new(),
                    mail_recipients: Vec::new(),
                });
            }
            if record.state != CommandState::Dispatched {
                return Err(Error::new(
                    ErrorCode::BadState,
                    format!("{subject} command is not dispatched"),
                ));
            }
            projects::validate_project_command_dispatch_tx(&tx, &record)?;
            let (outcome, mut events, mail_recipients) = match definition {
                RuleCoordinationDefinition::Mail(definition) => {
                    let delivery_prefix = rule_mail_delivery_prefix(&record.command)?;
                    let (response, events) = Self::mail_effect_tx(
                        &tx,
                        &super::coordination::Sender::Owner,
                        &definition,
                        limits,
                        &delivery_prefix,
                        Some(command_id),
                        now,
                    )?;
                    if response.deliveries.len() != definition.to.len() {
                        return Err(Error::new(
                            ErrorCode::Internal,
                            "mail effect did not fan out",
                        ));
                    }
                    let outcome = json!({"deliveries": response.deliveries});
                    let recipients = response
                        .deliveries
                        .into_iter()
                        .map(|delivery| delivery.recipient)
                        .collect();
                    (outcome, events, recipients)
                }
                RuleCoordinationDefinition::Variable(definition) => {
                    let encoded_value = encode_json(&definition.value)?;
                    if encoded_value.len() > core::api::MAX_VAR_VALUE_BYTES {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "variable value exceeds the 16 KiB bound",
                        ));
                    }
                    let (response, event) = Self::var_effect_tx(
                        &tx,
                        principal,
                        &var_scope,
                        &definition,
                        &encoded_value,
                        Some(command_id),
                        now,
                    )?;
                    let outcome = serde_json::to_value(&response).map_err(|_| {
                        Error::new(ErrorCode::Internal, "variable outcome cannot be encoded")
                    })?;
                    (outcome, vec![event], Vec::new())
                }
            };
            settle_applied_tx(&tx, &record, command_id, outcome, now, &mut events)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(RuleCoordinationDispatch {
                events,
                mail_recipients,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn rule_mail_delivery_prefix(command: &Command) -> Result<String> {
    let admitted_at = u64::try_from(command.created_at)
        .ok()
        .filter(|timestamp| *timestamp < (1_u64 << 48))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "mail admission timestamp is invalid",
            )
        })?;
    let digest = canonical::digest(&json!({
        "domain": "rule-mail-delivery-v1",
        "command_id": command.id,
    }))?;
    let mut entropy = [0_u8; 16];
    entropy[6..].copy_from_slice(&digest[..10]);
    let id = Ulid::from_parts(admitted_at, u128::from_be_bytes(entropy));
    Ok(format!("rule:{id}"))
}

impl Store {
    /// Apply a dispatched or already-unknown stop after the Store has
    /// committed family exit, native-source drain, and the captured turn's
    /// terminal outcome for its exact generation. Missing turn evidence keeps
    /// the original stop unknown for readback.
    pub fn settle_stop_after_proven_exit(
        &mut self,
        id: &str,
        mut outcome: Value,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let record = load_command_record(&tx, id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
            if record.command.verb != "stop" {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "process/source proof settlement only applies to stop",
                ));
            }
            if let Some(command) = check_settle_idempotent(&record, CommandState::Applied, None)? {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value: command,
                    events: Vec::new(),
                });
            }
            if !matches!(
                record.state,
                CommandState::Dispatched | CommandState::Unknown
            ) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "only a dispatched or unknown stop can use process/source proof settlement",
                ));
            }
            let (Some(agent_num), Some(generation)) = (record.target, record.command.generation)
            else {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "stop has no exact generation binding",
                ));
            };
            let proof = capacity::owned_exit_proof_tx(&tx, agent_num, generation)?;
            let failed_basis =
                super::failed_custody::failed_generation_exit_basis_tx(&tx, agent_num, generation)?;
            if !proof.is_complete() && failed_basis.is_none() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "stop cannot apply: {}",
                        proof
                            .missing_reason()
                            .unwrap_or("process/source proof is incomplete"),
                    ),
                ));
            }
            let unproven_turn = unproven_stop_turn_on(&tx, &record)?;
            let stop_without_turn_outcome = proof.is_complete()
                && failed_basis.is_none()
                && is_standalone_owner_stop_on(&tx, &record)?
                && (unproven_turn.is_some()
                    || outcome.get("stop_basis").and_then(Value::as_str)
                        == Some("runtime_already_exited"));
            if !stop_without_turn_outcome && let Some(turn) = unproven_turn {
                let mut events = Vec::new();
                defer_stop_turn_tx(
                    &tx,
                    &record,
                    (agent_num, generation),
                    &turn,
                    now,
                    &mut events,
                )?;
                let command = load_command(&tx, id)?.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "deferred stop disappeared")
                })?;
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value: command,
                    events,
                });
            }
            let native_ended: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE agent=?1 AND generation=?2
                    AND kind='session.ended' AND source='stream')",
                    params![agent_num, generation],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            let fields = outcome.as_object_mut().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "applied stop outcome is not an object",
                )
            })?;
            let verified_job = failed_basis.as_deref() == Some(super::failed_custody::JOB_VERIFIED);
            let never_spawned =
                failed_basis.as_deref() == Some(super::failed_custody::NEVER_SPAWNED);
            if let Some(basis) = failed_basis {
                fields.insert("stop_basis".into(), json!(basis));
            }
            fields.insert(
                "process_custody_exit_proven".into(),
                json!(proof.process_custody_exited || verified_job || never_spawned),
            );
            fields.insert(
                "native_source_drain_proven".into(),
                json!(proof.native_source_drained || never_spawned),
            );
            fields.insert("native_session_end_observed".into(), json!(native_ended));
            let interrupt_id = stop_fallback_interrupt_on(&tx, id)?;
            if let Some(interrupt_id) = interrupt_id.as_deref() {
                let reason = if core::StopCommandArgs::retained(&record.command.args)
                    .interrupt_runtime_unavailable
                    == Some(true)
                {
                    "interrupt_runtime_unavailable"
                } else {
                    "interrupt_unconfirmed"
                };
                fields.insert("reason".into(), json!(reason));
                fields.insert("interrupt_command_id".into(), json!(interrupt_id));
            }
            if native_ended {
                fields.remove("native_stop_reason");
            } else {
                fields.insert(
                    "native_stop_reason".into(),
                    json!("The native session terminal event was not observed."),
                );
            }
            validate_settle_outcome(CommandState::Applied, &Some(outcome.clone()))?;
            check_settle_verb_guards(
                &tx,
                &record,
                CommandState::Applied,
                &Some(outcome.clone()),
                id,
            )?;
            if record.state == CommandState::Dispatched
                && !core::command_transition_allowed(record.state, CommandState::Applied)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "dispatched stop cannot transition to Applied",
                ));
            }
            update_command_state(&tx, id, CommandState::Applied, Some(&outcome), None, now)?;
            let mut events = vec![insert_daemon_command_event(
                &tx,
                now,
                "command.applied",
                Some(agent_num),
                Some(generation),
                id,
                json!({"command_id": id, "state": "applied", "outcome": outcome}),
            )?];
            if let Some(interrupt_id) = interrupt_id.as_deref() {
                settle_interrupt_after_fallback_tx(
                    &tx,
                    interrupt_id,
                    &record.command,
                    (agent_num, generation),
                    now,
                    &mut events,
                )?;
            }
            release_settle_capacity(
                &tx,
                &record,
                CommandState::Applied,
                id,
                false,
                now,
                &mut events,
            )?;
            if stop_without_turn_outcome {
                stop_agent_tx(
                    &tx,
                    agent_num,
                    generation,
                    id,
                    now,
                    &mut events,
                    StopSettlement::ProvenExit,
                )?;
            } else {
                apply_settle_agent_transition(
                    &tx,
                    &record,
                    CommandState::Applied,
                    id,
                    false,
                    None,
                    now,
                    &mut events,
                )?;
            }
            let command = load_command(&tx, id)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "settled stop disappeared")
            })?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: command,
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

/// Applied settlement tail shared by the targetless rule commits: validate
/// the outcome and verb guards, move the command to Applied, append its
/// `command.applied` fact, then release capacity and apply the Agent
/// transition. The caller owns the transaction and has already appended any
/// leading events into `events`.
fn settle_applied_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    command_id: &str,
    outcome: Value,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let outcome = Some(outcome);
    validate_settle_outcome(CommandState::Applied, &outcome)?;
    check_settle_verb_guards(tx, record, CommandState::Applied, &outcome, command_id)?;
    if !core::command_transition_allowed(record.state, CommandState::Applied) {
        return Err(Error::new(
            ErrorCode::BadState,
            "command state transition is not allowed for ordinary settlement",
        ));
    }
    update_command_state(
        tx,
        command_id,
        CommandState::Applied,
        outcome.as_ref(),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.applied",
        record.target,
        record.command.generation,
        command_id,
        json!({"command_id": command_id, "state": "applied", "outcome": outcome}),
    )?);
    release_settle_capacity(
        tx,
        record,
        CommandState::Applied,
        command_id,
        false,
        now,
        events,
    )?;
    apply_settle_agent_transition(
        tx,
        record,
        CommandState::Applied,
        command_id,
        false,
        None,
        now,
        events,
    )
}

fn validate_settle_outcome(state: CommandState, outcome: &Option<Value>) -> Result<()> {
    if !matches!(
        state,
        CommandState::Applied
            | CommandState::Rejected
            | CommandState::Failed
            | CommandState::Unknown
    ) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "settlement state is not a result state",
        ));
    }
    if let Some(outcome) = outcome
        && encode_json(outcome)?.len() > MAX_EVENT_BYTES
    {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "command outcome exceeds 64 KiB",
        ));
    }
    Ok(())
}

fn check_settle_verb_guards(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    state: CommandState,
    outcome: &Option<Value>,
    id: &str,
) -> Result<()> {
    if record.command.verb == "git.integrate"
        && matches!(
            state,
            CommandState::Applied | CommandState::Failed | CommandState::Unknown
        )
    {
        let frozen = projects::decode_frozen_git_integrate(&record.command.args)?;
        let value = outcome.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "git.integrate settlement requires its typed result",
            )
        })?;
        let result = <core::api::GitIntegrateSettlement as serde::Deserialize>::deserialize(value)
            .map_err(|_| Error::new(ErrorCode::Invalid, "git.integrate result is malformed"))?;
        result.validate_for(&frozen)?;
        if state == CommandState::Applied
            && (result.status != core::api::GitIntegrateStatus::Merged
                || result.integration_oid.is_none())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "applied git.integrate requires a merged integration OID",
            ));
        }
    }
    if record.command.verb == "git.fetch" && state == CommandState::Applied {
        let frozen = projects::decode_frozen_git_fetch(&record.command.args)?;
        let value = outcome.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "applied git.fetch requires verified ref readback",
            )
        })?;
        let outcome =
            serde_json::from_value::<core::api::GitFetchOutcome>(value.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "applied git.fetch readback is malformed",
                )
            })?;
        outcome.validate_for(&frozen)?;
    }
    if is_attachment_verb(record.command.verb.as_str()) && state == CommandState::Applied {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observer commands require exact observer settlement",
        ));
    }
    if record.command.verb == "worktree.remove" {
        return Err(Error::new(
            ErrorCode::BadState,
            "use typed workspace removal settlement",
        ));
    }
    if record.target.is_some() && record.command.verb == "inject" && state == CommandState::Applied
    {
        let args = context::decode_inject_args(&record.command.args)?;
        if args.point == InjectPoint::ActiveTurn {
            context::validate_active_turn_applied_outcome(record, outcome.as_ref())?;
        }
    }
    if let Some(agent_num) = record.target
        && let Some(workspace) = workspace::load_workspace(tx, agent_num)?
        && ((workspace.start_command_id == id
            && record
                .command
                .generation
                .is_some_and(|generation| generation < workspace.target_generation)
            && matches!(
                record.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Unknown
            )
            && !(record.command.verb == "launch"
                && state == CommandState::Rejected
                && matches!(record.state, CommandState::Accepted | CommandState::Queued)
                && !workspace::workspace_cancel_requested(&workspace)
                && (matches!(
                    workspace.phase,
                    WorkspacePhase::SetupReady | WorkspacePhase::Ready
                ) || (workspace.phase == WorkspacePhase::Creating
                    && workspace
                        .outcome
                        .as_ref()
                        .and_then(|value| value.get("native_git_write_dispatched"))
                        .and_then(Value::as_bool)
                        == Some(false)))))
            || (record.command.verb == "stop"
                && workspace
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome.get("stop_command_id"))
                    .and_then(Value::as_str)
                    == Some(id)))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "use workspace-bound preparation/cancellation settlement",
        ));
    }
    Ok(())
}

fn check_settle_idempotent(
    record: &CommandRecord,
    state: CommandState,
    outcome: Option<&Value>,
) -> Result<Option<Command>> {
    if matches!(
        record.state,
        CommandState::Applied
            | CommandState::Rejected
            | CommandState::Failed
            | CommandState::Cancelled
    ) {
        if record.state == state {
            if state == CommandState::Applied && record.command.verb == "send" {
                if outcome
                    .and_then(|value| value.get("turn_id"))
                    .and_then(Value::as_str)
                    .is_some_and(|turn_id| record.command.turn_id.as_deref() != Some(turn_id))
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "settlement turn id conflicts with the committed send association",
                    ));
                }
                return Ok(Some(record.command.clone()));
            }
            if outcome.is_none() || record.command.outcome.as_ref() == outcome {
                return Ok(Some(record.command.clone()));
            }
        }
        if matches!(
            record.state,
            CommandState::Applied
                | CommandState::Rejected
                | CommandState::Failed
                | CommandState::Cancelled
        ) {
            return Err(Error::new(
                ErrorCode::BadState,
                format!(
                    "command {} already has terminal state {:?}",
                    record.command.id, record.state
                ),
            ));
        }
    }
    if record.state == CommandState::Unknown
        && state == CommandState::Unknown
        && (outcome.is_none() || record.command.outcome.as_ref() == outcome)
    {
        return Ok(Some(record.command.clone()));
    }
    Ok(None)
}

fn release_settle_capacity(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    state: CommandState,
    id: &str,
    initial_launch_never_dispatched: bool,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let target = record.target;
    let generation = record.command.generation;
    let unstarted_resume_failure = record.command.verb == "resume"
        && matches!(record.state, CommandState::Accepted | CommandState::Queued)
        && matches!(state, CommandState::Rejected | CommandState::Failed);
    if initial_launch_never_dispatched
        && matches!(state, CommandState::Rejected | CommandState::Failed)
    {
        capacity::release_unstarted_tx(
            tx,
            target.ok_or_else(|| Error::new(ErrorCode::Internal, "launch has no Agent"))?,
            1,
            id,
        )?;
    } else if unstarted_resume_failure {
        cancel_unstarted_resume_input_tx(
            tx,
            target.ok_or_else(|| Error::new(ErrorCode::Internal, "resume has no Agent"))?,
            id,
            "resume_not_dispatched",
            now,
            events,
            false,
        )?;
    } else if matches!(state, CommandState::Rejected | CommandState::Failed)
        && is_start_verb(record.command.verb.as_str())
    {
        // A dispatched Rejected start never dispatched native I/O, so its
        // slot is released immediately. A dispatched Failed start carries the
        // plugin's authoritative proven-no-effect verdict, but its slot is
        // released here only after the owned-exit proof path has proven the
        // generation's processes exited; without that proof the reservation
        // is kept and the later exit proof (or OS-source closure) releases
        // it. Never release a Failed start on a guess.
        if state == CommandState::Failed
            && !capacity::has_owned_exit_and_reader_drain_tx(
                tx,
                target.ok_or_else(|| Error::new(ErrorCode::Internal, "start has no Agent"))?,
                generation
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "start has no generation"))?,
            )?
        {
            return Ok(());
        }
        let agent =
            target.ok_or_else(|| Error::new(ErrorCode::Internal, "rejected start has no Agent"))?;
        let command_generation = generation
            .ok_or_else(|| Error::new(ErrorCode::Internal, "rejected start has no generation"))?;
        let capacity_generation = if record.command.verb == "launch" {
            1
        } else if matches!(record.state, CommandState::Accepted | CommandState::Queued) {
            command_generation
                .checked_add(1)
                .ok_or_else(|| Error::new(ErrorCode::BadState, "capacity generation overflow"))?
        } else {
            command_generation
        };
        capacity::release_unstarted_tx(tx, agent, capacity_generation, id)?;
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Command settlement carries the optional workspace disposition through the same transaction."
)]
pub(super) fn apply_settle_agent_transition(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    state: CommandState,
    id: &str,
    initial_launch_never_dispatched: bool,
    workspace_transition: Option<(WorkspacePhase, Value)>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let target = record.target;
    let generation = record.command.generation;
    if initial_launch_never_dispatched {
        let agent_num =
            target.ok_or_else(|| Error::new(ErrorCode::Internal, "launch has no Agent"))?;
        fail_unstarted_launch_tx(tx, agent_num, id, now, events)?;
        if let Some(agent) = load_agent_by_num(tx, agent_num)? {
            project_assignment::clear_failed_preparation(tx, &agent, id)?;
        }
        if let Some(old_workspace) = workspace::load_workspace(tx, agent_num)?
            && old_workspace.start_command_id == id
        {
            let mut workspace = old_workspace.clone();
            if let Some((phase, outcome)) = workspace_transition {
                workspace.phase = phase;
                workspace.outcome = Some(outcome);
            } else {
                workspace.phase = WorkspacePhase::Failed;
            }
            workspace.updated_at = now;
            workspace::persist_workspace(tx, &old_workspace, &workspace)?;
            events.push(workspace::workspace_event(tx, &workspace, now)?);
        }
    } else if is_start_verb(record.command.verb.as_str())
        && matches!(state, CommandState::Rejected | CommandState::Failed)
    {
        if let (Some(agent_num), Some(generation)) = (target, generation) {
            let reason = if record.command.verb == "resume" {
                "resume_failed"
            } else {
                "launch_failed"
            };
            fail_start_tx(tx, agent_num, generation, id, reason, now, events)?;
        }
    } else if record.command.verb == "stop"
        && state == CommandState::Applied
        && let (Some(agent_num), Some(generation)) = (target, generation)
    {
        let agent = load_agent_by_num(tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop target Agent was not found"))?;
        if agent.state == AgentState::Lost {
            settle_lost_stop_after_owned_exit_inner(tx, id, now, events, StopSettlement::Live)?;
        } else {
            stop_agent_tx(
                tx,
                agent_num,
                generation,
                id,
                now,
                events,
                StopSettlement::Live,
            )?;
        }
    }
    Ok(())
}

fn restore_resume_workspace_marker_tx(
    tx: &Transaction<'_>,
    current: &WorkspacePreparation,
    command_id: &str,
    agent_num: i64,
    old_generation: i64,
    now: i64,
    allow_workspace_cancel: bool,
) -> Result<WorkspacePreparation> {
    let next_generation = old_generation.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resume workspace generation overflow",
        )
    })?;
    let current_outcome = current.outcome.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resume workspace marker has no prior Ready state",
        )
    })?;
    let current_previous = current_outcome.get("resume_previous").ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resume workspace lost its prior marker",
        )
    })?;
    let current_reuse = current_outcome.get("reuse").and_then(Value::as_bool) == Some(true);
    let unknown_no_write_cancel = allow_workspace_cancel
        && current.phase == WorkspacePhase::Unknown
        && current_outcome.get("stage").and_then(Value::as_str) == Some("creation")
        && current_outcome
            .get("native_git_write_dispatched")
            .and_then(Value::as_bool)
            == Some(false)
        && workspace::workspace_cancel_requested(current);
    if current.start_command_id != command_id
        || current.target_generation != next_generation
        || !(matches!(
            current.phase,
            WorkspacePhase::Creating | WorkspacePhase::Ready
        ) || unknown_no_write_cancel)
        || current.setup_index != current.frozen_setup.len()
        || !current_reuse
        || workspace::workspace_cancel_requested(current) && !allow_workspace_cancel
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume withdrawal is not bound to its exact retained workspace marker",
        ));
    }
    let previous_start_id = current_previous
        .get("start_command_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume prior marker has no start id",
            )
        })?;
    if current_previous
        .get("target_generation")
        .and_then(Value::as_i64)
        != Some(old_generation)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume prior marker belongs to another generation",
        ));
    }
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "resume workspace Agent was not found"))?;
    if parse_agent_id(&current.agent)? != agent_num
        || agent.generation != old_generation
        || !matches!(
            agent.state,
            AgentState::Stopped | AgentState::Failed | AgentState::Lost
        )
        || agent.active_turn.is_some()
        || agent.workspace.as_deref() != Some(current.worktree_path.as_str())
        || agent
            .native_scope
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
        || agent
            .native_ref
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume withdrawal cannot restore a changed old Agent or workspace",
        ));
    }
    let previous_start = load_command_record(tx, previous_start_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resume prior start command is missing",
        )
    })?;
    if previous_start.target != Some(agent_num)
        || !is_start_verb(previous_start.command.verb.as_str())
        || previous_start.command.generation != Some(old_generation)
        || !matches!(
            previous_start.state,
            CommandState::Applied | CommandState::Dispatched | CommandState::Unknown
        )
        || previous_start
            .command
            .expected_generation
            .is_some_and(|expected| expected.checked_add(1) != Some(old_generation))
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume prior start command does not own the retained workspace generation",
        ));
    }
    let previous_outcome = current_previous
        .get("outcome")
        .cloned()
        .filter(|outcome| !outcome.is_null());
    let mut restored = current.clone();
    restored.start_command_id = previous_start_id.to_owned();
    restored.target_generation = old_generation;
    restored.phase = WorkspacePhase::Ready;
    restored.outcome = previous_outcome;
    restored.updated_at = now;
    Ok(restored)
}

pub(super) fn cancel_unstarted_resume_input_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    command_id: &str,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
    allow_workspace_cancel: bool,
) -> Result<Option<WorkspacePreparation>> {
    let resume = load_command_record(tx, command_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "resume command row disappeared"))?;
    let old_generation = resume
        .command
        .expected_generation
        .or(resume.command.generation)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume has no retained old generation",
            )
        })?;
    if resume.target != Some(agent_num)
        || resume.command.verb != "resume"
        || resume.command.generation != Some(old_generation)
        || resume
            .command
            .expected_generation
            .is_some_and(|expected| expected != old_generation)
        || !matches!(
            resume.state,
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled
        )
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume cleanup is not bound to its exact undispatched old generation",
        ));
    }
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "resume target Agent was not found"))?;
    if agent.generation != old_generation
        || !matches!(
            agent.state,
            AgentState::Stopped | AgentState::Failed | AgentState::Lost
        )
        || agent.active_turn.is_some()
        || agent
            .native_scope
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
        || agent
            .native_ref
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume cleanup cannot alter a changed or nonterminal old Agent",
        ));
    }

    let next_generation = old_generation.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resume capacity generation overflow",
        )
    })?;
    let workspace_restore = match workspace::load_workspace(tx, agent_num)? {
        Some(current) => {
            let restored = restore_resume_workspace_marker_tx(
                tx,
                &current,
                command_id,
                agent_num,
                old_generation,
                now,
                allow_workspace_cancel,
            )?;
            Some((current, restored))
        }
        None => None,
    };
    cancel_resume_linked_input_tx(
        tx,
        resume.command,
        agent_num,
        next_generation,
        reason,
        now,
        events,
    )?;
    capacity::release_unstarted_tx(tx, agent_num, next_generation, command_id).and_then(|()| {
        if let Some((current, restored)) = workspace_restore {
            workspace::persist_workspace(tx, &current, &restored)?;
            events.push(workspace::workspace_event(tx, &restored, now)?);
            Ok(Some(restored))
        } else {
            Ok(None)
        }
    })
}

fn retained_command_admission(connection: &Connection, command: Command) -> Result<Admission> {
    let linked_command = if is_start_verb(command.verb.as_str()) {
        load_linked_command(connection, &command.id)?
    } else {
        None
    };
    if command.verb == "launch" {
        let expects_linked_send = command.args.get("text").is_some_and(|text| !text.is_null());
        match (expects_linked_send, linked_command.as_ref()) {
            (true, Some(linked))
                if linked.id == format!("{}/send", command.id)
                    && linked.principal == command.principal
                    && linked.method == command.method
                    && linked.verb == "send"
                    && linked.target == command.target
                    && linked.expected_generation == Some(1)
                    && linked.generation == Some(1)
                    && linked.args.get("text") == command.args.get("text") => {}
            (false, None) => {}
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "rule launch linked-send row differs from its retained command",
                ));
            }
        }
    } else if command.verb == "resume" {
        // An Owner continuation binds the parent to its Stop receipt. The
        // linked text is generated by the daemon and only belongs to the SEND.
        let continuation = command.args.get(core::CONTINUE_FROM_STOP_ARG).is_some();
        match linked_command.as_ref() {
            Some(linked) => {
                let old_generation = command
                    .expected_generation
                    .or(command.generation)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "rule resume has no old generation",
                        )
                    })?;
                let next_generation = old_generation.checked_add(1).ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "rule resume generation overflow",
                    )
                })?;
                let parent_target = command
                    .target
                    .as_deref()
                    .map(parse_agent_id)
                    .transpose()?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "rule resume has no Agent target",
                        )
                    })?;
                let linked_record =
                    load_command_record(connection, &linked.id)?.ok_or_else(|| {
                        Error::new(ErrorCode::SourceIntegrity, "resume input row disappeared")
                    })?;
                let linked_turn_binding_matches = match (
                    linked_record.state,
                    linked_record.command.turn_id.as_deref(),
                ) {
                    (CommandState::Applied, Some(turn_id)) => {
                        match (linked_record.target, linked_record.command.generation) {
                            (Some(agent), Some(generation)) => {
                                super::load_turn(connection, agent, generation, turn_id)?.is_some()
                            }
                            _ => false,
                        }
                    }
                    (CommandState::Applied, None) => false,
                    (_, None) => true,
                    (_, Some(_)) => false,
                };
                let exact_input = linked.id == format!("{}/send", command.id)
                    && linked.principal == command.principal
                    && linked.method == command.method
                    && linked.verb == "send"
                    && linked.target == command.target
                    && linked.expected_generation == Some(next_generation)
                    && linked.generation == Some(next_generation)
                    && linked.state == linked_record.state
                    && linked.turn_id == linked_record.command.turn_id
                    && linked.args == linked_record.command.args
                    && linked_record.target == Some(parent_target)
                    && linked_record.expected_turn_id.is_none()
                    && linked_record.command.id == linked.id
                    && linked_record.command.principal == linked.principal
                    && linked_record.command.method == linked.method
                    && linked_record.command.expected_generation == Some(next_generation)
                    && linked_record.command.generation == Some(next_generation)
                    && linked_record.command.request_id.is_none()
                    && linked_turn_binding_matches
                    && linked.request_id.is_none()
                    && !linked.probe
                    && linked.args.as_object().is_some_and(|args| {
                        args.len() == 1 && args.get("text").is_some_and(Value::is_string)
                    })
                    && if continuation {
                        command.principal == "owner"
                            && command.expected_generation == Some(old_generation)
                            && core::ResumeContinuationArgs::read(&command.args)
                                .is_ok_and(|args| !args.continue_from_stop.trim().is_empty())
                            && super::resume_parent_payload_matches(
                                connection,
                                &command,
                                &command.args,
                            )?
                    } else {
                        super::resume_parent_payload_matches(connection, &command, &linked.args)?
                    };
                if !exact_input {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "rule resume linked-send row differs from its retained request",
                    ));
                }
            }
            None => {
                let no_input =
                    super::resume_parent_payload_matches(connection, &command, &json!({}))?
                        || super::resume_parent_payload_matches(
                            connection,
                            &command,
                            &json!({"text": null}),
                        )?;
                if continuation || !no_input {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "rule resume is missing its retained linked input",
                    ));
                }
            }
        }
    }
    Ok(Admission {
        command,
        linked_command,
        events: Vec::new(),
        is_new: false,
    })
}

fn cancel_resume_linked_input_tx(
    tx: &Transaction<'_>,
    command: Command,
    agent_num: i64,
    next_generation: i64,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let retained = retained_command_admission(tx, command)?;
    if let Some(input) = retained.linked_command {
        let input_target = input
            .target
            .as_deref()
            .map(parse_agent_id)
            .transpose()?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "resume input has no Agent target",
                )
            })?;
        let input_generation = input
            .generation
            .or(input.expected_generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "resume input has no next generation",
                )
            })?;
        if input_target != agent_num || input_generation != next_generation {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "resume input no longer targets its exact next generation",
            ));
        }
        match input.state {
            CommandState::Accepted | CommandState::Queued => cancel_pending_command_tx(
                tx,
                input_target,
                input_generation,
                &input.id,
                reason,
                now,
                events,
            )?,
            CommandState::Rejected | CommandState::Cancelled => {}
            CommandState::Dispatched
            | CommandState::Unknown
            | CommandState::Applied
            | CommandState::Failed => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "resume input has an external outcome; its reservation remains held",
                ));
            }
        }
    }
    Ok(())
}

fn is_turn_control(verb: &str) -> bool {
    matches!(verb, "steer" | "interrupt" | "approve" | "deny" | "answer")
}

fn validate_control_applied_outcome(
    command: &Command,
    command_id: &str,
    outcome: Option<&Value>,
) -> Result<()> {
    let Some(outcome) = outcome else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "control command cannot be applied without its exact native result",
        ));
    };
    let reported_command = outcome.get("command_id").and_then(Value::as_str);
    let reported_turn = outcome.get("turn_id").and_then(Value::as_str);
    let reported_request = outcome.get("request_id").and_then(Value::as_str);
    if reported_command != Some(command_id)
        || (!command.is_owner_interrupt() && command.turn_id.is_none())
        || reported_turn != command.turn_id.as_deref()
        || reported_request != command.request_id.as_deref()
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "control result does not match its exact command, turn, and request binding",
        ));
    }
    Ok(())
}

pub(super) fn stop_fallback_interrupt_on(
    conn: &Connection,
    stop_id: &str,
) -> Result<Option<String>> {
    conn.query_row(
        "SELECT parent_command FROM commands WHERE id=?1 AND link_kind='interrupt_stop'",
        [stop_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql_error!())
}

pub(super) fn settle_interrupt_after_fallback_tx(
    tx: &Transaction<'_>,
    interrupt_id: &str,
    stop: &Command,
    (agent, generation): (i64, i64),
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let interrupt = load_command_record(tx, interrupt_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stop's linked interrupt disappeared",
        )
    })?;
    if !interrupt.command.is_owner_interrupt()
        || interrupt.target != Some(agent)
        || interrupt.command.generation != Some(generation)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "stop's linked interrupt binding changed",
        ));
    }
    if interrupt.state.is_terminal() {
        return Ok(());
    }
    let (reason, message) = if core::StopCommandArgs::retained(&stop.args)
        .interrupt_runtime_unavailable
        == Some(true)
    {
        (
            "interrupt_runtime_unavailable_agent_stopped",
            "Swarm found no live plugin for the interrupt and proved the Agent stopped.",
        )
    } else {
        (
            "interrupt_unconfirmed_agent_stopped",
            "Harness did not confirm the interrupt within 10 seconds. Swarm stopped the Agent.",
        )
    };
    let outcome = json!({
        "command_id": interrupt_id,
        "turn_id": interrupt.command.turn_id,
        "reason": reason,
        "message": message,
        "fallback_stop_id": stop.id,
    });
    update_command_state(
        tx,
        interrupt_id,
        CommandState::Applied,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.applied",
        Some(agent),
        Some(generation),
        interrupt_id,
        json!({"command_id": interrupt_id, "state": "applied", "outcome": outcome}),
    )?);
    Ok(())
}

pub(super) fn stop_exited_idle_on_restart_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<bool> {
    // Restart marks prior running process rows unknown before reaching here.
    // Only the prior Host and monitor can have committed this proof of exit.
    if !capacity::has_owned_exit_and_reader_drain_tx(tx, agent, generation)? {
        return Ok(false);
    }
    // Snapshot mail eligibility so arrivals after restart cannot reopen this idle Agent.
    let undelivered_input = super::coordination::notice_pending_count_tx(tx, agent)?.is_some();
    let stopped = db!(tx.execute(
        "UPDATE agents AS a SET state = 'stopped', updated_at = ?1
         WHERE a.id = ?2 AND a.generation = ?3 AND a.state = 'idle' AND a.observe_only = 0
           AND TRIM(a.native_scope) <> '' AND TRIM(a.native_ref) <> ''
           AND a.active_turn IS NULL AND a.pending = '[]'
           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.agent = a.id
               AND t.generation = a.generation AND t.state IN ('running', 'unknown'))
           AND NOT EXISTS (SELECT 1 FROM pending_requests r WHERE r.agent = a.id
               AND r.generation = a.generation AND r.state = 'pending')
           AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
             AND (c.state IN ('dispatched','unknown') OR (c.state IN ('accepted','queued')
               AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id))))",
        params![now, agent, generation],
    ));
    if stopped == 0 {
        return Ok(false);
    }
    events.push(insert_daemon_event(
        tx,
        now,
        "agent.stopped",
        "agent",
        Some(agent),
        Some(generation),
        json!({
            "agent_id": format_agent_id(agent),
            "reason": "owned_exit_before_restart",
            "undelivered_input": undelivered_input,
        }),
    )?);
    super::goals::pause_for_restart_tx(tx, agent, generation, "daemon_restart", now, events)?;
    Ok(true)
}

fn undelivered_launch_send_id_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    tx.query_row(
        "SELECT send.id
         FROM commands send
         JOIN commands launch ON launch.id = send.parent_command
         WHERE send.id = launch.id || '/send'
           AND launch.verb = 'launch'
           AND send.verb = 'send'
           AND send.link_kind = 'send'
           AND send.ordinal = 0
           AND send.target = ?1
           AND send.generation = ?2
           AND send.state IN ('accepted', 'queued')
         ORDER BY send.created_at, send.rowid
         LIMIT 1",
        params![agent, generation],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql_error!())
}

pub(super) fn transition_lost_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    now: i64,
    reason: &str,
    evidence: &super::AgentLossEvidence,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Err(Error::new(ErrorCode::NotFound, "Agent was not found"));
    };
    observer::require_controlled(&agent)?;
    if agent.generation != generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "loss transition targets a stale generation",
        ));
    }
    if agent.is_terminal() {
        return Ok(());
    }

    let process_loss = capacity::is_process_loss(reason);
    let mut loss_turn = agent.active_turn.clone();
    if process_loss && loss_turn.is_none() {
        loss_turn = capacity::process_exit_gap_turn(tx, agent_num, generation)?;
    }
    if process_loss {
        super::restart_queue::park_process_loss(tx, agent_num, generation)?;
    }

    // Persist this before loss settlement changes commands and turn state.
    let undelivered_launch_send_id = if reason == core::DAEMON_RESTART_REASON {
        undelivered_launch_send_id_tx(tx, agent_num, generation)?
    } else {
        None
    };
    let restart_undelivered_input = reason == core::DAEMON_RESTART_REASON
        && (super::coordination::notice_pending_count_tx(tx, agent_num)?.is_some()
            || undelivered_launch_send_id.is_some()
            || tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM commands
                     WHERE target = ?1 AND generation = ?2 AND verb = 'send'
                       AND parent_command IS NULL AND state IN ('accepted', 'queued'))",
                    params![agent_num, generation],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?);

    let dispatched = command_ids_in_state(tx, agent_num, generation, "dispatched")?;
    for command_id in dispatched {
        let record = load_command_record(tx, &command_id)?.ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "dispatched command disappeared")
        })?;
        // The live stop worker owns this command's bounded custody and reader
        // settlement. Loss can commit before the worker sees both proofs.
        if record.command.verb == "stop"
            && !matches!(
                reason,
                core::DAEMON_RESTART_REASON | core::OWNER_MARKED_LOST_REASON
            )
        {
            continue;
        }
        let prior = record.command.outcome;
        let outcome = context::unknown_claim_outcome(prior.as_ref(), reason);
        update_command_state(
            tx,
            &command_id,
            CommandState::Unknown,
            Some(&outcome),
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.unknown",
            Some(agent_num),
            Some(generation),
            &command_id,
            json!({"command_id": command_id, "reason": reason}),
        )?);
    }
    for command_id in pending_command_ids(tx, agent_num, generation)? {
        if super::handoff::held_successor_tx(tx, &command_id)?
            || ((reason == core::DAEMON_RESTART_REASON || process_loss)
                && super::restart_queue::is_parked(tx, &command_id)?)
        {
            continue;
        }
        cancel_pending_command_tx(
            tx,
            agent_num,
            generation,
            &command_id,
            "generation_lost",
            now,
            events,
        )?;
    }

    let failure = eliot_core::swarm_loss_location(reason)
        .map(|(fallback, location)| (evidence.origin.unwrap_or(fallback), location));
    mark_lost_turn_unknown_tx(
        tx, &agent, agent_num, generation, now, reason, failure, events,
    )?;

    db!(tx.execute(
        "UPDATE agents SET state = 'lost', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![now, agent_num, generation],
    ));
    stale_generation_requests(tx, agent_num, generation)?;
    db!(tx.execute(
        "UPDATE source_state SET state = 'closed', health = 'stale', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![now, agent_num, generation],
    ));
    // The typed `where` names the process boundary; the origin is the
    // producer's own classification when it recorded one, else the fallback
    // for this reason. A failed start on a missing external credential keeps
    // its `environment` origin instead of being retyped as Agent software.
    let mut data = json!({"agent_id": agent.id, "reason": reason, "previous_state": agent.state});
    if reason == core::DAEMON_RESTART_REASON {
        data["undelivered_input"] = json!(restart_undelivered_input);
        if let Some(send_id) = undelivered_launch_send_id {
            data["undelivered_send_id"] = json!(send_id);
        }
    }
    if let Some(turn_id) = loss_turn {
        data["turn_id"] = json!(turn_id);
    }
    if let Some((origin, location)) = failure {
        data["origin"] = json!(origin.as_str());
        data["where"] = json!(location);
    }
    if let Some(exit) = evidence.exit.as_ref().filter(|exit| !exit.is_empty()) {
        if let Some(exit_code) = exit.exit_code {
            data["exit_code"] = json!(exit_code);
        }
        if let Some(ntstatus) = exit.ntstatus.as_deref() {
            data["ntstatus"] = json!(ntstatus);
        }
    }
    if let Some(tail) = evidence
        .stderr_tail
        .as_deref()
        .filter(|tail| !tail.trim().is_empty())
    {
        data["stderr_tail"] = json!(tail);
    }
    if let Some(origin_evidence) = evidence.origin_evidence.as_deref() {
        data["origin_evidence"] = json!(eliot_core::bound_chars(origin_evidence, 512));
    }
    events.push(insert_daemon_event(
        tx,
        now,
        "agent.lost",
        "agent",
        Some(agent_num),
        Some(generation),
        data,
    )?);
    if reason == core::DAEMON_RESTART_REASON {
        super::goals::pause_for_restart_tx(tx, agent_num, generation, reason, now, events)?;
    }
    super::native_children::end_native_children_with_parent_tx(
        tx,
        Some((agent_num, generation)),
        now,
        events,
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn mark_lost_turn_unknown_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    agent_num: i64,
    generation: i64,
    now: i64,
    reason: &str,
    failure: Option<(eliot_core::FailureOrigin, &str)>,
    events: &mut Vec<Event>,
) -> Result<()> {
    if let Some(turn_id) = agent.active_turn.as_deref() {
        coordination::sync_owner_wait_tx(
            tx,
            &turn_recovery::agent_stall_subject(agent_num, generation, turn_id),
            None,
            now,
        )?;
        let exists = load_turn(tx, agent_num, generation, turn_id)?.is_some();
        if exists {
            db!(tx.execute(
                "UPDATE turns SET state = 'unknown', completed_at = ?1
                 WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4",
                params![now, agent_num, generation, turn_id],
            ));
        } else {
            let start_command_id = command_id_for_turn_tx(tx, agent_num, generation, turn_id)?;
            insert_turn(
                tx,
                TurnInsert {
                    agent: agent_num,
                    generation,
                    turn_id,
                    start_command_id: start_command_id.as_deref(),
                    state: TurnState::Unknown,
                    status: None,
                    outcome: None,
                    native_status: None,
                    final_text: None,
                    started_at: None,
                    completed_at: Some(now),
                    usage: None,
                    config_revision: current_config_revision_tx(tx, agent_num, generation)?,
                    preceded_by: None,
                    effective_model: None,
                    native_trigger: None,
                },
            )?;
        }
        super::native_events::rollback_inline_mail_tx(tx, agent_num, generation, turn_id)?;
        super::native_events::settle_unfinished_tools_tx(
            tx, agent, agent_num, turn_id, now, events,
        )?;
        let cause = command_cause_for_turn_tx(tx, agent_num, generation, turn_id)?;
        let mut data = json!({"turn_id": turn_id, "reason": reason});
        if let Some((origin, location)) = failure {
            data["origin"] = json!(origin.as_str());
            data["where"] = json!(location);
        }
        let event = DaemonEventInput::new(
            now,
            "turn.unknown",
            "turn",
            Some(agent_num),
            Some(generation),
            data,
        );
        let event = match cause {
            Some(cause) => event.with_cause(cause),
            None => event,
        };
        events.push(insert_daemon_event_input(tx, event)?);
    }
    Ok(())
}

fn fail_start_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    command_id: &str,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "launch target Agent was not found",
        ));
    };
    observer::require_controlled(&agent)?;
    if agent.generation != generation || agent.state != AgentState::Starting {
        return Ok(());
    }
    for pending_id in pending_command_ids(tx, agent_num, generation)? {
        cancel_pending_command_tx(tx, agent_num, generation, &pending_id, reason, now, events)?;
    }
    db!(tx.execute(
        "UPDATE agents SET state = 'failed', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![now, agent_num, generation],
    ));
    stale_generation_requests(tx, agent_num, generation)?;
    db!(tx.execute(
        "UPDATE source_state SET state = 'closed', health = 'error', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![now, agent_num, generation],
    ));
    // The failed command's outcome is the process evidence: a recorded
    // harness exit (exit_code/NTSTATUS) rides from the outcome into the
    // `agent.failed` event. The outcome's own stderr tails stay on the
    // command outcome that `swarm why` already correlates.
    super::goals::pause_for_failed_start_tx(tx, agent_num, generation, now, events)?;
    let mut data = json!({"agent_id": agent.id, "command_id": command_id, "reason": reason});
    if let Some(record) = super::load_command_record(tx, command_id)?
        && let Some(outcome) = record.command.outcome
    {
        if let Some(exit_code) = outcome.get("exit_code").and_then(Value::as_i64) {
            data["exit_code"] = json!(exit_code);
        }
        if let Some(ntstatus) = outcome
            .get("ntstatus")
            .and_then(Value::as_str)
            .filter(|ntstatus| !ntstatus.is_empty())
        {
            data["ntstatus"] = json!(ntstatus.chars().take(16).collect::<String>());
        }
    }
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "agent.failed",
            "agent",
            Some(agent_num),
            Some(generation),
            data,
        ),
    )?);
    Ok(())
}

/// Close a Lost Agent after the owning manager's exact historical stop
/// reconciliation. The caller resolves the stop/related turn in its own
/// transaction first; this helper only performs the Lost -> Stopped lifecycle
/// effect after committed process and source proof.
pub(crate) fn settle_lost_stop_after_owned_exit_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    settle_lost_stop_after_owned_exit_inner(tx, command_id, now, events, StopSettlement::Historical)
}

pub(crate) fn settle_lost_stop_after_restart_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    settle_lost_stop_after_owned_exit_inner(tx, command_id, now, events, StopSettlement::Restart)
}

pub(super) fn is_standalone_owner_stop_on(
    conn: &Connection,
    record: &CommandRecord,
) -> Result<bool> {
    if record.command.verb != "stop"
        || record.command.principal != "owner"
        || record.command.args.get("update_stop_preparation").is_some()
    {
        return Ok(false);
    }
    conn.query_row(
        "SELECT parent_command IS NULL FROM commands WHERE id=?1",
        [&record.command.id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StopSettlement {
    Live,
    Historical,
    Restart,
    ProvenExit,
}

fn settle_lost_stop_after_owned_exit_inner(
    tx: &Transaction<'_>,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
    settlement: StopSettlement,
) -> Result<()> {
    let stop = load_command_record(tx, command_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "proven stop command was not found"))?;
    if stop.command.verb != "stop" || stop.state != CommandState::Applied {
        return Err(Error::new(
            ErrorCode::BadState,
            "Lost-to-Stopped requires an Applied stop command",
        ));
    }
    let (Some(agent_num), Some(generation)) = (stop.target, stop.command.generation) else {
        return Err(Error::new(
            ErrorCode::BadState,
            "proven stop has no generation binding",
        ));
    };
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "proven stop Agent was not found",
        ));
    };
    if agent.generation != generation || agent.state != AgentState::Lost {
        return Ok(());
    }
    if !capacity::has_owned_exit_and_reader_drain_tx(tx, agent_num, generation)? {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Lost Agent stop is missing committed process custody exit or native source drain proof",
        ));
    }
    stop_agent_tx(
        tx, agent_num, generation, command_id, now, events, settlement,
    )
}

pub(super) fn stop_agent_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
    settlement: StopSettlement,
) -> Result<()> {
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "stop target Agent was not found",
        ));
    };
    observer::require_controlled(&agent)?;
    if agent.generation != generation {
        return Ok(());
    }
    if agent.state == AgentState::Lost
        && !capacity::has_owned_exit_and_reader_drain_tx(tx, agent_num, generation)?
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Lost Agent cannot become Stopped without committed process custody exit and native source drain proof",
        ));
    }
    let stop = load_command_record(tx, command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "stop command disappeared during settlement",
        )
    })?;
    if settlement != StopSettlement::Restart
        && settlement != StopSettlement::ProvenExit
        && unproven_stop_turn_on(tx, &stop)?.is_some()
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Stop requires the captured turn's terminal outcome",
        ));
    }
    let owner_stop = matches!(
        settlement,
        StopSettlement::Live | StopSettlement::ProvenExit
    ) && stop.command.principal == "owner";
    let captured_turn = stop.expected_turn_id.as_deref().filter(|_| owner_stop);
    if settlement == StopSettlement::ProvenExit {
        let active_turn = agent.active_turn.as_deref();
        let legacy_latest = if captured_turn.is_none() && active_turn.is_none() {
            unproven_stop_turn_on(tx, &stop)?
        } else {
            None
        };
        let mut marked = std::collections::HashSet::new();
        for turn_id in active_turn
            .into_iter()
            .chain(captured_turn)
            .chain(legacy_latest.as_deref())
        {
            let has_terminal_result =
                load_turn(tx, agent_num, generation, turn_id)?.is_some_and(|turn| {
                    turn.state == core::TurnState::Completed
                        && turn
                            .outcome
                            .and_then(core::TurnOutcome::terminal_status)
                            .is_some()
                });
            if marked.insert(turn_id.to_owned()) && !has_terminal_result {
                mark_stop_turn_unknown_tx(
                    tx, agent_num, generation, command_id, turn_id, now, events,
                )?;
            }
        }
    }
    if let Some(turn_id) = agent.active_turn.as_deref() {
        super::native_events::settle_unfinished_tools_tx(
            tx, &agent, agent_num, turn_id, now, events,
        )?;
    }
    if settlement != StopSettlement::ProvenExit
        && let Some(turn_id) = captured_turn
    {
        settle_owner_interrupted_turn_tx(
            tx,
            (agent_num, generation, turn_id),
            command_id,
            "stopped_by_owner",
            now,
            events,
        )?;
    }
    if agent.state == AgentState::Stopped {
        super::child_cleanup::record_manager_stop_tx(tx, agent_num, &stop, now)?;
        return super::goals::pause_for_stop_tx(tx, agent_num, generation, now, events);
    }
    if agent.state == AgentState::Failed {
        return Ok(());
    }
    for dispatched_id in command_ids_in_state(tx, agent_num, generation, "dispatched")? {
        if dispatched_id == command_id {
            continue;
        }
        let record = load_command_record(tx, &dispatched_id)?.ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "dispatched command disappeared")
        })?;
        if record.command.verb == "stop" {
            continue;
        }
        let prior = record.command.outcome;
        let outcome = context::unknown_claim_outcome(prior.as_ref(), "generation_stopped");
        update_command_state(
            tx,
            &dispatched_id,
            CommandState::Unknown,
            Some(&outcome),
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.unknown",
            Some(agent_num),
            Some(generation),
            &dispatched_id,
            json!({"command_id": dispatched_id, "reason": "generation_stopped"}),
        )?);
    }
    for pending_id in pending_command_ids(tx, agent_num, generation)? {
        if pending_id == command_id {
            continue;
        }
        cancel_pending_command_tx(
            tx,
            agent_num,
            generation,
            &pending_id,
            "generation_stopped",
            now,
            events,
        )?;
    }
    db!(tx.execute(
        "UPDATE agents SET state = 'stopped', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![now, agent_num, generation],
    ));
    super::child_cleanup::record_manager_stop_tx(tx, agent_num, &stop, now)?;
    stale_generation_requests(tx, agent_num, generation)?;
    db!(tx.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![now, agent_num, generation],
    ));
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "agent.stopped",
            "agent",
            Some(agent_num),
            Some(generation),
            json!({"agent_id": agent.id, "command_id": command_id}),
        ),
    )?);
    super::goals::pause_for_stop_tx(tx, agent_num, generation, now, events)?;
    super::native_children::end_native_children_with_parent_tx(
        tx,
        Some((agent_num, generation)),
        now,
        events,
    )
}

fn settle_owner_interrupted_turn_tx(
    tx: &Transaction<'_>,
    (agent_num, generation, turn_id): (i64, i64, &str),
    command_id: &str,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(turn) = load_turn(tx, agent_num, generation, turn_id)? else {
        return Ok(());
    };
    if turn.resolution_source.is_some() {
        return Ok(());
    }
    let unresolved = matches!(
        turn.state,
        core::TurnState::Running | core::TurnState::Unknown
    );
    if unresolved {
        // An Owner stop dispatched after unsolicited loss can prove custody,
        // but it did not interrupt the earlier turn.
        if reason != "stopped_by_owner"
            || !tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM events
                 WHERE agent = ?1 AND generation = ?2 AND kind = 'command.dispatched'
                   AND json_extract(data, '$.command_id') = ?3
                   AND json_extract(data, '$.live_at_dispatch') = 1)",
                    params![agent_num, generation, command_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?
        {
            return Ok(());
        }
    } else if turn.outcome != Some(core::TurnOutcome::Interrupted) {
        return Ok(());
    }
    let changed = db!(tx.execute(
        "UPDATE turns SET state = 'completed', status = 'interrupted_by_owner',
           outcome = 'interrupted', completed_at = COALESCE(completed_at, ?4),
           resolution_source = 'owner'
         WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
        params![agent_num, generation, turn_id, now],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "captured Owner-stopped turn changed before stop settlement",
        ));
    }
    if unresolved {
        super::native_events::rollback_inline_mail_tx(tx, agent_num, generation, turn_id)?;
    }
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "turn.resolved",
            "turn",
            Some(agent_num),
            Some(generation),
            json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "status": "interrupted",
                "resolution_source": "owner",
                "reason": reason,
            }),
        ),
    )?);
    for event in context::settle_ended_turn_context_tx(
        tx,
        agent_num,
        generation,
        turn_id,
        reason != "stopped_by_owner",
        now,
    )? {
        events.push(event.commit(tx, agent_num, generation, now)?);
    }
    Ok(())
}

/// The stored dispatch binding survives teardown clearing the active turn.
/// Legacy stops without a captured ID use only their generation's latest turn.
pub(super) fn unproven_stop_turn_on(
    conn: &Connection,
    record: &CommandRecord,
) -> Result<Option<String>> {
    let (Some(agent), Some(generation)) = (record.target, record.command.generation) else {
        return Ok(None);
    };
    let active: Option<Option<String>> = db!(conn
        .query_row(
            "SELECT active_turn FROM agents WHERE id=?1 AND generation=?2",
            params![agent, generation],
            |row| row.get(0),
        )
        .optional());
    let active = active.flatten();
    let captured = if record.expected_turn_id.is_none() && active.is_none() {
        db!(conn
            .query_row(
                "SELECT turn_id FROM turns WHERE agent=?1 AND generation=?2
                 ORDER BY insertion_seq DESC LIMIT 1",
                params![agent, generation],
                |row| row.get(0),
            )
            .optional())
    } else {
        record.expected_turn_id.clone()
    };
    for turn_id in active.into_iter().chain(captured) {
        let proven = load_turn(conn, agent, generation, &turn_id)?.is_some_and(|turn| {
            turn.state == core::TurnState::Completed
                && turn
                    .outcome
                    .and_then(core::TurnOutcome::terminal_status)
                    .is_some()
        });
        if !proven {
            return Ok(Some(turn_id));
        }
    }
    Ok(None)
}

pub(super) fn defer_stop_turn_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    (agent, generation): (i64, i64),
    turn_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let command_id = &record.command.id;
    if load_agent_by_num(tx, agent)?
        .is_some_and(|current| current.generation == generation && !current.is_terminal())
    {
        transition_lost_tx(
            tx,
            agent,
            generation,
            now,
            "stop_turn_outcome_unproven",
            &super::AgentLossEvidence::default(),
            events,
        )?;
    }
    mark_stop_turn_unknown_tx(tx, agent, generation, command_id, turn_id, now, events)?;
    if record.state == CommandState::Unknown
        && record.command.outcome.as_ref().is_some_and(|outcome| {
            outcome["code"] == "stop_turn_outcome_unproven"
                && outcome["readback_turn_id"] == turn_id
        })
    {
        return Ok(());
    }
    let mut outcome = context::unknown_claim_outcome(
        record.command.outcome.as_ref(),
        "stop_turn_outcome_unproven",
    );
    outcome["code"] = json!("stop_turn_outcome_unproven");
    outcome["readback_turn_id"] = json!(turn_id);
    update_command_state(
        tx,
        command_id,
        CommandState::Unknown,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx, now, "command.unknown", Some(agent), Some(generation), command_id,
        json!({"command_id": command_id, "reason": "stop_turn_outcome_unproven", "turn_id": turn_id}),
    )?);
    Ok(())
}

fn mark_stop_turn_unknown_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    command_id: &str,
    turn_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    coordination::sync_owner_wait_tx(
        tx,
        &turn_recovery::agent_stall_subject(agent_num, generation, turn_id),
        None,
        now,
    )?;
    let changed = db!(tx.execute(
        "UPDATE turns SET state = 'unknown', completed_at = COALESCE(completed_at, ?1)
         WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4 AND state <> 'unknown'",
        params![now, agent_num, generation, turn_id],
    ));
    if changed != 1 {
        return Ok(());
    }
    super::native_events::rollback_inline_mail_tx(tx, agent_num, generation, turn_id)?;
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "turn.unknown",
            "turn",
            Some(agent_num),
            Some(generation),
            json!({
                "command_id": command_id,
                "turn_id": turn_id,
                "reason": "stop_turn_outcome_unproven",
                "where": "store.stop.turn",
                "origin": core::FailureOrigin::Swarm,
                "origin_evidence": "Stop proved exit and reader drain without a native terminal result",
            }),
        ),
    )?);
    Ok(())
}

/// Bind the report to its current subject in the event transaction.
fn bind_attention_event_tx(tx: &Transaction<'_>, data: &mut Value) -> Result<(i64, i64)> {
    let report = AttentionEventBinding::from_event_data(data).ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "attention event data must carry its report",
        )
    })?;
    let agent_id = report
        .agent_id
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "attention report must carry its agent"))?;
    let generation = report.generation.ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "attention report must carry its generation",
        )
    })?;
    let agent_num = parse_agent_id(agent_id)?;
    let current = load_agent_by_num(tx, agent_num)?;
    let Some(current) = current else {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "attention subject Agent is no longer present",
        ));
    };
    if current.generation != generation
        || (current.state == AgentState::Lost
            && report.reason.as_deref() == Some("source_unhealthy")
            && report.phase.as_deref() == Some("incident"))
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "attention evidence targets a stale generation",
        ));
    }
    if let Some(turn_id) = report.turn_id.filter(|turn| !turn.trim().is_empty()) {
        data["turn_id"] = Value::String(turn_id);
    }
    Ok((agent_num, generation))
}

/// An Applied user-event command replays only for the same kind: the caller
/// commits without a new event.
fn applied_user_event_replay(record: &CommandRecord, kind: &str) -> bool {
    record.state == CommandState::Applied
        && record
            .command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("kind"))
            .and_then(Value::as_str)
            == Some(kind)
}

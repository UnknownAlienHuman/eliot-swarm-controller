use super::*;

impl Store {
    /// Record a dispatch decision before the caller performs native I/O. A
    /// dispatched or unknown command is never dispatched again by this method.
    pub fn dispatch(&mut self, id: &str, now: i64) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        if let Some(command) = self.get_command(id)?
            && command.verb == "stop"
            && let Some(target) = command.target.as_deref()
            && let Some(agent) = self.get_agent(target)?
            && let Some(workspace) =
                workspace::pending_workspace_for_stop(&self.connection, &agent)?
        {
            let change = self.request_workspace_cancel(
                id,
                &workspace.start_command_id,
                workspace.target_generation,
                now,
            )?;
            let value = self.get_command(id)?.ok_or_else(|| {
                Error::new(ErrorCode::Internal, "workspace stop command disappeared")
            })?;
            return Ok(Change {
                value,
                events: change.events,
            });
        }
        let result = self.dispatch_inner(id, now, None, None, None, None);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Bind Owner rules and claim next-input context when the send can dispatch.
    pub fn dispatch_with_context(
        &mut self,
        id: &str,
        now: i64,
        render_owner_rules: impl Fn(&OwnerRulesDeliveryView, Option<&str>, &str) -> Result<String>,
    ) -> Result<Change<ContextDispatch>> {
        self.ensure_writer_healthy()?;
        let command = self.get_command(id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("command {id} was not found"))
        })?;
        if command.verb != "send" {
            return Err(Error::new(
                ErrorCode::BadState,
                "context can be claimed only with a send dispatch",
            ));
        }
        let mut input = SendInput::default();
        let send = dispatch::SendDispatch {
            input: &mut input,
            render_owner_rules: &render_owner_rules,
        };
        let result = self.dispatch_inner(id, now, None, None, Some(send), None);
        self.fault_on_persistence_error(&result);
        let change = result?;
        Ok(Change {
            value: ContextDispatch {
                command: change.value,
                input,
            },
            events: change.events,
        })
    }

    /// Append the verified store to an unchanged launch target in the same
    /// transaction that commits its generation, credential and dispatch decision.
    pub fn dispatch_with_native_store_binding(
        &mut self,
        id: &str,
        now: i64,
        expected_agent: &Agent,
        binding: &core::ProfileStoreResult,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result =
            self.dispatch_inner(id, now, Some((expected_agent, binding)), None, None, None);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Dispatch an exact admitted Resume. The same transaction that commits
    /// its new generation freezes current Owner rules unless it is replaying
    /// a proved-unsent FirstInput launch. For an ordinary retained
    /// route, refreshes its pinned executable. A refused dispatch leaves the
    /// previous generation's Owner-rules receipt unchanged.
    pub fn dispatch_resume(
        &mut self,
        id: &str,
        now: i64,
        executable: Option<(&Agent, &core::api::RouteQualificationBinding)>,
        owner_rules: impl Fn(&str) -> Result<Option<OwnerRulesSnapshot>>,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = self.dispatch_inner(id, now, None, executable, None, Some(&owner_rules));
        self.fault_on_persistence_error(&result);
        result
    }

    /// Use the existing command outbox for a qualified idle handoff. Its
    /// authority is internal and never comes from caller-supplied Stop args.
    pub fn submit_harness_upgrade_stop(
        &mut self,
        agent: &Agent,
        qualification: &core::api::RouteQualificationBinding,
        now: i64,
    ) -> Result<Option<Admission>> {
        let Some(current) = self.get_agent(&agent.id)? else {
            return Ok(None);
        };
        if current.generation != agent.generation
            || current.profile_snapshot != agent.profile_snapshot
            || !dispatch::harness_upgrade_idle_on(&self.connection, &current, None)?
        {
            return Ok(None);
        }
        definitions::refreshed_resume_profile_snapshot(&self.connection, &current, qualification)?;
        let mut request = SubmitCommand::new(Ulid::generate().to_string(), "stop");
        request.target = Some(current.id);
        request.expected_generation = Some(current.generation);
        request.args = json!({
            "force": false,
            "qualification": qualification,
            "resume_id": Ulid::generate().to_string(),
        });
        self.submit(dispatch::HARNESS_UPGRADE_PRINCIPAL, request, now)
            .map(Some)
    }

    /// An intervening Owner Stop supersedes the automatic handoff. Read the
    /// latest Stop before testing its principal, generation and custody proof.
    pub fn pending_harness_upgrade_resume(&self, agent: &Agent) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        if agent.observe_only || agent.archived || agent.state != AgentState::Stopped {
            return Ok(None);
        }
        let id: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT id FROM commands WHERE target=?1 AND generation=?2 AND verb='stop'
             ORDER BY rowid DESC LIMIT 1",
                params![parse_agent_id(&agent.id)?, agent.generation],
                |row| row.get(0),
            )
            .optional());
        let Some(id) = id else { return Ok(None) };
        let Some(stop) = self.get_command(&id)? else {
            return Ok(None);
        };
        if stop.principal != dispatch::HARNESS_UPGRADE_PRINCIPAL
            || stop.state != CommandState::Applied
            || !stop.outcome.as_ref().is_some_and(|proof| {
                proof["process_custody_exit_proven"] == true
                    && proof["native_source_drain_proven"] == true
            })
        {
            return Ok(None);
        }
        let Some(resume_id) = stop.args["resume_id"].as_str() else {
            return Ok(None);
        };
        Ok(self
            .get_command(resume_id)?
            .is_none()
            .then(|| resume_id.to_owned()))
    }

    /// Settle a known command result. `unknown` is durable and does not authorize
    /// replay; later exact readback may resolve it to a terminal state.
    pub fn settle(
        &mut self,
        id: &str,
        state: CommandState,
        outcome: Option<Value>,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        if state == CommandState::Applied
            && self
                .get_command(id)?
                .is_some_and(|command| command.verb == "run")
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "a Run is applied only with its atomic fixed child-set commit",
            ));
        }
        let result = self.settle_inner(id, state, outcome, now, false);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Host-only proof that this dispatched start never created an OS child.
    /// Commit failure, source retirement and capacity release atomically.
    pub fn settle_unspawned_start(
        &mut self,
        id: &str,
        outcome: Value,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = self.settle_inner(id, CommandState::Failed, Some(outcome), now, true);
        self.fault_on_persistence_error(&result);
        result
    }
}

impl Store {
    /// Record the Host's proof of reader drain, then
    /// release the generation if the OS source has already closed; otherwise
    /// the OS-source closure releases it later. Closing sources or marking an
    /// Agent lost is not sufficient by itself, and missing facts never fail
    /// Host settlement.
    pub fn record_owned_reader_drained(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent_num = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "owned-exit Agent was not found"))?;
            observer::require_controlled(&current)?;
            if generation <= 0 || generation > current.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "owned-exit generation does not exist",
                ));
            }
            capacity::record_owned_reader_drain_tx(&tx, agent_num, generation, now)?;
            let events = capacity::release_owned_exit_event_tx(
                &tx,
                agent_num,
                generation,
                "owned_control_exit",
                now,
            )?
            .into_iter()
            .collect();
            commit_transaction(tx, &self.write_faulted).map(|()| events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Explicit Owner/host assertion that a generation is lost: the only path
    /// that records `owner_marked_lost`. Daemon telemetry of a spontaneous
    /// exit passes its truthful cause through `mark_lost_with_exit` instead.
    pub fn mark_lost(&mut self, agent: &str, generation: i64, now: i64) -> Result<Vec<Event>> {
        self.mark_lost_with_exit(
            agent,
            generation,
            now,
            core::OWNER_MARKED_LOST_REASON,
            &AgentLossEvidence::default(),
        )
    }

    /// Mark an agent generation lost with its process exit evidence: the
    /// numeric exit code, the Windows NTSTATUS hex for crash statuses, and
    /// the bounded redacted stderr tail, and any separately classified
    /// origin and evidence. The truthful loss
    /// cause is recorded on `agent.lost`, the open turn's `turn.unknown`,
    /// and the dispatched commands' `command.unknown`.
    pub fn mark_lost_with_exit(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        reason: &str,
        evidence: &AgentLossEvidence,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.mark_lost_inner(agent, generation, now, reason, evidence);
        self.fault_on_persistence_error(&result);
        result
    }

    fn mark_lost_inner(
        &mut self,
        agent: &str,
        generation: i64,
        now: i64,
        reason: &str,
        evidence: &AgentLossEvidence,
    ) -> Result<Vec<Event>> {
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let current = load_agent_by_num(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
        })?;
        if current.generation != generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!("Agent {agent} is at generation {}", current.generation),
            ));
        }
        let mut events = Vec::new();
        lifecycle::transition_lost_tx(
            &tx,
            agent_num,
            generation,
            now,
            reason,
            evidence,
            &mut events,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }
}

/// Evidence bound to one confirmed generation loss. The stderr tail and
/// origin evidence have already passed the host's redaction policy.
#[derive(Default)]
pub struct AgentLossEvidence {
    pub exit: Option<eliot_core::ProcessExit>,
    pub stderr_tail: Option<String>,
    pub origin: Option<eliot_core::FailureOrigin>,
    pub origin_evidence: Option<String>,
}

pub(crate) fn cancel_pending_command_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    command_id: &str,
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let outcome = json!({"reason": reason});
    update_command_state(
        tx,
        command_id,
        CommandState::Cancelled,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.cancelled",
        Some(agent),
        Some(generation),
        command_id,
        json!({"command_id": command_id, "reason": reason}),
    )?);
    Ok(())
}

pub(super) fn cancel_unstarted_launch_input(
    tx: &Transaction<'_>,
    command_id: &str,
    agent_num: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(linked) = load_linked_command(tx, command_id)? else {
        return Ok(());
    };
    let linked = load_command_record(tx, &linked.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "linked launch input disappeared",
        )
    })?;
    if linked.target != Some(agent_num) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "linked launch input no longer matches its exact parent",
        ));
    }
    if !matches!(linked.state, CommandState::Accepted | CommandState::Queued) {
        return Ok(());
    }
    let outcome = json!({"reason": "launch_not_dispatched", "native_dispatched": false});
    update_command_state(
        tx,
        &linked.command.id,
        CommandState::Cancelled,
        Some(&outcome),
        None,
        now,
    )?;
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.cancelled",
        Some(agent_num),
        linked.command.generation,
        &linked.command.id,
        json!({"command_id": linked.command.id, "outcome": outcome}),
    )?);
    Ok(())
}

pub(crate) fn command_ids_in_state(
    connection: &Connection,
    agent: i64,
    generation: i64,
    state: &str,
) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND state = ?3
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation, state], |row| row.get(0))
        .map_err(sql_error!())?;
    let mut ids = Vec::new();
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    Ok(ids)
}

pub(crate) fn pending_command_ids(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND state IN ('accepted', 'queued')
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| row.get(0))
        .map_err(sql_error!())?;
    let mut ids = Vec::new();
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    Ok(ids)
}

pub(crate) fn terminalize_generation_commands(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    reason: &str,
    preserve_dispatched_stop: bool,
) -> Result<Vec<native_events::PendingCommandEvent>> {
    let mut statement = tx
        .prepare(
            "SELECT id, verb, outcome FROM commands
             WHERE target = ?1 AND generation = ?2 AND state = 'dispatched'
             ORDER BY created_at, rowid",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut dispatched = Vec::new();
    for row in rows {
        dispatched.push(row.map_err(sql_error!())?);
    }
    drop(statement);
    for (id, verb, encoded_outcome) in dispatched {
        // A committed session.ended boundary proves the session stopped, but it
        // does not bind that end to an in-flight stop RPC. Keep a dispatched
        // stop pending for its exact agent.stop reply. Generic loss/restart
        // paths do not set this flag and continue to settle dispatched stops
        // as unknown.
        if preserve_dispatched_stop && verb == "stop" {
            continue;
        }
        let previous = encoded_outcome.as_deref().map(decode_json).transpose()?;
        let outcome = context::unknown_claim_outcome(previous.as_ref(), reason);
        update_command_state(tx, &id, CommandState::Unknown, Some(&outcome), None, now)?;
    }
    let mut context_events = Vec::new();
    let safe_point_steers =
        load_agent_by_num(tx, agent)?.is_some_and(|agent| agent.steers_at_turn_safe_point());
    for id in pending_command_ids(tx, agent, generation)? {
        if handoff::held_successor_tx(tx, &id)? {
            continue;
        }
        // A restart preparation owns parked input across the session end:
        // sealing then adoption promotes it, while cancellation and recovery
        // settle it. Cancelling here would lose an update-parked SEND.
        if restart_queue::is_parked(tx, &id)? {
            continue;
        }
        let mut outcome = json!({"reason": reason});
        let record = load_command_record(tx, &id)?;
        if let Some(record) = record.filter(|record| {
            record.command.verb == "inject" || (safe_point_steers && record.command.verb == "steer")
        }) {
            if record.command.verb == "inject" {
                outcome["delivery"] = json!("cancelled");
                if record
                    .command
                    .outcome
                    .is_some_and(|value| value["delivery"] == "moved")
                {
                    outcome["moved"] = json!(true);
                }
            }
            context_events.push(native_events::PendingCommandEvent {
                command_id: id.clone(),
                state: CommandState::Cancelled,
                data: json!({"command_id": id, "state": "cancelled", "outcome": outcome}),
            });
        }
        update_command_state(tx, &id, CommandState::Cancelled, Some(&outcome), None, now)?;
    }
    Ok(context_events)
}

#[cfg(test)]
#[test]
fn harness_upgrade_resume_requires_latest_proven_unconsumed_stop() {
    crate::store_regression_tests::register_test_harness_metadata();
    let root = std::env::temp_dir().join(format!("swarm-harness-upgrade-{}", Ulid::generate()));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("eliot.db");
    let store = Store::open(&path).unwrap();
    let readers = crate::ProjectionReaders::new(path);
    store.connection.execute_batch(
        "INSERT INTO agents(id,generation,project,harness,profile,profile_snapshot,
             native_scope,native_ref,state,origin,observe_only,token,parent,root,depth,
             control,created_at,updated_at,chat,project_scope)
         VALUES (1,1,'fixture','fixture','fixture','{}','fixture','fixture',
             'stopped','native',0,NULL,NULL,NULL,0,'self',10,10,0,'fixture'),
                (2,1,'fixture','fixture','fixture','{}','fixture','fixture2',
             'stopped','native',0,NULL,NULL,NULL,0,'self',10,10,0,'fixture');",
    ).unwrap();
    let candidates = || {
        readers.read(|reader| {
            let (page, _) = reader.list_harness_upgrade_resume_agents(None, 16)?;
            let mut ids = Vec::new();
            for agent in page {
                ids.push((agent.id.clone(), reader.pending_harness_upgrade_resume(&agent)?));
            }
            Ok(ids)
        }).unwrap()
    };
    assert!(candidates().is_empty());
    let applied = json!({
        "process_custody_exit_proven": true,
        "native_source_drain_proven": true
    });
    let incomplete = json!({
        "process_custody_exit_proven": true,
        "native_source_drain_proven": false
    });
    for (target, id, resume, proof) in [
        (1, "stop1", "resume1", &incomplete),
        (2, "stop2", "resume2", &applied),
    ] {
        store.connection.execute(
            "INSERT INTO commands(id,principal,method,payload_digest,target,generation,verb,
                 args,state,outcome,created_at,updated_at,config_revision)
             VALUES (?1,?2,'command.submit',zeroblob(32),?3,1,'stop',?4,'applied',?5,10,10,0)",
            params![id, dispatch::HARNESS_UPGRADE_PRINCIPAL, target,
                json!({"resume_id": resume}).to_string(), proof.to_string()],
        ).unwrap();
    }
    assert_eq!(candidates(), vec![
        ("a1".to_owned(), None),
        ("a2".to_owned(), Some("resume2".to_owned())),
    ]);
    store.connection.execute(
        "UPDATE commands SET outcome=?1 WHERE id='stop1'",
        [applied.to_string()],
    ).unwrap();
    let snapshot = readers.snapshot().unwrap();
    let agent = snapshot.get_agent("a1").unwrap().unwrap();
    assert_eq!(
        snapshot.pending_harness_upgrade_resume(&agent).unwrap().as_deref(),
        Some("resume1"),
    );
    store.connection.execute_batch(
        "INSERT INTO commands(id,principal,method,payload_digest,target,generation,verb,
             args,state,created_at,updated_at,config_revision)
         VALUES ('owner-stop','owner','command.submit',zeroblob(32),1,1,'stop','{}','accepted',10,10,0),
                ('resume2','owner','command.submit',zeroblob(32),2,1,'resume','{}','accepted',10,10,0);",
    ).unwrap();
    // The committed projection can be stale. The exact selector used again
    // under admission rejects the newer Owner Stop and the consumed Resume.
    assert_eq!(
        snapshot.pending_harness_upgrade_resume(&agent).unwrap().as_deref(),
        Some("resume1"),
    );
    assert_eq!(store.pending_harness_upgrade_resume(&agent).unwrap(), None);
    assert_eq!(candidates(), vec![("a1".to_owned(), None), ("a2".to_owned(), None)]);
    drop(snapshot);
    drop(readers);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

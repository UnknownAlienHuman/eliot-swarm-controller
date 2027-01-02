use super::native_events::{persist_effects, verified_native_event_cause_tx};
use super::*;

pub const CLOSED_SOURCE_BATCH_LOCATION: &str = "store.source_batch.closed";
use eliot_core::ErrorCode;
const NATIVE_FIELD_REFUSED: &str = "source.native_field_refused";
const UNCONFIRMED_STREAM: &str = "The native event source could not confirm event delivery";

pub(super) fn require_stream_input(
    connection: &Connection,
    agent: &Agent,
    agent_num: i64,
) -> Result<()> {
    if core::api::HarnessCapabilities::of(&agent.harness).stream_failure_closes_input
        && let Some(refusal) = stream_input_refusal(connection, agent_num, agent.generation)?
    {
        return Err(refusal);
    }
    Ok(())
}

pub(super) fn stream_input_refusal(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<Error>> {
    let reason = connection
        .query_row(
            "SELECT COALESCE(json_extract(e.data, '$.reason'), ?3)
         FROM source_state s LEFT JOIN events e ON e.seq = s.gap_seq
         WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
           AND s.state = 'open' AND s.health = 'error'",
            params![agent, generation, UNCONFIRMED_STREAM],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(sql_error!())?;
    Ok(reason.map(|reason| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            stream_input_message(agent, &reason),
        )
    }))
}

fn stream_input_message(agent: i64, reason: &str) -> String {
    let id = format_agent_id(agent);
    format!(
        "Agent {id} is not accepting input. {reason}. Run `swarm stop {id}` and `swarm resume {id} \"<new input>\"`."
    )
}

pub(super) fn stream_input_notice(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<Event> {
    let message = stream_input_refusal(tx, agent, generation)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "input closed without a source error",
            )
        })?
        .message;
    insert_daemon_event(
        tx,
        now,
        "x.user.notify",
        "daemon",
        Some(agent),
        Some(generation),
        json!({
            "title": "Agent input unavailable", "message": message.as_str(),
        }),
    )
}

/// The journal and Store share the same sanitized source facts. Only the
/// attached path (no producer journal) prepares them on the host.
pub struct PreparedSourceBatch {
    batch: SourceBatch,
    pub(super) digest: [u8; 32],
    refused: Vec<usize>,
    permission_refusal: Option<core::PermissionRefusal>,
}

impl PreparedSourceBatch {
    pub fn new(
        batch: SourceBatch,
        digest: [u8; 32],
        refused: Vec<usize>,
        permission_refusal: Option<core::PermissionRefusal>,
    ) -> Self {
        Self {
            batch,
            digest,
            refused,
            permission_refusal,
        }
    }

    pub fn as_batch(&self) -> &SourceBatch {
        &self.batch
    }
}

fn source_agent(
    tx: &Transaction<'_>,
    producer: (&str, i64),
    id: &str,
    generation: i64,
    source: &str,
) -> Result<(i64, Agent)> {
    let num = parse_agent_id(id)?;
    let agent = load_agent_by_num(tx, num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent not found"))?;
    if producer.0 != id {
        native_children::require_grant(tx, producer.0, producer.1, &agent, generation, source)?;
    } else if generation != producer.1 || agent.generation != generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "source generation changed",
        ));
    } else {
        observer::require_controlled(&agent)?;
    }
    Ok((num, agent))
}

fn families_on(tx: &Connection, agent: i64, generation: i64, source: &str) -> Result<Vec<String>> {
    let mut statement = db!(tx.prepare_cached(
        "SELECT family FROM source_owners
        WHERE agent=?1 AND generation=?2 AND source=?3 ORDER BY family"
    ));
    let rows = db!(statement.query_map(params![agent, generation, source], |row| row.get(0)));
    Ok(db!(rows.collect::<rusqlite::Result<_>>()))
}

pub(super) fn provider_response_route_event_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    terminal: &core::NativeEvent,
    terminal_source: &str,
    terminal_seq: i64,
    now: i64,
) -> Result<Option<Event>> {
    if agent.observe_only || terminal.kind != "turn.completed" {
        return Ok(None);
    }
    let cyber = terminal.data["outcome"] == "failure"
        && terminal.data["native_error"]["code"] == core::CYBER_POLICY_REFUSAL;
    let kind = if cyber {
        super::switch::PROVIDER_CYBER_POLICY_REFUSED
    } else if core::api::HarnessCapabilities::of(&agent.harness).provider_response_withholding {
        match terminal.data["outcome"].as_str() {
            Some("success") => {
                return super::switch::provider_response_restored_event_tx(
                    tx,
                    agent,
                    terminal,
                    terminal_seq,
                    now,
                );
            }
            Some("failure") => "provider.response_withheld",
            _ => return Ok(None),
        }
    } else {
        return Ok(None);
    };
    let Some(turn_id) = terminal.data["turn_id"]
        .as_str()
        .filter(|id| !id.is_empty())
    else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    // Backfill may omit the Eliot command. Read it from the exact turn's
    // persisted binding and require any supplied command to agree.
    let task_command: Option<String> = tx
        .query_row(
            "SELECT c.id FROM turns t JOIN commands c ON c.id = t.start_command_id
                 WHERE t.agent = ?1 AND t.generation = ?2 AND t.turn_id = ?3
                   AND (?4 IS NULL OR c.id = ?4) AND t.state = 'completed'
                   AND t.outcome = 'failure'
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                   AND c.target = ?1 AND c.generation = ?2 AND c.verb = 'send'
                   AND c.turn_id = ?3 AND c.state = 'applied'
                   AND (SELECT COUNT(*) FROM turns bound
                        WHERE bound.agent = ?1 AND bound.generation = ?2
                          AND bound.start_command_id = c.id) = 1
                   AND NOT EXISTS(
                       SELECT 1 FROM events e WHERE e.agent = ?1 AND e.generation = ?2 AND e.kind = ?5
                         AND (json_extract(e.data, '$.turn_id') = ?3
                              OR (?5='provider.response_withheld' AND json_extract(e.data, '$.task_command') = c.id))
                   )",
            params![agent_num,agent.generation,turn_id,terminal.data["command_id"].as_str(),kind],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(task_command) = task_command else {
        return Ok(None);
    };
    let mut data = json!({
        "turn_id": turn_id,
        "task_command": task_command,
        "profile": agent.profile,
        "terminal_source": terminal_source,
    });
    if cyber {
        data["route_id"] =
            agent.profile_snapshot[core::AcceptedRouteBinding::SNAPSHOT_FIELD]["route_id"].clone();
        data["code"] = json!(core::CYBER_POLICY_REFUSAL);
        data["message"] = json!(
            terminal.data["native_error"]["message"]
                .as_str()
                .map(|m| core::bound_chars(m, 1024))
        );
    } else {
        let Ok(fact) = serde_json::from_value::<core::api::ProviderResponseWithheldFact>(
            terminal.data["provider_response_withheld_fact"].clone(),
        ) else {
            return Ok(None);
        };
        data["route_key"] = json!(core::provider_response_route_key(&agent.profile_snapshot));
        data["detection"] = json!(fact.detection);
        if let Some(reset_at) = fact.reset_at.filter(|reset| *reset >= 0) {
            data["reset_at"] = json!(reset_at);
        }
    }
    insert_daemon_event(
        tx,
        now,
        kind,
        "provider",
        Some(agent_num),
        Some(agent.generation),
        data,
    )
    .map(Some)
}

fn is_workflow_child(event: &NativeEvent) -> bool {
    event.kind == core::NATIVE_WARNING_EVENT && event.data["code"] == core::MUSE_WORKFLOW_CHILD_CODE
}

fn workflow_child_parent(event: &NativeEvent) -> Option<(String, String)> {
    let observation = serde_json::from_str(event.data["message"].as_str()?).ok()?;
    let (session, turn) = core::workflow_child_parent(&observation).ok()?;
    core::NativeWarning::validate_data(&event.data, Some(session)).ok()?;
    Some((session.to_owned(), turn.to_owned()))
}

fn unclassified_workflow_child(data: &mut Value) {
    data["code"] = json!("muse_workflow_child_unclassified");
    data["message"] = json!("Muse workflow child has no proven parent under this Agent scope");
}

impl Store {
    /// Project the current stream gate without changing native turn state.
    pub fn agent_input_state(&self, agent: &Agent) -> Result<AgentState> {
        self.input_state(
            agent.state,
            &agent.harness,
            parse_agent_id(&agent.id)?,
            agent.generation,
        )
    }

    pub(super) fn input_state(
        &self,
        state: AgentState,
        harness: &str,
        agent: i64,
        generation: i64,
    ) -> Result<AgentState> {
        let stream_refused = stream_input_refusal(&self.connection, agent, generation)?.is_some();
        Ok(core::liveness::input_state(
            state,
            core::api::HarnessCapabilities::of(harness).stream_failure_closes_input,
            stream_refused,
        ))
    }
    /// Validate an exact stream sample. Active-turn samples remain in the
    /// Monitor cache; only an idle sample can refresh the retained projection.
    pub fn put_session_usage_sample(
        &mut self,
        agent: &str,
        generation: i64,
        turn_id: Option<&str>,
        mut usage: core::SessionUsage,
        now: i64,
    ) -> Result<core::SessionUsage> {
        self.ensure_committed_reads()?;
        if generation < 1 || now < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid session usage sample binding",
            ));
        }
        usage.retain_valid_context();
        usage.observed_at.get_or_insert(now);
        let agent_num = parse_agent_id(agent)?;
        let previous = load_agent_by_num(&self.connection, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "session usage Agent was not found"))?;
        if previous.generation != generation || previous.is_terminal() {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "session usage generation is not live",
            ));
        }
        if previous.active_turn.as_deref() != turn_id {
            return Err(Error::new(
                ErrorCode::StaleTurn,
                "session usage sample does not match the active turn",
            ));
        }
        let stream_owns_session: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(
                SELECT 1 FROM source_state s
                JOIN source_owners o ON o.agent = s.agent AND o.generation = s.generation
                WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
                  AND s.state = 'open' AND o.family = 'session' AND o.source = 'stream'
             )",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !stream_owns_session {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "session usage sample has no open stream binding",
            ));
        }
        if turn_id.is_some() {
            return Ok(usage);
        }

        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let snapshot = native_events::persist_session_usage_snapshot(
                &tx, agent_num, generation, now, &usage, &previous,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            decode_session_usage(&snapshot, &previous.harness)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn latest_stream_gap(&self, agent: &str, generation: i64) -> Result<Option<Event>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT e.seq, e.ts, e.kind, e.agent, e.generation, e.source, e.native_id,
                        e.data, e.subject, e.cause
                 FROM source_state s JOIN events e ON e.seq = s.gap_seq
                 WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
                   AND e.agent = s.agent AND e.generation = s.generation AND e.kind = 'source.gap'",
                params![agent_num, generation],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?
            .map(event_from_record)
            .transpose()
    }

    /// Safe diagnostic source views; controlled plugin acknowledgements retain
    /// their separate current-generation authorization in read_source_state.
    pub fn list_source_states(&self, agent: &str, generation: i64) -> Result<Vec<Value>> {
        let agent_num = parse_agent_id(agent)?;
        let current = self
            .load_snapshot_agent(agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "source-state Agent was not found"))?;
        let pending = generation > current.generation;
        if generation < 0
            || pending
                && workspace::load_workspace(&self.connection, agent_num)?
                    .is_none_or(|workspace| workspace.target_generation != generation)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "source-state generation is neither retained nor the exact preparation target",
            ));
        }
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT source FROM source_state WHERE agent = ?1 AND generation = ?2
             AND (?3 = 0 OR source = 'workspace_process') ORDER BY source LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, pending, MAX_PAGE_ENTRIES as i64 + 1],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let names = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        if names.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source-state view exceeds row bound",
            ));
        }
        let owners = source_handoff::owner_bindings(&self.connection, agent_num, generation)?;
        let mut views = Vec::new();
        for source in names {
            let (mut view, _) = self.source_view(agent, agent_num, generation, &source)?;
            view["owners"] = json!(
                owners
                    .iter()
                    .filter(|owner| owner.source == source)
                    .collect::<Vec<_>>()
            );
            views.push(view);
        }
        if encode_json(&views)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source-state view exceeds byte bound",
            ));
        }
        Ok(views)
    }

    /// Read the bounded source projection and its latest durable acknowledgements.
    pub fn read_source_state(
        &self,
        agent: &str,
        generation: i64,
        source: &str,
    ) -> Result<serde_json::Value> {
        require_nonempty(source, "source")?;
        let agent_num = parse_agent_id(agent)?;
        let current_generation = load_agent_record(&self.connection, agent_num)?
            .map(|record| record.generation)
            .ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
            })?;
        if current_generation != generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!("Agent {agent} is at generation {current_generation}"),
            ));
        }
        self.source_state_view(agent, agent_num, generation, source)
    }

    /// A resume that never spawned leaves the native session on its predecessor.
    /// Walk only exact, definitively unspawned resume commands to find its stream.
    pub fn read_resume_stream(&self, agent: &Agent) -> Result<(i64, Value)> {
        let agent_num = parse_agent_id(&agent.id)?;
        let mut generation = agent.generation;
        let mut refused = self
            .connection
            .prepare_cached(
                "SELECT EXISTS (
                    SELECT 1 FROM commands c
                    WHERE c.target = ?1 AND c.generation = ?2 AND c.verb = 'resume'
                      AND c.state = 'failed' AND json_extract(c.outcome, '$.unspawned_start') = 1
                      AND EXISTS (
                          SELECT 1 FROM events e
                          WHERE e.agent = c.target AND e.generation = c.generation
                            AND e.kind = 'agent.starting' AND e.source = 'daemon'
                            AND json_extract(e.data, '$.command_id') = c.id))",
            )
            .map_err(sql_error!())?;
        while generation > 1
            && refused
                .query_row(params![agent_num, generation], |row| row.get::<_, bool>(0))
                .map_err(sql_error!())?
        {
            generation -= 1;
        }
        let source = self.source_state_view(&agent.id, agent_num, generation, "stream")?;
        Ok((generation, source))
    }

    fn source_view(
        &self,
        agent: &str,
        agent_num: i64,
        generation: i64,
        source: &str,
    ) -> Result<(Value, SourceStateRecord)> {
        let state = load_source_state(&self.connection, agent_num, generation, source)?
            .ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
            })?;
        let ack = state
            .last_batch_ack
            .as_deref()
            .map(decode_json)
            .transpose()?
            .unwrap_or_default();
        let families = families_on(&self.connection, agent_num, generation, source)?;
        Ok((
            json!({
                "agent_id": agent, "generation":generation, "source":source, "families":families,
                "state":state.state,"health":state.health,"cursor":state.cursor,"last_store_seq":state.last_store_seq,
                "last_batch_id":state.last_batch_id,"last_batch_first_seq":ack["first_seq"],"last_batch_last_seq":ack["last_seq"],
                "gap_id":state.gap_id,"gap_from":state.gap_from,"gap_to":state.gap_to,"gap_seq":state.gap_seq,
            }),
            state,
        ))
    }

    fn source_state_view(
        &self,
        agent: &str,
        agent_num: i64,
        generation: i64,
        source: &str,
    ) -> Result<Value> {
        let (mut view, state) = self.source_view(agent, agent_num, generation, source)?;

        view["last_batch_digest"] = json!(state.last_batch_digest);
        view["gap_digest"] = json!(state.gap_digest);
        view["last_handoff_digest"] = json!(state.last_handoff_digest);
        view["last_handoff"] = state
            .last_handoff
            .as_deref()
            .map(decode_json)
            .transpose()?
            .unwrap_or_default();
        view["owners"] = json!(source_handoff::owner_bindings(
            &self.connection,
            agent_num,
            generation
        )?);
        view["observer_ready"] = Value::Bool(false);
        if encode_json(&view)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source state exceeds 900 KiB",
            ));
        }
        Ok(view)
    }

    pub fn record_source_gap(
        &mut self,
        producer: (&str, i64),
        mut gap: SourceGap,
        health: Option<&str>,
        now: i64,
    ) -> Result<Change<SourceGapAck>> {
        self.commit_source_batch(|tx| {
            require_nonempty(&gap.gap_id, "gap_id")?;
            require_nonempty(&gap.reason, "reason")?;
            let (num, agent) =
                source_agent(tx, producer, &gap.agent_id, gap.generation, &gap.source)?;
            let source =
                load_source_state(tx, num, gap.generation, &gap.source)?.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
                })?;
            if source.gap_id.as_ref() == Some(&gap.gap_id)
                && let Some(seq) = source.gap_seq
            {
                return Ok(Change {
                    value: SourceGapAck {
                        gap_id: gap.gap_id,
                        seq,
                    },
                    events: vec![],
                });
            }
            if source.state != "open" {
                return Err(Error::new(ErrorCode::SourceIntegrity, "source is closed"));
            }
            let owned = families_on(tx, num, gap.generation, &gap.source)?;
            if health == Some("stale") {
                gap.families.retain(|family| owned.contains(family));
                if gap.families.is_empty() {
                    gap.families = owned;
                }
            } else if gap.families.iter().any(|family| !owned.contains(family)) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "source does not own gap family",
                ));
            }
            if gap.families.is_empty() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "source gap must name an owned family",
                ));
            }
            gap.families.sort_unstable();
            gap.families.dedup();
            let event = append_gap(tx, num, &gap, now)?;
            let value = SourceGapAck {
                gap_id: gap.gap_id,
                seq: event.seq,
            };
            let mut events = vec![event];
            let gate = gap.source == "stream"
                && core::api::HarnessCapabilities::of(&agent.harness).stream_failure_closes_input;
            let close = health == Some("error")
                && gate
                && gap.agent_id == producer.0
                && ["session", "turn", "message", "tool", "request"]
                    .iter()
                    .all(|f| gap.families.iter().any(|name| name == f));
            if close && source.health != "error" {
                events.push(observer_live::update_open_source_health(
                    tx,
                    num,
                    gap.generation,
                    &gap.source,
                    "error",
                    now,
                )?);
                events.push(stream_input_notice(tx, num, gap.generation, now)?);
            } else if health == Some("stale")
                && source.health != "stale"
                && !(gate && source.health == "error")
            {
                events.push(observer_live::update_open_source_health(
                    tx,
                    num,
                    gap.generation,
                    &gap.source,
                    "stale",
                    now,
                )?);
            }
            Ok(Change { value, events })
        })
    }

    pub fn put_batch(
        &mut self,
        producer: (&str, i64),
        batch: PreparedSourceBatch,
        now: i64,
    ) -> Result<Change<BatchAck>> {
        self.commit_source_batch(|tx| Self::put_batch_tx(tx, producer, batch, now))
    }

    pub(super) fn commit_source_batch<T>(
        &mut self,
        write: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!(@ "BEGIN IMMEDIATE"))?;
            let receipt = write(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(receipt)
        })()
        .map_err(source_batch_error);
        self.fault_on_persistence_error(&result);
        result
    }

    fn put_batch_tx(
        tx: &Transaction<'_>,
        producer: (&str, i64),
        mut prepared: PreparedSourceBatch,
        now: i64,
    ) -> Result<Change<BatchAck>> {
        let batch = &prepared.batch;
        let observed = producer.0 != batch.agent_id;
        let (agent_num, projection) = source_agent(
            tx,
            producer,
            &batch.agent_id,
            batch.generation,
            &batch.source,
        )?;
        let source = load_source_state(tx, agent_num, batch.generation, &batch.source)?
            .ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
            })?;
        if source.last_batch_id.as_ref() == Some(&batch.batch_id) && source.cursor == batch.cursor {
            let mut ack: BatchAck =
                serde_json::from_str(source.last_batch_ack.as_deref().unwrap_or_default())
                    .map_err(|_| {
                        Error::new(ErrorCode::SourceIntegrity, "missing source acknowledgement")
                    })?;
            ack.native_wake_cancel = ack
                .native_wake_cancel
                .filter(|c| projection.active_turn.as_ref() == Some(&c.turn_id));
            return Ok(Change::without_events(ack));
        }
        // Older Runtime journals have no stream cursor. New producers number
        // batches independently for each Agent, including observed children.
        let expected = source
            .cursor
            .as_deref()
            .unwrap_or("0")
            .parse::<u64>()
            .ok()
            .and_then(|n| n.checked_add(1))
            .map(|n| n.to_string());
        let result = if source.state != "open" {
            Err(Error::new(ErrorCode::SourceIntegrity, "source is closed")
                .with_where(CLOSED_SOURCE_BATCH_LOCATION))
        } else if projection.is_terminal() {
            Err(Error::new(
                ErrorCode::BadState,
                "native events target a terminal Agent",
            ))
        } else if source.last_batch_id.as_ref() == Some(&batch.batch_id)
            || match &batch.cursor {
                None => source.cursor.is_some(),
                Some(_) => batch.cursor != expected,
            }
        {
            Err(Error::new(
                ErrorCode::SourceIntegrity,
                "source batch is not next",
            ))
        } else {
            Self::apply_batch_tx(tx, agent_num, projection, observed, &mut prepared, now)
        };
        result.map_err(|mut error| {
            let expected = expected.as_deref().unwrap_or("none");
            let received = prepared.batch.cursor.as_deref().unwrap_or("none");
            error.message.insert_str(
                0,
                &format!("source cursor expected {expected}, received {received:.64}: "),
            );
            error
        })
    }

    fn apply_batch_tx(
        tx: &Transaction<'_>,
        agent_num: i64,
        mut projection: Agent,
        observed: bool,
        prepared: &mut PreparedSourceBatch,
        now: i64,
    ) -> Result<Change<BatchAck>> {
        let batch = &mut prepared.batch;
        require_nonempty(&batch.batch_id, "batch_id")?;
        let event_count = batch.events.len();
        if event_count == 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native batch must contain an event",
            ));
        }
        if event_count > MAX_PAGE_ENTRIES
            || encode_json(batch)?.len() > core::limits::MAX_SOURCE_BATCH_BYTES
        {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "native batch exceeds 1,000 events or 900 KiB",
            ));
        }
        let owners = families_on(tx, agent_num, batch.generation, &batch.source)?;
        let mut ack = BatchAck {
            first_seq: 0,
            last_seq: 0,
            cursor: batch.cursor.clone(),
            dropped_unclassified: 0,
            refused_native_fields: std::mem::take(&mut prepared.refused),
            permission_refusal: prepared.permission_refusal.take(),
            native_wake_cancel: None,
        };
        let mut committed_events = Vec::with_capacity(event_count);
        let mut command_events = Vec::new();
        let mut provider_events = Vec::new();
        for (index, mut published) in std::mem::take(&mut batch.events).into_iter().enumerate() {
            if ack.refused_native_fields.binary_search(&index).is_ok() {
                committed_events.push(insert_daemon_event(
                    tx,
                    now,
                    NATIVE_FIELD_REFUSED,
                    "source",
                    Some(agent_num),
                    Some(batch.generation),
                    published.data,
                )?);
                continue;
            }
            let Ok(family) = family_for_kind(&published.kind) else {
                ack.dropped_unclassified += 1;
                continue;
            };
            if published.kind == core::UNCLASSIFIED_NATIVE_EVENT {
                ack.dropped_unclassified += 1;
                continue;
            }
            require_nonempty(&published.native_id, "native_id")?;
            if !owners.iter().any(|owner| owner == family) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("source does not own family {family}"),
                ));
            }
            if published.data.get("native_wake_cancel").is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "native wake cancellation is assigned by Store",
                ));
            }
            if observed {
                if published.kind == "session.ready"
                    && (published.data["native_scope"].as_str()
                        != projection.native_scope.as_deref()
                        || published.data["native_ref"].as_str()
                            != projection.native_ref.as_deref())
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "native child readiness named another subject",
                    ));
                }
                if !published.data.is_object()
                    || ["command_id", "cause", "request_id"]
                        .iter()
                        .any(|key| published.data.get(*key).is_some())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "observed facts cannot settle local commands or requests",
                    ));
                }
            }
            if published.kind == "turn.completed"
                && let Some(data) = published.data.as_object_mut()
            {
                data.remove("worktree");
                data.remove("project_check");
            }
            if !observed
                && batch.source == "stream"
                && published.kind == "turn.started"
                && published.data["native_trigger"].is_string()
                && published.data["command_id"].is_null()
                && let Some(turn_id) = published.data["turn_id"].as_str()
                && let Some(cancellation) =
                    native_events::native_wake_cancellation(tx, agent_num, &projection, turn_id)?
            {
                published.data["native_wake_cancel"] = json!(cancellation);
                ack.native_wake_cancel = Some(cancellation);
            } else if is_workflow_child(&published) {
                let parent = if let Some((session, turn)) = workflow_child_parent(&published) {
                    projection.native_ref.as_deref() == Some(session.as_str())
                        && load_turn(tx, agent_num, batch.generation, &turn)?.is_some()
                } else {
                    false
                };
                if !parent {
                    unclassified_workflow_child(&mut published.data);
                }
            }
            let native_event = &published;
            if native_event.kind == "turn.usage" {
                native_events::persist_late_turn_usage(
                    tx,
                    agent_num,
                    batch.generation,
                    &batch.source,
                    native_event,
                )?;
            }
            if !observed {
                validate_resume_ready_subject_tx(
                    tx,
                    &projection,
                    agent_num,
                    batch.generation,
                    native_event,
                )?;
            }
            let (mut next, effects) = if observed {
                observer_live::persist_turn_fact(tx, &projection, native_event, now)?;
                (projection.clone(), Vec::new())
            } else {
                core::apply(&projection, native_event, now)?
            };
            // Session closure retires the native binding. The open stop still
            // owns final generation settlement from turn and custody evidence.
            if !observed
                && native_event.kind == "session.ended"
                && has_in_flight_stop_tx(tx, agent_num, batch.generation)?
            {
                next.state = core::AgentState::Lost;
            }
            if !observed
                && event_count == 1
                && published.kind == core::NATIVE_WARNING_EVENT
                && published
                    .native_id
                    .starts_with(core::NATIVE_WARNING_CONTENT_PREFIX)
                && let Some(seq) = merge_warning(tx, agent_num, batch, native_event)?
            {
                ack.first_seq = seq;
                ack.last_seq = seq;
                continue;
            }
            let cause = if !observed {
                verified_native_event_cause_tx(
                    tx,
                    &projection,
                    agent_num,
                    batch.generation,
                    native_event,
                    &effects,
                )?
            } else {
                None
            };
            let cursor = if index + 1 == event_count {
                batch.cursor.as_deref()
            } else {
                None
            };
            let stored = insert_prepared_event(
                tx,
                EventInsert {
                    agent: Some(agent_num),
                    subject: Some(EventSubject::from(&next)),
                    cause: cause.clone(),
                    ..EventInsert::native(
                        batch,
                        native_event,
                        native_event.data.clone(),
                        family,
                        cursor,
                        now,
                    )
                },
            )?;
            if !observed && let Some((workspace, paths)) = stored.edited_paths() {
                for path in paths {
                    db!(agent_edits::record_edit_tx(
                        tx,
                        agent_num,
                        batch.generation,
                        workspace,
                        &path,
                        now
                    ));
                }
            }
            if !observed
                && batch.source == "stream"
                && native_event.kind == "session.ready"
                && let (Some(scope), Some(reference)) = (
                    native_event.data["native_scope"].as_str(),
                    native_event.data["native_ref"].as_str(),
                )
            {
                db!(tx.execute(
                    "UPDATE session_usage SET native_scope=?3,native_ref=?4
                     WHERE agent=?1 AND generation=?2 AND native_scope IS NULL",
                    params![agent_num, batch.generation, scope, reference]
                ));
            }
            let (effects, mut hold_events) = persist_effects(
                tx,
                &effects,
                agent_num,
                batch.generation,
                now,
                native_event,
                &next,
            )?;
            if !observed {
                hold_events.extend(provider_holds::observe_turn_tx(tx, &next, &stored, now)?);
            }
            if let Some(event) = provider_response_route_event_tx(
                tx,
                &next,
                native_event,
                &batch.source,
                stored.seq,
                now,
            )? {
                provider_events.push(event);
            }
            command_events.extend(effects);
            for mut event in hold_events {
                // A triggered Task's Stop already carries its trigger path.
                if let (None, Some(cause)) = (&event.cause, &cause) {
                    annotate_new_event_cause_tx(tx, &mut event, cause.clone())?;
                }
                provider_events.push(event);
            }
            if next.is_terminal() {
                command_events.extend(terminalize_generation_commands(
                    tx,
                    agent_num,
                    batch.generation,
                    now,
                    "session_ended",
                    native_event.kind == "session.ended",
                )?);
                stale_generation_requests(tx, agent_num, batch.generation)?;
            }
            if !observed {
                // Watch-only tool runs do not change the Agent between events.
                if family != "tool" || index + 1 == event_count {
                    update_agent_projection(tx, &next)?;
                }
                if batch.source == "stream" {
                    switch::queue_provider_switch_tx(
                        tx,
                        &next,
                        native_event,
                        now,
                        &mut provider_events,
                    )?;
                }
            }
            projection = next;
            committed_events.push(stored);
        }

        if let (Some(first), Some(last)) = (committed_events.first(), committed_events.last()) {
            ack.first_seq = first.seq;
            ack.last_seq = last.seq;
        }
        for command_event in command_events {
            committed_events.push(command_event.commit(tx, agent_num, batch.generation, now)?);
        }
        committed_events.extend(provider_events);
        if !observed && projection.is_terminal() {
            native_children::end_native_children_with_parent_tx(
                tx,
                Some((agent_num, batch.generation)),
                now,
                &mut committed_events,
            )?;
        }
        committed_events.sort_by_key(|event| event.seq);
        source_state::commit_batch_receipt(
            tx,
            agent_num,
            prepared,
            &ack,
            projection.is_terminal(),
            now,
        )?;
        Ok(Change {
            value: ack,
            events: committed_events,
        })
    }
}

pub(super) fn append_gap(
    tx: &Transaction<'_>,
    agent: i64,
    gap: &SourceGap,
    now: i64,
) -> Result<Event> {
    let data = json!(gap);
    let digest = canonical::digest(&data)?;
    let event = insert_daemon_event(
        tx,
        now,
        "source.gap",
        "source",
        Some(agent),
        Some(gap.generation),
        data,
    )?;
    db!(source_state::record_gap(
        tx, agent, gap, &digest, event.seq, now
    ));
    Ok(event)
}

// New batch, same diagnostic. Exact retries returned the source ACK above.
fn merge_warning(
    tx: &Transaction<'_>,
    agent: i64,
    batch: &SourceBatch,
    event: &NativeEvent,
) -> Result<Option<i64>> {
    let retained: Option<(i64, String)> = db!(tx
        .query_row(
            "SELECT seq,data FROM events
         WHERE agent=?1 AND generation<=?2 AND source=?3 AND kind=?4 AND native_id=?5
         ORDER BY seq DESC LIMIT 1",
            params![
                agent,
                batch.generation,
                batch.source,
                event.kind,
                event.native_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?))
        )
        .optional());
    let Some((seq, data)) = retained else {
        return Ok(None);
    };
    let mut data = decode_json(&data)?;
    let count = data["count"]
        .as_u64()
        .unwrap_or_default()
        .saturating_add(event.data["count"].as_u64().unwrap_or_default());
    data["count"] = json!(count);
    db!(update_native_warning_event_tx(
        tx,
        &encode_json(&data)?,
        seq
    ));
    Ok(Some(seq))
}

fn source_batch_error(error: Error) -> Error {
    if error.is_persistence_failure() {
        // Keep the original id pending for readback/retry after writer recovery.
        error.with_code(ErrorCode::Unknown)
    } else if error.failure_where.as_deref() == Some("store.sqlite.constraint") {
        error.with_code(ErrorCode::SourceIntegrity)
    } else {
        error
    }
}

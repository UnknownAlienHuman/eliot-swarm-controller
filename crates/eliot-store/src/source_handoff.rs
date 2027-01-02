//! Atomic native-family transfer. Paseo timeline-sync at abc23d77 is a pattern
//! only: coverage and checkpoints survive independently of visible native facts.

use super::*;
use eliot_core::ErrorCode;
use eliot_core::{SourceHandoff, SourceHandoffAck, api::SourceOwner};

pub(super) fn owner_bindings(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Vec<SourceOwner>> {
    let mut statement = connection
        .prepare(
            "SELECT family, source, mechanism FROM source_owners
             WHERE agent = ?1 AND generation = ?2 ORDER BY family LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![agent, generation, MAX_PAGE_ENTRIES as i64 + 1],
            |row| {
                Ok(SourceOwner {
                    family: row.get(0)?,
                    source: row.get(1)?,
                    mechanism: row.get(2)?,
                })
            },
        )
        .map_err(sql_error!())?;
    let owners = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if owners.len() > MAX_PAGE_ENTRIES || encode_json(&owners)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "source ownership readback exceeds its bound",
        ));
    }
    Ok(owners)
}

fn reserved_source(source: &str) -> bool {
    matches!(source, "daemon" | "os" | "git" | "workspace_process")
}

/// The generic native stream family vocabulary, independent of any harness.
pub(super) fn is_native_family(family: &str) -> bool {
    matches!(family, "session" | "turn" | "message" | "tool" | "request")
}

impl Store {
    /// Commit the boundary, named-family owners and retained ACK before the caller
    /// publishes events. No native effect is performed or replayed by this method.
    pub fn record_source_handoff(
        &mut self,
        handoff: SourceHandoff,
        now: i64,
    ) -> Result<Change<SourceHandoffAck>> {
        self.ensure_writer_healthy()?;
        let result = self.record_source_handoff_inner(handoff, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn record_source_handoff_inner(
        &mut self,
        mut handoff: SourceHandoff,
        now: i64,
    ) -> Result<Change<SourceHandoffAck>> {
        if reserved_source(&handoff.source) || reserved_source(&handoff.successor) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "native handoff cannot claim daemon monitor sources",
            ));
        }
        let agent_num = handoff.validate()?;
        if !handoff.families.iter().all(|f| is_native_family(f)) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only native families can change sources",
            ));
        }
        let data = serde_json::to_value(&handoff)
            .map_err(|error| Error::new(ErrorCode::Invalid, error.to_string()))?;
        let digest = canonical::digest(&data)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let agent = load_agent_by_num(&tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "handoff Agent was not found"))?;
        if handoff.generation <= 0 || handoff.generation != agent.generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "handoff requires the current admitted generation",
            ));
        }
        observer::require_controlled(&agent)?;
        if agent.is_terminal() {
            return Err(Error::new(
                ErrorCode::BadState,
                "handoff cannot revive a terminal Agent",
            ));
        }
        // Family vocabulary is validated generically above; Committed
        // generation ownership below (predecessor/successor bindings) is the
        // authority for which families this handoff may move.
        let predecessor = load_source_state(&tx, agent_num, handoff.generation, &handoff.source)?
            .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "handoff predecessor has no committed state",
            )
        })?;
        let successor = load_source_state(&tx, agent_num, handoff.generation, &handoff.successor)?;
        if predecessor.state != "open"
            || successor
                .as_ref()
                .is_some_and(|source| source.state != "open")
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "handoff source is closed; reopening is forbidden",
            ));
        }
        let owners = owner_bindings(&tx, agent_num, handoff.generation)?;
        if predecessor.last_handoff_digest.as_deref() == Some(digest.as_slice()) {
            let ack = decode_typed_json(
                predecessor
                    .last_handoff
                    .as_deref()
                    .ok_or_else(retained_mismatch)?,
            )?;
            let all_successor = handoff.families.iter().all(|family| {
                owners.iter().any(|owner| {
                    owner.family == *family
                        && owner.source == handoff.successor
                        && owner.mechanism == handoff.mechanism
                })
            });
            if !all_successor {
                return Err(retained_mismatch());
            }
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: ack,
                events: Vec::new(),
            });
        }
        let all_predecessor = handoff.families.iter().all(|family| {
            owners
                .iter()
                .any(|owner| owner.family == *family && owner.source == handoff.source)
        });
        if !all_predecessor {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "named families do not all have the expected predecessor",
            ));
        }
        if handoff
            .cursor
            .as_ref()
            .is_some_and(|cursor| predecessor.cursor.as_ref() != Some(cursor))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "handoff cursor is not the committed exclusive checkpoint; an explicit gap is required",
            ));
        }
        let mut events = Vec::new();
        if let Some(gap) = &handoff.gap
            && predecessor.gap_id.as_ref() != Some(&gap.gap_id)
        {
            let gap = SourceGap {
                agent_id: handoff.agent_id.clone(),
                generation: handoff.generation,
                source: handoff.source.clone(),
                families: handoff.families.clone(),
                gap_id: gap.gap_id.clone(),
                reason: gap.reason.clone(),
                from: gap.from.clone(),
                to: gap.to.clone(),
            };
            events.push(source_batches::append_gap(&tx, agent_num, &gap, now)?);
        }
        if successor.is_none() {
            db!(source_state::open_source(
                &tx,
                agent_num,
                handoff.generation,
                &handoff.successor,
                now
            ));
            events.push(insert_daemon_event(&tx, now, "source.opened", "source", Some(agent_num),
                Some(handoff.generation), json!({"source":handoff.successor,"mechanism":handoff.mechanism,"families":handoff.families}))?);
        }
        for family in &handoff.families {
            transfer_source_owner_tx(
                &tx,
                SourceOwnerTransfer {
                    agent: agent_num,
                    generation: handoff.generation,
                    family,
                    predecessor: &handoff.source,
                    successor: &handoff.successor,
                    mechanism: &handoff.mechanism,
                },
            )
            .map_err(sql_error!())?;
        }
        let event = insert_daemon_event(
            &tx,
            now,
            "source.handoff",
            "source",
            Some(agent_num),
            Some(handoff.generation),
            data,
        )?;
        let ack = SourceHandoffAck {
            agent_id: handoff.agent_id,
            generation: handoff.generation,
            source: handoff.source,
            families: handoff.families,
            successor: handoff.successor,
            mechanism: handoff.mechanism,
            cursor: handoff.cursor,
            gap_id: handoff.gap.map(|gap| gap.gap_id),
            seq: event.seq,
        };
        source_state::record_handoff_receipt(
            &tx,
            digest.as_slice(),
            &encode_json(&ack)?,
            now,
            agent_num,
            ack.generation,
            &ack.source,
        )
        .map_err(sql_error!())?;
        events.push(event);
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change { value: ack, events })
    }

    /// Only the current, unterminated generation can have a missing tail.
    /// A retiring generation can still close its own transports.
    pub fn record_native_reader_unavailable(
        &mut self,
        agent: &str,
        generation: i64,
        reason: &str,
        drained: bool,
        preserve_pending: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.commit_source_batch(|tx| {
            let num = parse_agent_id(agent)?;
            let current = load_agent_by_num(tx, num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "reader Agent not found"))?;
            if generation <= 0 || generation > current.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "reader generation does not exist",
                ));
            }
            let mut events = Vec::new();
            if current.generation == generation && !current.is_terminal() {
                observer::require_controlled(&current)?;
                if preserve_pending {
                    super::restart_queue::park_process_loss(tx, num, generation)?;
                }
                let mut groups = BTreeMap::<String, Vec<String>>::new();
                for owner in owner_bindings(tx, num, generation)? {
                    if is_native_family(&owner.family) {
                        groups.entry(owner.source).or_default().push(owner.family);
                    }
                }
                for (source, families) in groups {
                    let state =
                        load_source_state(tx, num, generation, &source)?.ok_or_else(|| {
                            Error::new(ErrorCode::SourceIntegrity, "missing native owner source")
                        })?;
                    let gap_id = format!("host-root-exit:{agent}:{generation}:{source}");
                    // The adapter can report EOF before its process exits.
                    let reported = state.health == "error" && state.gap_seq > state.last_store_seq;
                    if state.state == "open" && !reported && state.gap_id.as_ref() != Some(&gap_id)
                    {
                        events.push(source_batches::append_gap(
                            tx,
                            num,
                            &SourceGap {
                                gap_id,
                                agent_id: agent.into(),
                                generation,
                                source,
                                families,
                                reason: reason.into(),
                                from: state.cursor,
                                to: None,
                            },
                            now,
                        )?);
                    }
                }
            }
            if drained {
                for source in source_state::close_native(tx, num, generation, now)? {
                    events.push(insert_daemon_event(
                        tx,
                        now,
                        "source.closed",
                        "source",
                        Some(num),
                        Some(generation),
                        json!({"source":source}),
                    )?);
                }
            } else {
                events.extend(native_unavailable_tx(tx, num, generation, false, now)?);
            }
            Ok(events)
        })
    }
}

pub(super) fn native_unavailable_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    reader_closed: bool,
    now: i64,
) -> Result<Vec<Event>> {
    let mut events = Vec::new();
    let mut statement = tx
        .prepare(
            "SELECT source, state, health FROM source_state WHERE agent = ?1 AND generation = ?2
             AND source NOT IN ('daemon','os','git','workspace_process') ORDER BY source LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let sources = statement
        .query_map(
            params![agent_num, generation, MAX_PAGE_ENTRIES as i64 + 1],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    drop(statement);
    if sources.len() > MAX_PAGE_ENTRIES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "native reader unavailability exceeds its row bound",
        ));
    }
    for (source, state, health) in sources {
        let close = reader_closed && state == "open";
        if health == "stale" && !close {
            continue;
        }
        let next_state = if close { "closed" } else { state.as_str() };
        let changed = source_state::mark_handoff_source_stale(
            tx, next_state, now, agent_num, generation, &source,
        )
        .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "native source changed before unavailable commit",
            ));
        }
        if health != "stale" {
            events.push(insert_daemon_event(
                tx,
                now,
                "source.health",
                "source",
                Some(agent_num),
                Some(generation),
                json!({"source":source,"state":next_state,"health":"stale"}),
            )?);
        }
        if close {
            events.push(insert_daemon_event(
                tx,
                now,
                "source.closed",
                "source",
                Some(agent_num),
                Some(generation),
                json!({"source":source}),
            )?);
        }
    }
    Ok(events)
}

fn retained_mismatch() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "retained handoff no longer matches current owners and boundary",
    )
}

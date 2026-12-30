//! Notes are pending inject commands. A send or a native hook takes a FIFO prefix.
mod facts;
pub(super) mod notes;
use super::*;
use eliot_core::{
    BACKGROUND_WAKE_PRINCIPAL, ContextEditPath, ContextItem, ErrorCode, InjectArgs, InjectPoint,
    swarm_note, swarm_note_with_trusted_review_labels,
};
use facts::{edit_note_text, new_note_paths};
const DUE_NEXT_INPUT_CONTEXTS: &str = "SELECT id, target, generation
            FROM commands INDEXED BY commands_next_input_context_expiry
            WHERE verb='inject' AND state IN ('accepted','queued')
              AND target IS NOT NULL AND generation IS NOT NULL AND turn_id IS NULL
              AND json_extract(args, '$.point')='next_input'
              AND json_type(args, '$.expires_at_ms')='integer'
              AND json_extract(args, '$.expires_at_ms') <= ?1
            ORDER BY json_extract(args, '$.expires_at_ms'), rowid LIMIT ?2";
const OUTSIDE_WORKTREE_NOTE_KIND: &str = "outside_worktree";

pub(super) const UNDISPATCHED_SWARM_NOTE_SQL: &str = undispatched_swarm_note_sql!();

pub(super) fn withdraw_swarm_notes_tx(
    tx: &Transaction<'_>,
    agent: i64,
    reason: &str,
    now: i64,
    mut events: Option<&mut Vec<Event>>,
) -> Result<()> {
    let commands = tx
        .prepare_cached(&format!(
            "SELECT c.id,c.generation FROM commands c
             WHERE c.target=?1 AND {UNDISPATCHED_SWARM_NOTE_SQL} ORDER BY c.created_at,c.id"
        ))
        .map_err(sql_error!())?
        .query_map([agent], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let outcome = json!({"delivery":"withdrawn", "reason":reason});
    for (id, generation) in commands {
        update_command_state(tx, &id, CommandState::Cancelled, Some(&outcome), None, now)?;
        if let Some(events) = events.as_deref_mut() {
            events.push(insert_daemon_command_event(
                tx,
                now,
                "command.cancelled",
                Some(agent),
                generation,
                &id,
                json!({"command_id":id,"state":"cancelled","outcome":outcome}),
            )?);
        }
    }
    Ok(())
}

enum FactNote<'a> {
    Text { text: &'a str, id: Option<&'a str> },
    Edits(&'a [ContextEditPath]),
}

pub(super) struct FactOrigin<'a> {
    seq: i64,
    paths: &'a [ContextEditPath],
}
/// One send dispatch and the FIFO context items committed to that send.
#[derive(Clone, Debug, PartialEq)]
pub struct ContextDispatch {
    pub command: Command,
    pub input: SendInput,
}

/// Native-only additions to a send. Keep the retained command args unchanged.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SendInput {
    pub context_items: Vec<ContextItem>,
    pub text_with_mail: Option<String>,
}

impl Store {
    pub fn background_wake_admit_inject(
        &mut self,
        wake: &BackgroundWakeRecord,
        active_turn: &str,
        text: &str,
        now: i64,
    ) -> Result<Change<Option<String>>> {
        self.task_write(|tx| {
            let agent_num = parse_agent_id(&wake.agent)?;
            let agent = load_agent_by_num(tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::BadState, "wake target Agent is absent"))?;
            if agent.generation != wake.generation
                || agent.is_terminal()
                || agent.observe_only
                || !matches!(
                    agent.state,
                    eliot_core::AgentState::Busy | eliot_core::AgentState::Waiting
                )
                || agent.active_turn.as_deref() != Some(active_turn)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Agent is no longer in the active turn for mid-turn wake inject",
                ));
            }
            let mut request = SubmitCommand::new(wake.delivery_command_id.clone(), "inject");
            request.target = Some(wake.agent.clone());
            request.expected_generation = Some(wake.generation);
            request.expected_turn_id = Some(active_turn.to_owned());
            request.args = json!(eliot_core::InjectArgs {
                text: text.to_owned(),
                point: InjectPoint::Soonest,
                expires_at_ms: None,
            });
            let accepted = admit_tx(tx, BACKGROUND_WAKE_PRINCIPAL, &request, &[], now, None)?;
            if accepted.data["application_point"] == "next_input" {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "wake inject resolved to next_input instead of active turn",
                ));
            }
            let active_turn_cmd = (accepted.data["application_point"] == "active_turn")
                .then(|| wake.delivery_command_id.clone());
            db!(background_wakes::mark_inject_delivery_pending_tx(tx, wake));
            Ok(Change {
                value: active_turn_cmd,
                events: vec![accepted],
            })
        })
    }

    /// Check the same indexed predicate as expiry, without admitting a writer.
    pub fn has_due_next_input_contexts(&self, now: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.connection
            .prepare_cached(DUE_NEXT_INPUT_CONTEXTS)
            .map_err(sql_error!())?
            .exists(params![now, 1])
            .map_err(sql_error!())
    }
    pub fn expire_next_input_contexts(&mut self, now: i64) -> Result<Vec<Event>> {
        if !self.has_due_next_input_contexts(now)? {
            return Ok(vec![]);
        }
        self.task_write(|tx| {
            let mut query = db!(tx.prepare_cached(DUE_NEXT_INPUT_CONTEXTS));
            let due = db!(
                db!(query.query_map(params![now, 32], |row| row.get::<_, String>(0)))
                    .collect::<rusqlite::Result<Vec<_>>>()
            );
            due.into_iter()
                .map(|id| {
                    finish_note(
                        tx,
                        &id,
                        CommandState::Rejected,
                        json!({"delivery":"cancelled","code":"expired"}),
                        now,
                    )
                })
                .collect()
        })
    }

    pub fn session_ready_event(&self, agent: &str, generation: i64) -> Result<Option<Event>> {
        let record = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY events_agent
             WHERE agent = ?1 AND generation = ?2 AND kind = 'session.ready' AND source = 'stream'
             ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        record.map(event_from_record).transpose()
    }

    pub fn render_injection(&self, command: &Command, text: &str) -> Result<String> {
        render_injection(&self.connection, command, text)
    }

    /// Reserve a fact note once for the captured turn. Lifecycle notes without
    /// a turn share one pending next-input slot per kind and generation.
    pub fn queue_fact_note(
        &mut self,
        event: &Event,
        kind: &str,
        text: &str,
        id: Option<&str>,
        now: i64,
    ) -> Result<Change<Option<String>>> {
        self.queue_fact_note_inner(event, kind, FactNote::Text { text, id }, now)
    }
    pub fn queue_worktree_edit_note(
        &mut self,
        event: &Event,
        paths: &[ContextEditPath],
        now: i64,
    ) -> Result<Change<Option<String>>> {
        self.queue_fact_note_inner(
            event,
            OUTSIDE_WORKTREE_NOTE_KIND,
            FactNote::Edits(paths),
            now,
        )
    }
    fn queue_fact_note_inner(
        &mut self,
        event: &Event,
        kind: &str,
        note: FactNote<'_>,
        now: i64,
    ) -> Result<Change<Option<String>>> {
        let empty = Change {
            value: None,
            events: Vec::new(),
        };
        let (Some(target), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(empty);
        };
        let agent_num = parse_agent_id(target)?;
        let turn_id = event.data["turn_id"].as_str();
        let principal = format!("swarm_note:{kind}");
        self.task_write(|tx| {
            let Some(agent) = load_agent_by_num(tx, agent_num)?.filter(|agent| {
                agent.generation == generation
                    && !agent.is_terminal()
                    && !agent.observe_only
                    && !agent.archived
            }) else {
                return Ok(empty);
            };
            if context_points(&agent).is_err() {
                return Ok(empty);
            }
            let mut events = Vec::new();
            if kind == "task_card" && event.data["verb"] == "handoff" {
                let previous: Option<String> = tx
                    .query_row(
                        "SELECT id FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND generation = ?2 AND principal = ?3 AND verb = 'inject'
                   AND turn_id IS NULL AND state IN ('accepted', 'queued') LIMIT 1",
                        params![agent_num, generation, principal],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                if let Some(previous) = previous {
                    events.push(finish_note(
                        tx,
                        &previous,
                        CommandState::Rejected,
                        json!({"delivery":"cancelled","code":"task_card_superseded"}),
                        now,
                    )?);
                }
            }
            let (text, id, paths) = match note {
                FactNote::Text { text, id } => (text.to_owned(), id, Vec::new()),
                FactNote::Edits(paths) => {
                    let Some(turn) = turn_id else {
                        return Ok(empty);
                    };
                    let paths = new_note_paths(tx, agent_num, generation, turn, paths)?;
                    if paths.is_empty() {
                        return Ok(empty);
                    }
                    (edit_note_text(&paths), None, paths)
                }
            };
            let duplicate: bool = if !paths.is_empty() {
                false
            } else if let Some(id) = id {
                load_command_row(tx, id)?.is_some()
            } else {
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND generation = ?2 AND principal = ?3 AND verb = 'inject'
                   AND ((?4 IS NOT NULL AND (turn_id = ?4 OR expected_turn_id = ?4))
                        OR (turn_id IS NULL AND state IN ('accepted', 'queued', 'dispatched'))))
                 OR EXISTS(SELECT 1 FROM events INDEXED BY events_agent
                     WHERE agent=?1 AND generation=?2 AND kind='command.accepted'
                       AND json_extract(data,'$.note_kind')=?5
                       AND json_extract(data,'$.trigger_seq')=?6)",
                    params![agent_num, generation, principal, turn_id, kind, event.seq],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?
            };
            if duplicate {
                return Ok(empty);
            }
            let id = id.map_or_else(|| ulid::Ulid::generate().to_string(), str::to_owned);
            let mut request = SubmitCommand::new(id, "inject");
            request.target = Some(target.to_owned());
            request.expected_generation = Some(generation);
            request.expected_turn_id = turn_id.map(str::to_owned);
            request.args = json!(InjectArgs {
                text,
                point: if turn_id.is_some() {
                    InjectPoint::Soonest
                } else {
                    InjectPoint::NextInput
                },
                expires_at_ms: None,
            });
            let accepted = admit_tx(
                tx,
                &principal,
                &request,
                &[],
                now,
                Some(FactOrigin {
                    seq: event.seq,
                    paths: &paths,
                }),
            )?;
            let value = (accepted.data["application_point"] == "active_turn").then_some(request.id);
            events.push(accepted);
            Ok(Change { value, events })
        })
    }
}
fn render_injection(connection: &Connection, command: &Command, text: &str) -> Result<String> {
    let principal = if command.principal == "owner"
        && command_cause_tx(connection, &command.id)?.is_some_and(|cause| cause.rule.is_some())
    {
        "swarm_rule"
    } else {
        &command.principal
    };
    let labels = if command.verb == "inject" {
        decode_inject_args(&command.args)?.trusted_review_labels
    } else {
        None
    };
    match labels {
        Some(labels) => Ok(swarm_note_with_trusted_review_labels(
            text, principal, &labels,
        )),
        None => Ok(swarm_note(text, principal)),
    }
}

pub(super) fn has_unhealthy_native_stream_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM source_state
             WHERE agent = ?1 AND generation = ?2 AND source = ?3
               AND (state <> 'open' OR health <> 'ok')
         )",
        params![agent_num, generation, INITIAL_SOURCE],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn admit_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    now: i64,
    fact: Option<FactOrigin<'_>>,
) -> Result<Event> {
    if request.target.is_none() || request.selector.is_some() || request.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "inject requires an Agent target and has no request or selector binding",
        ));
    }
    let mut args = serde_json::from_value::<InjectArgs>(request.args.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "inject args are malformed"))?;
    if args.point == InjectPoint::NextInput && request.expected_turn_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "next_input inject binds its turn only when a send claims it",
        ));
    }
    check_input(&args.text)?;
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "inject requires an Agent target"))?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {target} was not found")))?;
    if request
        .expected_generation
        .is_some_and(|expected| expected != agent.generation)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "inject generation does not match the current Agent generation",
        ));
    }
    if agent.generation == 0 || agent.state == AgentState::Created || agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::BadState,
            "inject requires a live Agent generation",
        ));
    }
    let points = context_points(&agent)?;
    let expected = request.expected_turn_id.as_deref();
    let turn = agent
        .active_turn
        .as_deref()
        .filter(|_| matches!(agent.state, AgentState::Busy | AgentState::Waiting));
    let active = if let Some(turn) = turn
        && turn_accepts_context_tx(tx, agent_num, agent.generation, turn)?
    {
        Some(turn)
    } else {
        None
    };
    let fallback = args.point == InjectPoint::Soonest;
    if fallback {
        if let Some(id) = expected
            && active != Some(id)
            && load_turn_record(tx, agent_num, agent.generation, id)?.is_none()
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "inject turn is unknown",
            ));
        }
        args.point = [InjectPoint::TurnSafePoint, InjectPoint::ActiveTurn]
            .into_iter()
            .find(|p| {
                active.is_some() && (expected.is_none() || expected == active) && points.contains(p)
            })
            .unwrap_or(InjectPoint::NextInput);
    }
    if !points.contains(&args.point) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Agent has no consumer for this context application point",
        ));
    }
    let turn_id = if args.point == InjectPoint::NextInput {
        None
    } else {
        if expected.is_some() && expected != active {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "inject targets another turn",
            ));
        }
        Some(
            active
                .ok_or_else(|| Error::new(ErrorCode::BadState, "inject requires an active turn"))?,
        )
    };
    let mut resolved = json!(args);
    if fallback && turn_id.is_some() {
        resolved["_fallback_to_next_input"] = json!(true);
    }
    if let Some(labels) = &request.trusted_review_labels {
        resolved["_trusted_review_labels"] = json!(labels);
    }
    let initial_outcome = (args.point == InjectPoint::NextInput).then(|| {
        let delivery = if request.expected_turn_id.is_some() {
            "moved"
        } else {
            "queued"
        };
        json!({"delivery": delivery, "application_point": "next_input"})
    });
    let mut data =
        json!({"command_id": request.id, "verb": "inject", "application_point": args.point});
    if let Some(fact) = fact {
        data["note_kind"] = json!(principal.trim_start_matches("swarm_note:"));
        data["trigger_seq"] = json!(fact.seq);
        if !fact.paths.is_empty() {
            data["paths"] = json!(fact.paths);
        }
    }
    if let Some(outcome) = &initial_outcome {
        data["outcome"] = outcome.clone();
    }
    admit_command(
        tx,
        &CommandInsert {
            turn_id,
            args: &resolved,
            outcome: initial_outcome.as_ref(),
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
                (agent_num, agent.generation),
                now,
            )
        },
        data,
    )
}

fn text_with_mail(
    tx: &Connection,
    agent_num: i64,
    send: &Command,
    claim_at: Option<i64>,
) -> Result<Option<String>> {
    let original_text = core::CommandText::required(&send.args)?.text;
    let append = |mail: &str| format!("{original_text}\n\n---\n\n{mail}");
    let mail = coordination::input_mail(tx, agent_num, &send.id, claim_at, |mail| {
        let text = append(mail);
        Ok(text.len() <= MAX_TEXT_BYTES && encode_json(&text)?.len() < MAX_FRAME_BYTES - 4096)
    })?;
    Ok(mail.as_deref().map(append))
}

// Redeliver the original SEND, not the next prompt's queue.
fn assigned_input(tx: &Connection, agent_num: i64, send: &Command) -> Result<SendInput> {
    let mut query = db!(tx.prepare(concat!(
        command_record_select!(),
        " WHERE target=?1 AND verb='inject' AND state='applied'
             AND json_extract(outcome,'$.consumer_id')=?2 AND json_extract(outcome,'$.mechanism')='send'
             ORDER BY created_at,rowid"
    )));
    let rows = db!(query.query_map(params![agent_num, send.id], command_record_from_row));
    let mut context_items = Vec::new();
    for row in rows {
        context_items.push(context_item(tx, &command_from_raw(db!(row))?.command)?);
    }
    Ok(SendInput {
        context_items,
        text_with_mail: text_with_mail(tx, agent_num, send, None)?,
    })
}

fn context_item(tx: &Connection, command: &Command) -> Result<ContextItem> {
    Ok(ContextItem {
        command_id: command.id.clone(),
        text: render_injection(tx, command, &required_string(&command.args, "text")?)?,
        expires_at_ms: command.args["expires_at_ms"].as_i64(),
    })
}

pub(super) fn next_input_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    agent: &Agent,
    send: &Command,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<SendInput> {
    if db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM restart_deferred_sends
         WHERE command_id=?1 AND restart_id='daemon_restart')",
        [&send.id],
        |row| row.get::<_, bool>(0)
    )) {
        return assigned_input(tx, agent_num, send);
    }
    let original_text = core::CommandText::required(&send.args)?.text;
    let text_with_mail = text_with_mail(tx, agent_num, send, Some(now))?;
    let text = text_with_mail.as_deref().unwrap_or(original_text);
    let mut args = send.args.clone();
    args["text"] = json!(text);
    let remaining = MAX_TEXT_BYTES
        .saturating_sub(text.len())
        .min(MAX_FRAME_BYTES.saturating_sub(encode_json(&args)?.len() + 4096));
    let context_items = deliver_notes(tx, agent, None, &send.id, remaining, now, events)?;
    Ok(SendInput {
        context_items,
        text_with_mail,
    })
}

impl Store {
    pub fn hook_context(
        &mut self,
        agent_id: &str,
        generation: i64,
        turn_id: &str,
        consumer_id: &str,
        now: i64,
    ) -> Result<Change<Vec<ContextItem>>> {
        let num = parse_agent_id(agent_id)?;
        self.task_write(|tx| {
            let agent = load_agent_by_num(tx, num)?
                .filter(|a| a.generation == generation && a.active_turn.as_deref() == Some(turn_id))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleGeneration,
                        "hook no longer targets this turn",
                    )
                })?;
            observer::require_controlled(&agent)?;
            if !turn_accepts_context_tx(tx, num, generation, turn_id)? {
                return Ok(Change::without_events(vec![]));
            }
            let mut events = vec![];
            let value = deliver_notes(
                tx,
                &agent,
                Some(turn_id),
                consumer_id,
                MAX_TEXT_BYTES,
                now,
                &mut events,
            )?;
            Ok(Change { value, events })
        })
    }
}

fn pending_ids(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    turn: Option<&str>,
    steers: bool,
    ended: bool,
) -> Result<Vec<String>> {
    let mut query=db!(tx.prepare_cached(
        "SELECT id FROM commands
         WHERE target=?1 AND generation=?2 AND state IN ('accepted','queued')
           AND turn_id IS ?3 AND (
             (verb='inject' AND (?5 OR json_extract(args,'$.point')=iif(?3 IS NULL,'next_input','turn_safe_point')))
             OR (?4 AND verb='steer'))
         ORDER BY created_at,rowid"));
    let rows = db!(
        query.query_map(params![agent, generation, turn, steers, ended], |r| r
            .get(0))
    );
    Ok(db!(rows.collect::<rusqlite::Result<_>>()))
}

fn deliver_notes(
    tx: &Transaction<'_>,
    agent: &Agent,
    turn: Option<&str>,
    consumer: &str,
    mut remaining: usize,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Vec<ContextItem>> {
    let num = parse_agent_id(&agent.id)?;
    let steers = turn.is_some() && agent.steers_at_turn_safe_point();
    let mut items = Vec::new();
    for id in pending_ids(tx, num, agent.generation, turn, steers, false)? {
        let record = load_command_record(tx, &id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "missing queued input"))?;
        let command = &record.command;
        let steer = command.verb == "steer";
        let authority = check_context_authority(tx, &record, agent).and_then(|()| {
            if steer {
                if has_in_flight_stop_tx(tx, num, agent.generation)? {
                    return Err(Error::new(ErrorCode::BadState, "Agent is stopping"));
                }
                provider_holds::require_unheld_tx(tx, agent)?;
            }
            Ok(())
        });
        if let Err(error) = authority {
            if matches!(error.code, ErrorCode::Busy | ErrorCode::Internal) {
                return Err(error);
            }
            events.push(finish_note(
                tx,
                &id,
                CommandState::Rejected,
                json!({"code":error.code.as_str(),"reason":error.message}),
                now,
            )?);
            continue;
        }
        let expires = command.args["expires_at_ms"].as_i64();
        if expires.is_some_and(|at| at <= now) {
            events.push(finish_note(
                tx,
                &id,
                CommandState::Rejected,
                json!({"delivery":"cancelled","code":"expired"}),
                now,
            )?);
            continue;
        }
        let item = context_item(tx, command)?;
        let size = encode_json(&item)?.len() + 1;
        if size > MAX_TEXT_BYTES {
            events.push(finish_note(
                tx,
                &id,
                CommandState::Rejected,
                json!({"code":"frame_too_large"}),
                now,
            )?);
            continue;
        }
        if size > remaining {
            break;
        }
        remaining -= size;
        let mut outcome = if turn.is_some() {
            json!({"delivery":"delivered_in_turn","application_point":"turn_safe_point","mechanism":"hook","turn_id":turn,"command_id":id})
        } else {
            json!({"delivery":"delivered_next_input","application_point":"next_input","mechanism":"send"})
        };
        outcome["consumer_id"] = json!(consumer);
        events.push(finish_note(tx, &id, CommandState::Applied, outcome, now)?);
        items.push(item);
    }
    Ok(items)
}

fn finish_note(
    tx: &Transaction<'_>,
    id: &str,
    state: CommandState,
    outcome: Value,
    now: i64,
) -> Result<Event> {
    let command =
        load_command_row(tx, id)?.ok_or_else(|| Error::new(ErrorCode::NotFound, "missing note"))?;
    write_command_state(tx, id, state, Some(&outcome), None, now)?;
    insert_daemon_command_event(
        tx,
        now,
        &format!("command.{}", state.as_str()),
        command.target,
        command.generation,
        id,
        json!({"command_id":id,"state":state,"outcome":outcome}),
    )
}

fn check_context_authority(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    agent: &Agent,
) -> Result<()> {
    project_assignment::check_dispatch(tx, record)?;
    projects::validate_project_command_dispatch_tx(tx, record)?;
    admission::require_reply_authority(&record.command.principal, &record.command.verb, agent)?;
    if record.command.principal.starts_with("agent:") {
        let caller = hierarchy::parse_caller(tx, &record.command.principal)?;
        hierarchy::caller_may_command(tx, &caller, agent)?;
    }
    Ok(())
}

pub(super) fn end_turn_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
    allow_fallback: bool,
    now: i64,
) -> Result<Vec<native_events::PendingCommandEvent>> {
    let agent = load_agent_by_num(tx, agent_num)?;
    let fallback = allow_fallback && agent.as_ref().is_some_and(next_input_available);
    let steers = agent.as_ref().is_some_and(Agent::steers_at_turn_safe_point);
    let mut events = Vec::new();
    for id in pending_ids(tx, agent_num, generation, Some(turn_id), steers, true)? {
        let Some(cmd) = load_command(tx, &id)? else {
            continue;
        };
        let expired = cmd.args["expires_at_ms"]
            .as_i64()
            .is_some_and(|expires| expires <= now);
        let (state, outcome) = if cmd.verb == "steer" {
            (
                CommandState::Rejected,
                json!({"reason":"captured_turn_ended"}),
            )
        } else if fallback && !expired && cmd.args["_fallback_to_next_input"] == true {
            (CommandState::Accepted, defer_note(tx, &id, now)?)
        } else {
            (
                CommandState::Cancelled,
                json!({"delivery":"cancelled","reason":if expired {"expired"}else{"captured_turn_ended"}}),
            )
        };
        if state != CommandState::Accepted {
            update_command_state(tx, &id, state, Some(&outcome), None, now)?;
        }
        let data = json!({"command_id":id,"state":state,"outcome":outcome});
        events.push(native_events::PendingCommandEvent {
            command_id: id,
            state,
            data,
        });
    }
    Ok(events)
}

pub(super) fn defer_note(tx: &Transaction<'_>, id: &str, now: i64) -> Result<Value> {
    let outcome = json!({"delivery":"moved","application_point":"next_input"});
    db!(move_steer_to_next_input(
        tx,
        id,
        &encode_json(&outcome)?,
        now
    ));
    Ok(outcome)
}
pub(super) fn next_input_available(agent: &Agent) -> bool {
    !agent.is_terminal()
        && context_points(agent).is_ok_and(|points| points.contains(&InjectPoint::NextInput))
}

pub(super) fn turn_accepts_context_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<bool> {
    Ok(crate::load_turn_record(tx, agent_num, generation, turn_id)?
        .is_some_and(|turn| turn.state == "running"))
}
pub(super) fn context_points(agent: &Agent) -> Result<Vec<InjectPoint>> {
    let Some(context_points) = agent
        .effective
        .as_ref()
        .and_then(|effective| effective.get("context_points"))
    else {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Agent has no consumer for this context application point",
        ));
    };
    serde_json::from_value(context_points.clone()).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Agent effective context points are malformed",
        )
    })
}
pub(super) fn decode_inject_args(value: &Value) -> Result<eliot_core::RetainedInjectArgs> {
    eliot_core::decode_retained_inject_args(value).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "persisted inject args are malformed",
        )
    })
}

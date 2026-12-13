use super::*;

pub(crate) fn unknown_start_command(connection: &Connection, agent: i64) -> Result<Option<String>> {
    connection
        .prepare_cached(
            "SELECT id FROM commands WHERE target = ?1
                 AND verb IN ('launch', 'resume') AND state = 'unknown'
             ORDER BY created_at DESC, id DESC LIMIT 1",
        )
        .map_err(sql_error!())?
        .query_row([agent], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn require_resolved_start(connection: &Connection, agent: i64) -> Result<()> {
    if let Some(command) = unknown_start_command(connection, agent)? {
        return Err(Error::new(
            ErrorCode::BadState,
            format!("resolve unknown start command {command} before resuming this Agent"),
        ));
    }
    Ok(())
}

pub(crate) fn has_pending_resume_tx(
    tx: &Connection,
    agent: i64,
    generation: i64,
    except_id: &str,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'resume'
               AND id <> ?3
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
         )",
        params![agent, generation, except_id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Whether a `dispatched` and whether an `unknown` stop target this generation.
pub(crate) fn open_stops_tx(tx: &Connection, agent: i64, generation: i64) -> Result<(bool, bool)> {
    tx.query_row(
        "SELECT
             EXISTS(SELECT 1 FROM commands WHERE target = ?1 AND generation = ?2
                    AND verb = 'stop' AND state = 'dispatched'),
             EXISTS(SELECT 1 FROM commands WHERE target = ?1 AND generation = ?2
                    AND verb = 'stop' AND state = 'unknown')",
        params![agent, generation],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .map_err(sql_error!())
}

/// A dispatched or unknown stop fences native control of its generation.
pub(crate) fn has_in_flight_stop_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    let (dispatched, unknown) = open_stops_tx(tx, agent, generation)?;
    Ok(dispatched || unknown)
}

/// Resume is fenced by a dispatched stop, and by an unknown stop until the
/// stopped generation's owned exit and reader drain are proven. After that
/// proof the old session can no longer act; the stop itself stays unknown and
/// is never reissued.
pub(crate) fn stop_fences_resume_tx(tx: &Connection, agent: i64, generation: i64) -> Result<bool> {
    let (dispatched, unknown) = open_stops_tx(tx, agent, generation)?;
    Ok(dispatched
        || (unknown && !capacity::has_owned_exit_and_reader_drain_tx(tx, agent, generation)?))
}

pub(crate) fn repo_git_write_conflicts_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    common_dir: &str,
) -> Result<bool> {
    if workspace::restore_reservation(tx, None, Some(common_dir))?.is_some() {
        return Ok(true);
    }
    let current_rowid: i64 = if command_id.is_empty() {
        // An event-driven writer starts behind already-admitted Git commands.
        i64::MAX
    } else {
        tx.query_row(
            "SELECT rowid FROM commands WHERE id = ?1",
            [command_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?
    };
    let git_action_pending = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM git_integration_custody
                 WHERE common_dir = ?2 AND cleaned = 0 AND command_id <> ?1
             ) OR EXISTS(
             SELECT 1
             FROM commands prior
             WHERE prior.verb IN ('git.fetch','git.integrate')
               AND prior.id <> ?1
               AND prior.state IN ('accepted','queued','dispatched','unknown')
               AND json_extract(prior.args, '$.common_dir') = ?2
               AND (prior.state IN ('dispatched','unknown') OR prior.rowid < ?3)
               AND NOT (prior.verb = 'git.integrate' AND prior.state = 'unknown'
                        AND EXISTS (SELECT 1 FROM git_integration_custody c
                                    WHERE c.command_id = prior.id AND c.cleaned = 1 AND c.ref_pending = 0))
         )",
            params![command_id, common_dir, current_rowid],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if git_action_pending {
        return Ok(true);
    }
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1
             FROM workspaces workspace
             JOIN commands prior ON (
                 (prior.verb = 'launch' AND prior.id = workspace.start_command_id)
                 OR (prior.verb = 'worktree.remove' AND prior.target = workspace.agent)
             )
             WHERE prior.id <> ?1
               AND workspace.repo_common_dir = ?2
               AND (prior.verb <> 'worktree.remove'
                    OR json_extract(prior.args, '$.target_generation') = workspace.target_generation)
               AND (
                   (json_extract(workspace.outcome, '$.native_git_write_dispatched') = 1
                    AND workspace.phase IN ('creating','removing','unknown')
                    AND ((prior.verb = 'launch'
                          AND json_extract(workspace.outcome, '$.stage') = 'creation'
                          AND NOT (COALESCE(json_extract(workspace.outcome, '$.reuse'), 0) = 1
                                   AND json_type(workspace.outcome, '$.resume_previous') IS NOT NULL))
                         OR (prior.verb = 'worktree.remove'
                             AND json_extract(workspace.outcome, '$.stage') = 'removal'
                             AND json_extract(workspace.outcome, '$.command_id') = prior.id)))
                   OR (json_type(workspace.outcome, '$.native_git_write_dispatched') IS NULL
                       AND workspace.phase IN ('creating','removing','unknown')
                       AND ((prior.verb = 'launch'
                             AND json_extract(workspace.outcome, '$.stage') = 'creation'
                             AND NOT (COALESCE(json_extract(workspace.outcome, '$.reuse'), 0) = 1
                                      AND json_type(workspace.outcome, '$.resume_previous') IS NOT NULL))
                            OR (prior.verb = 'worktree.remove'
                                AND workspace.phase IN ('removing','unknown')
                                AND json_extract(workspace.outcome, '$.stage') = 'removal'
                                AND json_extract(workspace.outcome, '$.command_id') = prior.id)))
                   OR (prior.rowid < ?3
                       AND prior.state IN ('accepted','queued','dispatched')
                       AND ((prior.verb = 'launch'
                             AND json_extract(workspace.outcome, '$.native_git_write_dispatched') = 0
                             AND workspace.phase = 'creating'
                             AND json_extract(workspace.outcome, '$.stage') = 'creation'
                             AND json_extract(workspace.outcome, '$.reuse') IS NOT 1)
                            OR (prior.verb = 'worktree.remove'
                                AND ((prior.state IN ('accepted','queued')
                                      AND workspace.phase IN ('ready','failed'))
                                     OR (prior.state = 'dispatched'
                                         AND json_extract(workspace.outcome, '$.native_git_write_dispatched') = 0
                                         AND workspace.phase = 'removing'
                                         AND json_extract(workspace.outcome, '$.stage') = 'removal'
                                         AND json_extract(workspace.outcome, '$.command_id') = prior.id)))))
               )
         )",
        params![command_id, common_dir, current_rowid],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) fn resume_parent_payload_matches(
    connection: &Connection,
    parent: &Command,
    args: &Value,
) -> Result<bool> {
    if parent.verb != "resume"
        || parent.request_id.is_some()
        || parent.probe
        || parent.turn_id.is_some()
    {
        return Ok(false);
    }
    let digest = canonical::digest(&json!({
        "target": parent.target.as_deref(),
        "verb": parent.verb.as_str(),
        "args": args,
        "expected_generation": parent.expected_generation,
        "expected_turn_id": Value::Null,
    }))?;
    let Some((principal, method, stored_digest)) = command_binding(connection, &parent.id)? else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resume parent has no retained command binding",
        ));
    };
    Ok(principal == parent.principal && method == parent.method && stored_digest == digest)
}

pub(crate) fn send_gate_open(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    let Some(agent) = load_agent_by_num(connection, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "send target Agent was not found",
        ));
    };
    if agent.generation != generation
        || agent.state != AgentState::Idle
        || agent.active_turn.is_some()
        || (core::api::HarnessCapabilities::of(&agent.harness).stream_failure_closes_input
            && source_batches::stream_input_refusal(connection, agent_num, generation)?.is_some())
    {
        return Ok(false);
    }
    send_outcome_gate_open(connection, agent_num, generation)
}

/// Only an adapter that can prove a native input binding may accept a new
/// SEND into an open commandless turn. Other sends wait on the idle gate.
pub(crate) fn send_input_gate_open(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    if send_gate_open(connection, agent_num, generation)? {
        return Ok(true);
    }
    let Some(agent) = load_agent_by_num(connection, agent_num)? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            "send target Agent was not found",
        ));
    };
    if !core::api::HarnessCapabilities::of(&agent.harness).accepts_send_during_native_turn {
        return Ok(false);
    }
    let Some(turn_id) = agent
        .active_turn
        .as_deref()
        .filter(|_| agent.generation == generation && agent.state == AgentState::Busy)
    else {
        return Ok(false);
    };
    if !is_unbound_native_turn(connection, agent_num, generation, turn_id)? {
        return Ok(false);
    }
    send_outcome_gate_open_except(connection, agent_num, generation, Some(turn_id))
}

/// A running turn the harness started by itself that has no bound send.
fn is_unbound_native_turn(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM turns
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3 AND state = 'running'
                   AND native_trigger IS NOT NULL AND start_command_id IS NULL
                   AND native_wake_cancel_reason IS NULL
             )",
            params![agent_num, generation, turn_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// The durable part of the SEND gate also applies after a generation stops.
pub(crate) fn send_outcome_gate_open(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    send_outcome_gate_open_except(connection, agent_num, generation, None)
}

fn send_outcome_gate_open_except(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    open_native_turn: Option<&str>,
) -> Result<bool> {
    let mut statement = connection
        .prepare_cached(SEND_OUTCOME_GATE_SQL)
        .map_err(sql_error!())?;
    statement
        .exists(params![agent_num, generation, open_native_turn])
        .map(|blocked| !blocked)
        .map_err(sql_error!())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendOutcomeGateBlocker {
    pub kind: String,
    pub id: String,
    pub verb: Option<String>,
    pub state: String,
}

const SEND_OUTCOME_GATE_SQL: &str = "SELECT 'turn', turn_id, NULL, state
     FROM turns
     WHERE agent = ?1 AND generation = ?2 AND state IN ('running', 'unknown')
       AND turn_id IS NOT ?3
     UNION ALL
     SELECT 'command', id, verb, state
     FROM commands
     WHERE target = ?1 AND generation = ?2
       AND state IN ('dispatched', 'unknown')
       AND (verb IN ('stop','compact') OR (verb = 'send' AND turn_id IS NULL))
     UNION ALL
     SELECT 'session', command_id, NULL, 'broken'
     FROM broken_native_sessions WHERE agent = ?1 AND generation = ?2";

/// Return the exact retained rows that close the durable SEND outcome gate.
/// `send_outcome_gate_open_except` uses this same projection as its predicate.
pub(crate) fn send_outcome_gate_blockers(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    open_native_turn: Option<&str>,
) -> Result<Vec<SendOutcomeGateBlocker>> {
    let mut statement = connection
        .prepare_cached(SEND_OUTCOME_GATE_SQL)
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent_num, generation, open_native_turn], |row| {
            Ok(SendOutcomeGateBlocker {
                kind: row.get(0)?,
                id: row.get(1)?,
                verb: row.get(2)?,
                state: row.get(3)?,
            })
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

/// Identify gate blockers for one queued SEND using the same native-turn
/// exception as send_input_gate_open.
pub(crate) fn queued_send_gate_blockers(
    connection: &Connection,
    command_id: &str,
) -> Result<Vec<SendOutcomeGateBlocker>> {
    let command: Option<(i64, i64)> = connection
        .query_row(
            "SELECT target, generation FROM commands
             WHERE id = ?1 AND verb = 'send' AND state IN ('accepted','queued')
               AND target IS NOT NULL AND generation IS NOT NULL",
            [command_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((agent_num, generation)) = command else {
        return Ok(Vec::new());
    };
    let agent = load_agent_by_num(connection, agent_num)?;
    let open_native_turn = match agent {
        Some(agent)
            if agent.generation == generation
                && agent.state == AgentState::Busy
                && core::api::HarnessCapabilities::of(&agent.harness)
                    .accepts_send_during_native_turn =>
        {
            match agent.active_turn.as_deref() {
                Some(turn_id)
                    if is_unbound_native_turn(connection, agent_num, generation, turn_id)? =>
                {
                    Some(turn_id.to_owned())
                }
                _ => None,
            }
        }
        _ => None,
    };
    send_outcome_gate_blockers(
        connection,
        agent_num,
        generation,
        open_native_turn.as_deref(),
    )
}

pub(crate) fn earliest_pending_send(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND state IN ('accepted', 'queued')
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

/// Admission order of one command as `(created_at, rowid)`: the shared
/// settings-lane order for sends and configures. An earlier-admitted command
/// passes a later one, and a later command waits for an earlier one.
pub(crate) fn command_admission_key(connection: &Connection, id: &str) -> Result<(i64, i64)> {
    connection
        .query_row(
            "SELECT created_at, rowid FROM commands WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "queued command disappeared"))
}

/// Earliest not-yet-terminal `configure` for one Agent generation, with its
/// admission key. A dispatched or unknown configure holds the settings
/// lane, but only for later-admitted sends: an earlier send still dispatches
/// first so it never runs under newer configuration.
pub(crate) fn earliest_pending_configure_key(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<(String, i64, i64)>> {
    connection
        .query_row(
            "SELECT id, created_at, rowid FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'configure'
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

/// Earliest send input that has not frozen its revision or association yet
/// (accepted, queued, or dispatched/unknown with no turn), with its
/// admission key. An earlier one holds the settings lane for a later
/// `configure` until it dispatches or its turn association lands.
pub(crate) fn earliest_unresolved_send_key(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<Option<(String, i64, i64)>> {
    connection
        .query_row(
            "SELECT id, created_at, rowid FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'send'
               AND (state IN ('accepted', 'queued')
                    OR (state IN ('dispatched', 'unknown') AND turn_id IS NULL))
             ORDER BY created_at, rowid LIMIT 1",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

/// Current-generation `send` input awaiting `turn.started` (accepted,
/// queued, dispatched or unknown, no turn). Shared send-lane proof for
/// the notice claim and admission gates.
pub(crate) fn has_pending_send_input(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands
                 WHERE target = ?1 AND generation = ?2 AND verb = 'send'
                   AND state IN ('accepted', 'queued', 'dispatched', 'unknown')
                   AND turn_id IS NULL
             )",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// Unknown command or turn fencing notice presentation; shared by the
/// notice claim gate and mail admission revalidation.
pub(crate) fn agent_has_active_stop_tx(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands INDEXED BY commands_target
                 WHERE target = ?1 AND generation = ?2 AND verb = 'stop'
                   AND state IN ('accepted', 'queued', 'dispatched', 'applied', 'unknown')
             )",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(crate) fn has_unknown_gate(connection: &Connection, agent_num: i64) -> Result<bool> {
    let unknown_command: bool = connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands WHERE target = ?1 AND state = 'unknown'
             )",
            params![agent_num],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if unknown_command {
        return Ok(true);
    }
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM turns WHERE agent = ?1 AND state = ?2
             )",
            params![agent_num, turn_state_name(TurnState::Unknown)],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn decode_pending_request(
    id: String,
    turn_id: String,
    kind: String,
    details: String,
) -> Result<PendingRequest> {
    Ok(PendingRequest {
        id,
        turn_id,
        kind,
        details: decode_json(&details)?,
    })
}

pub(crate) fn stale_generation_requests(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<()> {
    db!(native_events::stale_generation_requests_tx(
        tx,
        native_events::PendingRequestGeneration { agent, generation },
    ));
    Ok(())
}

pub(crate) fn load_pending_request(
    connection: &Connection,
    agent: i64,
    generation: i64,
    request_id: &str,
) -> Result<Option<(PendingRequest, String)>> {
    let row = connection
        .query_row(
            "SELECT turn_id, kind, details, state FROM pending_requests
             WHERE agent = ?1 AND generation = ?2 AND request_id = ?3",
            params![agent, generation, request_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    row.map(|(turn_id, kind, details, state)| {
        Ok((
            decode_pending_request(request_id.to_owned(), turn_id, kind, details)?,
            state,
        ))
    })
    .transpose()
}

pub(crate) fn capture_single_pending_request(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<PendingRequest> {
    let mut statement = connection
        .prepare(
            "SELECT request_id, turn_id, kind, details FROM pending_requests
             WHERE agent = ?1 AND generation = ?2 AND state = 'pending'
             ORDER BY request_id LIMIT 2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut pending = Vec::with_capacity(2);
    for row in rows {
        pending.push(row.map_err(sql_error!())?);
    }
    match pending.len() {
        0 => Err(Error::new(
            ErrorCode::NotFound,
            "Agent has no pending native request",
        )),
        1 => {
            let (id, turn_id, kind, details) = pending.pop().ok_or_else(|| {
                Error::new(ErrorCode::Internal, "captured pending request disappeared")
            })?;
            decode_pending_request(id, turn_id, kind, details)
        }
        _ => Err(Error::new(
            ErrorCode::Invalid,
            "request_id is required when multiple native requests are pending",
        )),
    }
}

pub(crate) fn validate_resume_ready_subject_tx(
    tx: &Transaction<'_>,
    projection: &Agent,
    agent_num: i64,
    generation: i64,
    native_event: &NativeEvent,
) -> Result<()> {
    if native_event.kind != "session.ready" {
        return Ok(());
    }
    let (count, command_id): (i64, Option<String>) = tx
        .query_row(
            "SELECT COUNT(*), MIN(id) FROM commands
             WHERE target = ?1 AND generation = ?2 AND verb = 'resume'
               AND state IN ('dispatched','unknown','applied')",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    if count == 0 {
        return Ok(());
    }
    if count != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resumed generation has multiple retained start commands",
        ));
    }
    let command_id = command_id.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "resumed generation has no retained start command id",
        )
    })?;
    let command = load_command_record(tx, &command_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "resume command row is missing"))?;
    let old_generation = command
        .command
        .expected_generation
        .or_else(|| {
            command
                .command
                .generation
                .and_then(|value| value.checked_sub(1))
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume command has no old generation",
            )
        })?;
    let command_id_matches = match native_event.data.get("command_id") {
        None | Some(Value::Null) => true,
        Some(Value::String(reported)) => reported == &command_id,
        Some(_) => false,
    };
    if command.target != Some(agent_num)
        || command.command.verb != "resume"
        || command.command.generation != Some(generation)
        || old_generation.checked_add(1) != Some(generation)
        || !command_id_matches
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "session readiness does not match the exact resumed generation",
        ));
    }
    if command
        .command
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("restart_fresh_native"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        if !result_page::is_restart_resume_intent_tx(tx, &command_id)?
            || projection.native_scope.is_some()
            || projection.native_ref.is_some()
            || ["native_scope", "native_ref"].into_iter().any(|field| {
                native_event
                    .data
                    .get(field)
                    .and_then(Value::as_str)
                    .is_none_or(|value| value.trim().is_empty())
            })
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "fresh restart readiness requires a new native subject",
            ));
        }
        return Ok(());
    }
    let retained_scope = projection
        .native_scope
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume lost its retained native scope",
            )
        })?;
    let retained_ref = projection
        .native_ref
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "resume lost its retained native reference",
            )
        })?;
    if native_event
        .data
        .get("native_scope")
        .and_then(Value::as_str)
        != Some(retained_scope)
        || native_event.data.get("native_ref").and_then(Value::as_str) != Some(retained_ref)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "resumed session readiness changed its retained native subject",
        ));
    }
    Ok(())
}

pub(crate) fn command_cause_for_turn_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<core::EventCause>> {
    if load_turn(tx, agent_num, generation, turn_id)?.is_none() {
        return Ok(None);
    }
    let Some(command_id) = command_id_for_turn_tx(tx, agent_num, generation, turn_id)? else {
        return Ok(None);
    };
    command_cause_tx(tx, &command_id)
}

pub(crate) fn command_id_for_turn_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<String>> {
    let mut statement = tx
        .prepare(
            "SELECT id FROM commands
             WHERE target = ?1 AND generation = ?2 AND turn_id = ?3
               AND verb = 'send' AND state = 'applied'
             ORDER BY id LIMIT 2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![agent_num, generation, turn_id], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?;
    let mut ids = Vec::with_capacity(2);
    for row in rows {
        ids.push(row.map_err(sql_error!())?);
    }
    match ids.as_slice() {
        [command_id] => Ok(Some(command_id.clone())),
        _ => Ok(None),
    }
}

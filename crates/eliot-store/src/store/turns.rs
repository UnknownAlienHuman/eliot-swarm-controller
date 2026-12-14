use super::*;

#[cfg(feature = "inert-wake-test")]
pub(crate) fn seed_wake_turn(tx: &Transaction<'_>) {
    tx.execute(
        "INSERT INTO turns(agent,generation,turn_id,state,started_at,insertion_seq)
         VALUES(1,1,'turn','running',1,1)",
        [],
    )
    .unwrap();
}

#[cfg(feature = "inert-wake-test")]
impl Store {
    pub fn complete_file_wake_test_turn(&mut self) {
        let tx = self.connection.transaction().unwrap();
        idle_wake_agent(&tx);
        tx.execute(
            "UPDATE turns SET state='completed',status='success',outcome='success',completed_at=2
             WHERE agent=1 AND generation=1 AND turn_id='turn'",
            [],
        )
        .unwrap();
        tx.commit().unwrap();
    }
}

pub(crate) struct TurnRecord {
    agent: i64,
    generation: i64,
    turn_id: String,
    state: String,
    status: Option<String>,
    outcome: Option<String>,
    native_status: Option<String>,
    final_text: Option<String>,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    usage: Option<String>,
    /// Configuration revision the turn ran under, copied from its bound
    /// send command at turn creation. 0 when no overlay applied.
    config_revision: i64,
    /// Causal predecessor of a non-success terminal outcome: the command
    /// whose terminal event settled the turn. NULL for success, running
    /// turns and rows settled before predecessors were recorded.
    preceded_by: Option<String>,
    /// Owner provenance: 'owner' only for turns settled by an owner
    /// `turn.resolve` assertion without native terminal evidence, else NULL.
    resolution_source: Option<String>,
    effective_model: Option<String>,
    native_error_message: Option<String>,
    native_trigger: Option<String>,
}

pub(crate) struct TurnInsert<'a> {
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) turn_id: &'a str,
    pub(crate) start_command_id: Option<&'a str>,
    pub(crate) state: TurnState,
    pub(crate) status: Option<&'a str>,
    pub(crate) outcome: Option<&'a str>,
    pub(crate) native_status: Option<&'a str>,
    pub(crate) final_text: Option<&'a str>,
    pub(crate) started_at: Option<i64>,
    pub(crate) completed_at: Option<i64>,
    pub(crate) usage: Option<&'a str>,
    pub(crate) config_revision: i64,
    pub(crate) preceded_by: Option<&'a str>,
    pub(crate) effective_model: Option<&'a str>,
    pub(crate) native_trigger: Option<&'a str>,
}

pub(crate) fn turn_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TurnRecord> {
    Ok(TurnRecord {
        agent: row.get(0)?,
        generation: row.get(1)?,
        turn_id: row.get(2)?,
        state: row.get(3)?,
        status: row.get(4)?,
        outcome: row.get(5)?,
        native_status: row.get(6)?,
        final_text: row.get(7)?,
        started_at: row.get(8)?,
        completed_at: row.get(9)?,
        usage: row.get(10)?,
        config_revision: row.get(11)?,
        preceded_by: row.get(12)?,
        resolution_source: row.get(13)?,
        effective_model: row.get(14)?,
        native_error_message: row.get(15)?,
        native_trigger: row.get(16)?,
    })
}

pub(crate) fn turn_from_record(record: TurnRecord, harness: &str) -> Result<Turn> {
    let usage = record
        .usage
        .as_deref()
        .map(|value| decode_turn_usage(value, harness))
        .transpose()?;
    let state: TurnState = parse_enum(&record.state, "turn state")?;
    let resolution_source = record
        .resolution_source
        .as_deref()
        .map(|value| parse_enum(value, "turn resolution source"))
        .transpose()?;
    let outcome = decode_turn_outcome(
        harness,
        state,
        record.status.as_deref(),
        record.outcome.as_deref(),
        resolution_source,
    )?;
    let native_status = record.native_status.filter(|value| !value.is_empty());
    Ok(Turn {
        agent: format_agent_id(record.agent),
        generation: record.generation,
        turn_id: record.turn_id,
        state,
        status: record.status,
        outcome,
        native_status,
        final_text: record.final_text,
        started_at: record.started_at,
        completed_at: record.completed_at,
        usage,
        config_revision: record.config_revision,
        config: None,
        preceded_by: record.preceded_by.filter(|value| !value.is_empty()),
        resolution_source,
        effective_model: record.effective_model,
        native_error_message: record.native_error_message,
        native_trigger: record.native_trigger,
    })
}

pub(crate) fn decode_turn_outcome(
    harness: &str,
    state: TurnState,
    status: Option<&str>,
    stored_outcome: Option<&str>,
    resolution_source: Option<TurnResolutionSource>,
) -> Result<Option<TurnOutcome>> {
    Ok(match (resolution_source, stored_outcome) {
        (Some(TurnResolutionSource::Unknown), _) => Some(TurnOutcome::Unknown),
        (_, Some(value)) => Some(
            TurnOutcome::parse(value)
                .ok_or_else(|| Error::new(ErrorCode::Internal, "invalid stored turn outcome"))?,
        ),
        (_, None) if state == TurnState::Completed => Some(
            TurnOutcome::classify_legacy_status_for_harness(harness, status),
        ),
        (_, None) => None,
    })
}

pub(crate) fn decode_turn_usage(value: &str, harness: &str) -> Result<TurnUsage> {
    decode_reported_turn_usage(value).map(|usage| usage.normalized(harness))
}

pub(crate) fn decode_reported_turn_usage(value: &str) -> Result<TurnUsage> {
    serde_json::from_str(value).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored turn usage: {error}"),
        )
    })
}

pub(crate) fn late_turn_usage(event: &NativeEvent) -> Result<(&str, TurnUsage)> {
    let turn_id = event.data["turn_id"].as_str().unwrap_or_default();
    require_nonempty(turn_id, "turn usage id")?;
    let usage = serde_json::from_value(event.data["usage"].clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "turn usage report is invalid"))?;
    Ok((turn_id, usage))
}

pub(crate) fn decode_session_usage(value: &str, harness: &str) -> Result<SessionUsage> {
    serde_json::from_str(value)
        .map(|usage: SessionUsage| usage.normalized(harness))
        .map_err(|error| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid stored session usage: {error}"),
            )
        })
}

/// Fleet fallback for generations whose newest terminal turn carries no
/// native turn usage (Muse never sends any). Projects the latest retained
/// session snapshot's cumulative input/output/cache counters into a
/// session-scoped [`TurnUsage`] so `agent.list` never reads heavy session
/// spend as no usage. Returns `None` when the snapshot carries no cumulative
/// counters (context occupancy or cost alone is not usage). Never derives a
/// total and never presents the result as turn expenditure: the inner scope
/// is always `"session"`, paired with the summary's `"session"` marker.
pub(crate) fn session_fallback_usage(snapshot: &SessionUsage) -> Option<TurnUsage> {
    let tokens = snapshot.cumulative_tokens.as_ref()?;
    if tokens.input_tokens.is_none()
        && tokens.output_tokens.is_none()
        && tokens.cache_read_tokens.is_none()
        && tokens.cache_write_tokens.is_none()
    {
        return None;
    }
    Some(TurnUsage {
        scope: Some("session".to_owned()),
        message_id: None,
        input_tokens: tokens.input_tokens,
        output_tokens: tokens.output_tokens,
        reasoning_tokens: None,
        thinking_tokens: None,
        cache_read_tokens: tokens.cache_read_tokens,
        cache_write_tokens: tokens.cache_write_tokens,
        total_tokens: None,
        first_call_input_tokens: None,
        provider_cost: None,
    })
}

pub(crate) fn load_turn(
    connection: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> Result<Option<Turn>> {
    let record = connection
        .query_row(
            "SELECT agent, generation, turn_id, state, status, outcome, native_status,
                    final_text, started_at, completed_at, usage, config_revision, preceded_by,
                    resolution_source, effective_model, native_error_message, native_trigger
             FROM turns WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
            params![agent, generation, turn_id],
            turn_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    record
        .map(|record| {
            let harness = load_harness_by_num(connection, agent)?;
            turn_from_record(record, &harness)
        })
        .transpose()
}

/// Stored harness for one agent row, used to classify legacy turn rows that
/// carry no canonical outcome. Missing agent rows classify generically.
fn load_harness_by_num(connection: &Connection, agent: i64) -> Result<String> {
    connection
        .query_row("SELECT harness FROM agents WHERE id = ?1", [agent], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .map_err(sql_error!())
        .map(|harness| harness.unwrap_or_default())
}

pub(crate) fn insert_turn(tx: &Transaction<'_>, turn: TurnInsert<'_>) -> Result<()> {
    // Keep cursors stable across native readback, retention and VACUUM.
    let insertion_seq: i64 = db!(tx.query_row(
        "UPDATE turn_insertion_sequence SET last_seq = last_seq + 1
         WHERE singleton = 1 RETURNING last_seq",
        [],
        |row| row.get(0),
    ));
    db!(tx.execute(
        "INSERT INTO turns(agent, generation, turn_id, start_command_id, state, status, outcome, native_status,
                           final_text, started_at, completed_at, usage, config_revision,
                           preceded_by, effective_model, insertion_seq, native_trigger, assignment_usage)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                 (SELECT assignment_usage FROM commands
                  WHERE id = ?4 AND verb = 'send' AND target = ?1 AND generation = ?2))",
        params![
            turn.agent,
            turn.generation,
            turn.turn_id,
            turn.start_command_id,
            turn_state_name(turn.state),
            turn.status,
            turn.outcome,
            turn.native_status,
            turn.final_text,
            turn.started_at,
            turn.completed_at,
            turn.usage,
            turn.config_revision,
            turn.preceded_by,
            turn.effective_model,
            insertion_seq,
            turn.native_trigger,
        ],
    ));
    Ok(())
}

pub(crate) fn delete_agent_tree_turns(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "DELETE FROM turns WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

pub(crate) fn mark_active_turn_unknown(
    c: &Connection,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown', completed_at = ?1
                 WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4",
        params![completed_at, agent, generation, turn_id],
    )
}

pub(crate) fn mark_running_native_child_turn_unknown(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown' WHERE agent = ?1 AND generation = ?2
                 AND turn_id = ?3 AND state = 'running'",
        params![agent, generation, turn_id],
    )
}

pub(crate) fn complete_owner_interrupted_turn(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
    completed_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'completed', status = 'interrupted_by_owner',
           outcome = 'interrupted', completed_at = COALESCE(completed_at, ?4),
           resolution_source = 'owner'
         WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
        params![agent, generation, turn_id, completed_at],
    )
}

pub(crate) fn mark_stopped_turn_unknown(
    c: &Connection,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = 'unknown', completed_at = COALESCE(completed_at, ?1)
         WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4 AND state <> 'unknown'",
        params![completed_at, agent, generation, turn_id],
    )
}

pub(crate) fn clear_native_followup_pending(
    c: &Connection,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET native_followup_pending = 0
             WHERE agent = ?1 AND generation = ?2 AND native_followup_pending = 1",
        params![agent, generation],
    )
}

pub(crate) fn increment_turn_tool_calls(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET tool_calls = tool_calls + 1
             WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3
               AND state IN ('running', 'unknown')",
        params![agent, generation, turn_id],
    )
}

pub(crate) fn merge_completed_turn_usage(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
    usage: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET usage=?4
          WHERE agent=?1 AND generation=?2 AND turn_id=?3 AND state='completed'",
        params![agent, generation, turn_id, usage],
    )
}

pub(crate) fn bind_native_turn_command(
    c: &Connection,
    command_id: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET start_command_id = ?1
                 WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4 AND state = 'running'
                   AND native_trigger IS NOT NULL AND start_command_id IS NULL
                   AND native_wake_cancel_reason IS NULL",
        params![command_id, agent, generation, turn_id],
    )
}

pub(crate) fn record_native_wake_cancel_reason(
    c: &Connection,
    reason: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET native_wake_cancel_reason = ?1
             WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4",
        params![reason, agent, generation, turn_id],
    )
}

pub(crate) fn record_turn_message(
    c: &Connection,
    text: &str,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET final_text = ?1, messages = messages + 1
             WHERE agent = ?2 AND generation = ?3 AND turn_id = ?4
               AND state IN ('running', 'unknown')",
        params![text, agent, generation, turn_id],
    )
}

pub(crate) fn clear_unknown_turn_placeholder(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET outcome = NULL, preceded_by = NULL
                 WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3 AND state = 'unknown'",
        params![agent, generation, turn_id],
    )
}

pub(crate) fn clear_turn_effective_model(
    c: &Connection,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET effective_model = NULL
         WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
        params![agent, generation, turn_id],
    )
}

pub(crate) fn resolve_owner_unknown_turn(
    c: &Connection,
    status: &str,
    outcome: &str,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = ?2, outcome = ?3, completed_at = ?4, resolution_source = 'owner'
             WHERE agent = ?5 AND generation = ?6 AND turn_id = ?7 AND state = 'unknown'",
        params![turn_state_name(TurnState::Completed), status, outcome, completed_at, agent, generation, turn_id],
    )
}

pub(crate) fn resolve_historical_unknown_turn(
    c: &Connection,
    status: &str,
    outcome: &str,
    completed_at: i64,
    agent: i64,
    generation: i64,
    turn_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state='completed',status=?1,outcome=?2,
                     completed_at=COALESCE(completed_at,?3),resolution_source=NULL
                 WHERE agent=?4 AND generation=?5 AND turn_id=?6 AND state='unknown'",
        params![status, outcome, completed_at, agent, generation, turn_id],
    )
}

pub(crate) struct NativeTerminalTurnWrite<'a> {
    pub(crate) state: TurnState,
    pub(crate) status: Option<&'a str>,
    pub(crate) outcome: Option<&'a str>,
    pub(crate) native_status: Option<&'a str>,
    pub(crate) final_text: Option<&'a str>,
    pub(crate) completed_at: i64,
    pub(crate) usage: Option<&'a str>,
    pub(crate) preceded_by: Option<&'a str>,
    pub(crate) native_error_message: Option<&'a str>,
    pub(crate) effective_model: Option<&'a str>,
    pub(crate) native_followup_pending: bool,
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) turn_id: &'a str,
}

pub(crate) fn apply_native_terminal_turn(
    c: &Connection,
    write: NativeTerminalTurnWrite<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = COALESCE(?2, status),
                              outcome = COALESCE(?3, outcome),
                              native_status = COALESCE(?4, native_status),
                              final_text = COALESCE(?5, final_text), completed_at = ?6,
                              usage = COALESCE(?7, usage),
                              preceded_by = COALESCE(?8, preceded_by),
                              native_error_message = COALESCE(?9, native_error_message),
                              effective_model = COALESCE(?10, effective_model),
                              native_followup_pending = ?11
             WHERE agent = ?12 AND generation = ?13 AND turn_id = ?14",
        params![
            turn_state_name(write.state),
            write.status,
            write.outcome,
            write.native_status,
            write.final_text,
            write.completed_at,
            write.usage,
            write.preceded_by,
            write.native_error_message,
            write.effective_model,
            write.native_followup_pending,
            write.agent,
            write.generation,
            write.turn_id,
        ],
    )
}

pub(crate) struct ObserverTurnFactWrite<'a> {
    pub(crate) state: TurnState,
    pub(crate) status: Option<&'a str>,
    pub(crate) outcome: Option<&'a str>,
    pub(crate) native_status: Option<&'a str>,
    pub(crate) final_text: Option<&'a str>,
    pub(crate) started_at: Option<i64>,
    pub(crate) completed_at: Option<i64>,
    pub(crate) usage: Option<&'a str>,
    pub(crate) message_increment: i64,
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) turn_id: &'a str,
}

pub(crate) fn update_observer_turn_fact(
    c: &Connection,
    write: ObserverTurnFactWrite<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE turns SET state = ?1, status = ?2, outcome = COALESCE(?3, outcome),
                              native_status = COALESCE(?4, native_status),
                              final_text = ?5, started_at = ?6, completed_at = ?7,
                              usage = COALESCE(?8, usage), messages = messages + ?9
             WHERE agent = ?10 AND generation = ?11 AND turn_id = ?12",
        params![
            turn_state_name(write.state),
            write.status,
            write.outcome,
            write.native_status,
            write.final_text,
            write.started_at,
            write.completed_at,
            write.usage,
            write.message_increment,
            write.agent,
            write.generation,
            write.turn_id,
        ],
    )
}

pub(super) fn turn_state_name(state: TurnState) -> &'static str {
    match state {
        TurnState::Running => "running",
        TurnState::Completed => "completed",
        TurnState::Unknown => "unknown",
    }
}

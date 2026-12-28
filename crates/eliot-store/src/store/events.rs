use super::*;

/// Event sequence stays monotonic when retained event rows are pruned.
pub(crate) fn event_high_water(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "SELECT MAX(
             COALESCE((SELECT MAX(seq) FROM events), 0),
             COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'events'), 0)
         )",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) struct EventRecord {
    seq: i64,
    ts: i64,
    kind: String,
    agent: Option<i64>,
    generation: Option<i64>,
    source: String,
    native_id: Option<String>,
    data: String,
    subject: Option<String>,
    cause: Option<String>,
}

pub(crate) struct EventInsert<'a> {
    pub(crate) ts: i64,
    pub(crate) kind: &'a str,
    pub(crate) family: Option<&'a str>,
    pub(crate) agent: Option<i64>,
    pub(crate) generation: Option<i64>,
    pub(crate) source: &'a str,
    pub(crate) native_id: Option<&'a str>,
    pub(crate) cursor: Option<&'a str>,
    pub(crate) payload_digest: Option<&'a [u8]>,
    pub(crate) subject: Option<EventSubject>,
    pub(crate) cause: Option<core::EventCause>,
    pub(crate) data: Value,
}

pub(crate) struct DaemonEventInput<'a> {
    ts: i64,
    kind: &'a str,
    family: &'a str,
    agent: Option<i64>,
    generation: Option<i64>,
    data: Value,
    pub(crate) cause: Option<core::EventCause>,
}

impl<'a> DaemonEventInput<'a> {
    pub(crate) fn new(
        ts: i64,
        kind: &'a str,
        family: &'a str,
        agent: Option<i64>,
        generation: Option<i64>,
        data: Value,
    ) -> Self {
        Self {
            ts,
            kind,
            family,
            agent,
            generation,
            data,
            cause: None,
        }
    }

    pub(crate) fn with_cause(mut self, cause: core::EventCause) -> Self {
        self.cause = Some(cause);
        self
    }
}

pub(crate) struct NativeEventInsert<'a> {
    pub(crate) ts: i64,
    pub(crate) native_event: &'a NativeEvent,
    pub(crate) family: &'a str,
    pub(crate) agent: i64,
    pub(crate) generation: i64,
    pub(crate) source: &'a str,
    pub(crate) cursor: Option<&'a str>,
    pub(crate) payload_digest: &'a [u8],
    pub(crate) subject: Option<EventSubject>,
    pub(crate) cause: Option<core::EventCause>,
}

/// Common direct/rule/script admission event boundary. The caller first binds
/// the new command row; every returned event associated with that command uses
/// this same compare-and-swap, including events without data.command_id.
pub(super) fn annotate_admission_event_cause_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    cause: &core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(cause, Some(&cause.command_id))?;
    if event.source != "daemon"
        || event
            .cause
            .as_ref()
            .is_some_and(|old| old.command_id != cause.command_id)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission event is not bound to its causal command",
        ));
    }
    let original = event.cause.as_ref().map(encode_json).transpose()?;
    let encoded = encode_json(cause)?;
    let changed = tx
        .execute(
            "UPDATE events SET cause = ?1 WHERE seq = ?2 AND source = 'daemon' AND cause IS ?3",
            params![encoded, event.seq, original],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cause FROM events WHERE seq = ?1",
                [event.seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        if decode_event_cause(stored.as_deref(), Some(&cause.command_id)).as_ref() != Some(cause) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "admission event cause changed before annotation",
            ));
        }
    }
    event.cause = Some(cause.clone());
    Ok(())
}

pub(crate) fn annotate_new_event_cause_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    cause: core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(&cause, None)?;
    if event.source != "daemon" {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "only a newly committed daemon event can inherit a controller cause",
        ));
    }
    let encoded = encode_json(&cause)?;
    let changed = tx
        .execute(
            "UPDATE events SET cause = ?1 WHERE seq = ?2 AND source = 'daemon' AND cause IS NULL",
            params![encoded, event.seq],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cause FROM events WHERE seq = ?1",
                [event.seq],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        if decode_event_cause(stored.as_deref(), None).as_ref() != Some(&cause) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "event cause could not be bound to its newly committed event",
            ));
        }
    }
    event.cause = Some(cause);
    Ok(())
}

pub(crate) fn annotate_owner_events(
    tx: &Transaction<'_>,
    events: &mut [Event],
    process: Option<&OwnerProcess>,
) -> Result<()> {
    let Some(process) = process else {
        return Ok(());
    };
    let process = json!(process);
    for event in events {
        if !event.kind.starts_with("command.") {
            continue;
        }
        let mut data = event.data.clone();
        data["owner_process"] = process.clone();
        let encoded = encode_json(&data)?;
        if encoded.len() > MAX_EVENT_BYTES {
            continue;
        }
        tx.execute(
            "UPDATE events SET data = ?1 WHERE seq = ?2",
            params![encoded, event.seq],
        )
        .map_err(sql_error!())?;
        event.data = data;
    }
    Ok(())
}

pub(crate) fn owner_submission_event_tx(
    tx: &Transaction<'_>,
    method: &str,
    mutation_id: Option<&str>,
    process: &OwnerProcess,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        "owner.submitted",
        "owner",
        None,
        None,
        json!({"method": method, "mutation_id": mutation_id, "owner_process": process}),
    )
}

pub(crate) fn insert_daemon_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    family: &str,
    agent: Option<i64>,
    generation: Option<i64>,
    data: Value,
) -> Result<Event> {
    insert_daemon_event_input(
        tx,
        DaemonEventInput::new(ts, kind, family, agent, generation, data),
    )
}

// The parent operation's final receipt is written later in the transaction.
// Freeze its origin once for both the new Task and its creation event.
pub(crate) fn insert_child_created_event(
    tx: &Transaction<'_>,
    now: i64,
    parent: &str,
    child: &str,
    operation: &str,
    slot: usize,
    status: core::api::TaskStatus,
) -> Result<Event> {
    let mut input = DaemonEventInput::new(
        now,
        "task.created",
        "task",
        None,
        None,
        json!({"task_id":child, "parent_id":parent, "rev":1, "status":status}),
    );
    input.cause =
        trigger_checkpoints::record_child_birth_tx(tx, parent, child, operation, slot, now)?;
    insert_daemon_event_input(tx, input)
}

pub(crate) fn insert_task_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    task: &str,
    data: Value,
) -> Result<Event> {
    let family = if kind == "x.user.notify" {
        "daemon"
    } else {
        "task"
    };
    let mut input = DaemonEventInput::new(ts, kind, family, None, None, data);
    input.cause = trigger_checkpoints::task_event_cause(tx, task)?;
    let event = insert_daemon_event_input(tx, input)?;
    crate::tasks::record_manager_evidence_tx(tx, kind, event.seq, &event.data)?;
    // Both refusal DTOs lack a Task field. Keep their wire shape and bind
    // their producer in the same column used for scoped runtime events.
    if kind == "task.claim_blocked" {
        db!(tx.execute(
            "UPDATE events SET task_id=?1 WHERE seq=?2",
            params![task, event.seq]
        ));
    }
    Ok(event)
}

pub(crate) fn insert_daemon_event_input(
    tx: &Transaction<'_>,
    event: DaemonEventInput<'_>,
) -> Result<Event> {
    let subject = match (event.agent, event.generation) {
        (Some(agent), Some(generation)) => event_subject_for_generation(tx, agent, generation)?,
        _ => None,
    };
    insert_event(
        tx,
        EventInsert {
            ts: event.ts,
            kind: event.kind,
            family: Some(event.family),
            agent: event.agent,
            generation: event.generation,
            source: "daemon",
            native_id: None,
            cursor: None,
            payload_digest: None,
            subject,
            cause: event.cause,
            data: event.data,
        },
    )
}

pub(crate) fn record_retired_task_control_boundary_tx(
    tx: &Transaction<'_>,
    seq: i64,
    at: i64,
    task: &str,
    operation: &str,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO events(seq,ts,kind,family,source,data)
         VALUES (?1,?2,'task.budget_control_retired','task','daemon',?3)",
        params![
            seq,
            at,
            encode_json(&json!({"task_id":task,"operation_id":operation}))?
        ],
    ));
    Ok(())
}

// Keep event-table mutations in the table owner. Callers retain their existing
// transactions, coverage writes, and affected-row handling.
pub(crate) fn delete_agent_tree_events_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM events WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

pub(crate) fn delete_events_where_tx(
    tx: &Transaction<'_>,
    filter: &str,
    bindings: impl rusqlite::Params,
) -> rusqlite::Result<usize> {
    tx.execute(&format!("DELETE FROM events WHERE {filter}"), bindings)
}

pub(crate) fn update_native_warning_event_tx(
    tx: &Transaction<'_>,
    data: &str,
    seq: i64,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE events SET data=?1 WHERE seq=?2", params![data, seq])
}

pub(crate) fn insert_daemon_command_event(
    tx: &Transaction<'_>,
    ts: i64,
    kind: &str,
    agent: Option<i64>,
    generation: Option<i64>,
    command_id: &str,
    data: Value,
) -> Result<Event> {
    insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(ts, kind, "command", agent, generation, data),
    )
}

pub(crate) fn insert_daemon_event_for_command(
    tx: &Transaction<'_>,
    command_id: &str,
    mut event: DaemonEventInput<'_>,
) -> Result<Event> {
    if event
        .data
        .get("command_id")
        .and_then(Value::as_str)
        .is_some_and(|event_command_id| event_command_id != command_id)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "daemon event command id differs from its verified producer",
        ));
    }
    let command = load_command_record(tx, command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "daemon command event references a missing command",
        )
    })?;
    let bound = !event
        .agent
        .is_some_and(|agent| command.target != Some(agent))
        && !event
            .generation
            .is_some_and(|generation| command.command.generation != Some(generation));
    event.cause = if bound {
        command_cause_tx(tx, command_id)?
    } else {
        None
    };
    insert_daemon_event_input(tx, event)
}

pub(crate) fn event_subject_for_generation(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
) -> Result<Option<EventSubject>> {
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Ok(None);
    };
    if agent.generation != generation {
        return Ok(None);
    }
    Ok(Some(EventSubject::from(&agent)))
}

pub(crate) fn insert_native_event(
    tx: &Transaction<'_>,
    event: NativeEventInsert<'_>,
) -> Result<Event> {
    insert_event(
        tx,
        EventInsert {
            ts: event.ts,
            kind: &event.native_event.kind,
            family: Some(event.family),
            agent: Some(event.agent),
            generation: Some(event.generation),
            source: event.source,
            native_id: Some(&event.native_event.native_id),
            cursor: event.cursor,
            payload_digest: Some(event.payload_digest),
            subject: event.subject,
            cause: event.cause,
            data: event.native_event.data.clone(),
        },
    )
}

pub(crate) fn insert_task_native_event(
    tx: &Transaction<'_>,
    mut event: EventInsert<'_>,
    scope: &core::CommandScope,
    runtime_id: &str,
    current: bool,
) -> Result<Event> {
    bind_task_data(&mut event.data, scope, runtime_id, current)?;
    insert_bound_task_event(tx, event, scope, runtime_id, current, None)
}

pub(crate) fn bind_task_data(
    data: &mut Value,
    scope: &core::CommandScope,
    runtime_id: &str,
    current: bool,
) -> Result<()> {
    let data = data.as_object_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Task native event data must be an object",
        )
    })?;
    data.insert("task_id".to_owned(), json!(scope.task));
    data.insert("scope".to_owned(), json!(scope));
    data.insert("runtime_id".to_owned(), json!(runtime_id));
    data.insert("current".to_owned(), Value::Bool(current));
    Ok(())
}

// Like a native warning, the first receipt keeps its identity and sequence.
// Only new journal-bound rows have a replaceable usage annotation.
pub(crate) fn update_child_usage(
    tx: &Transaction<'_>,
    runtime: &core::CommandScope,
    data: &Value,
    encoded: &str,
) -> Result<bool> {
    Ok(db!(tx.execute(
        "UPDATE events SET data=CASE
           WHEN json_extract(data,'$.usage_frame')>json_extract(?7,'$.usage_frame') THEN data
           ELSE json_set(data,
               '$.usage_frame', ?7 -> '$.usage_frame',
               '$.state', ?7 -> '$.state',
               '$.outcome', ?7 -> '$.outcome',
               '$.effective_model', ?7 -> '$.effective_model',
               '$.usage', ?7 -> '$.usage',
               '$.usage_incomplete', json(CASE WHEN json_type(data,'$.usage_incomplete')='true'
                   THEN 'true' ELSE ?7 -> '$.usage_incomplete' END)) END
         WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4
           AND native_id IS NOT NULL AND kind='turn.native_child_usage' AND source='runtime' AND family='turn'
           AND json_extract(data,'$.child_session_id')=?5 AND json_extract(data,'$.child_turn_id')=?6
           AND json_extract(data,'$.scope.op_id')=json_extract(?7,'$.scope.op_id')
           AND json_extract(data,'$.turn_id')=json_extract(?7,'$.turn_id')
           AND json_extract(data,'$.usage_frame') IS NOT NULL",
        params![runtime.task,runtime.r#gen,runtime.attempt_id,runtime.op_id,
            data["child_session_id"].as_str(),data["child_turn_id"].as_str(),encoded]
    )) != 0)
}

pub(crate) fn insert_bound_task_event(
    tx: &Transaction<'_>,
    mut event: EventInsert<'_>,
    scope: &core::CommandScope,
    runtime_id: &str,
    current: bool,
    encoded: Option<&str>,
) -> Result<Event> {
    event.cause = trigger_checkpoints::task_event_cause(tx, &scope.task)?;
    let stored = insert_event_inner(tx, event, encoded)?;
    db!(tx.execute(
        "UPDATE events
         SET task_id=?1,task_rev=?2,task_gen=?3,attempt_id=?4,runtime_id=?5,current=?6
         WHERE seq=?7",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            runtime_id,
            current,
            stored.seq
        ],
    ));
    Ok(stored)
}

pub(crate) fn encode_event_data(data: &Value) -> Result<String> {
    let encoded = encode_json(data)?;
    if encoded.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "persisted event data exceeds 64 KiB",
        ));
    }
    Ok(encoded)
}

pub(crate) fn insert_event(tx: &Transaction<'_>, event: EventInsert<'_>) -> Result<Event> {
    insert_event_inner(tx, event, None)
}

fn insert_event_inner(
    tx: &Transaction<'_>,
    mut event: EventInsert<'_>,
    mut encoded: Option<&str>,
) -> Result<Event> {
    if event.kind == "turn.unknown" {
        encoded = None;
        let fields = event.data.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "unknown turn event must be an object",
            )
        })?;
        fields.insert("outcome".to_owned(), json!(core::TurnOutcome::Unknown));
        if let Some(cause) = event
            .cause
            .as_ref()
            .filter(|c| event.agent.is_some() || c.trigger_path.is_empty())
        {
            fields
                .entry("command_id")
                .or_insert_with(|| json!(cause.command_id));
        }
    }
    let policy = core::SecretPolicy::default();
    // Daemon Task facts feed analyst and manager inputs, not just diagnostics.
    let task_payload = event.source == "daemon" && event.family == Some("task");
    let sensitive_data = if task_payload {
        policy.contains_payload_secret(&event.data)
    } else {
        policy.contains_native_key(&event.data)
    };
    if [
        Some(event.kind),
        Some(event.source),
        event.family,
        event.native_id,
        event.cursor,
    ]
    .into_iter()
    .flatten()
    .any(|value| policy.contains_sensitive_output(value))
        || sensitive_data
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "event binding contains a credential",
        ));
    }
    if !task_payload && policy.redact_values(&mut event.data) {
        encoded = None;
    }
    let fresh;
    let data_json = if let Some(data) = encoded {
        data
    } else {
        fresh = encode_event_data(&event.data)?;
        &fresh
    };
    let subject_json = event.subject.as_ref().map(encode_json).transpose()?;
    if let Some(cause) = &event.cause {
        validate_event_cause_shape(cause, None)?;
    }
    let cause_json = event.cause.as_ref().map(encode_json).transpose()?;
    if [&subject_json, &cause_json]
        .into_iter()
        .flatten()
        .any(|value| policy.contains_sensitive_output(value))
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "event subject or cause contains a credential",
        ));
    }
    let mut insert = db!(
        tx.prepare_cached(
            "INSERT INTO events(ts, kind, family, agent, generation, source, native_id,
                            cursor, payload_digest, data, subject, cause)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)"
        ),
        "prepare INSERT INTO events"
    );
    db!(
        insert.execute(params![
            event.ts,
            event.kind,
            event.family,
            event.agent,
            event.generation,
            event.source,
            event.native_id,
            event.cursor,
            event.payload_digest,
            data_json,
            subject_json,
            cause_json,
        ]),
        "execute INSERT INTO events"
    );
    let seq = tx.last_insert_rowid();
    if matches!(event.kind, "turn.completed" | "turn.resolved")
        && event.data["outcome"] == "interrupted"
        && ((event.kind == "turn.completed"
            && event.source == "stream"
            && event.native_id.is_some())
            || (event.kind == "turn.resolved"
                && event.source == "daemon"
                && event.data["resolution_source"] == "native"))
    {
        record_native_interruption(
            tx,
            event.agent,
            event.generation,
            event.data["turn_id"].as_str(),
        )?;
    }
    if event.kind == "session.usage"
        && let (Some(agent), Some(generation)) = (event.agent, event.generation)
    {
        usage::context::record(tx, seq, agent, generation, event.ts, &event.data)?;
    }

    Ok(Event {
        seq,
        ts: event.ts,
        kind: event.kind.to_owned(),
        agent: event.agent.map(format_agent_id),
        generation: event.generation,
        source: event.source.to_owned(),
        native_id: event.native_id.map(ToOwned::to_owned),
        data: event.data,
        subject: event.subject,
        cause: event.cause,
    })
}

pub(crate) fn event_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        seq: row.get(0)?,
        ts: row.get(1)?,
        kind: row.get(2)?,
        agent: row.get(3)?,
        generation: row.get(4)?,
        source: row.get(5)?,
        native_id: row.get(6)?,
        data: row.get(7)?,
        subject: row.get(8)?,
        cause: row.get(9)?,
    })
}

pub(crate) fn event_from_record(record: EventRecord) -> Result<Event> {
    let subject = record
        .subject
        .as_deref()
        .map(decode_json)
        .transpose()?
        .map(|value| {
            serde_json::from_value::<EventSubject>(value)
                .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))
        })
        .transpose()?;
    let cause = decode_event_cause(record.cause.as_deref(), None);
    Ok(Event {
        seq: record.seq,
        ts: record.ts,
        kind: record.kind,
        agent: record.agent.map(format_agent_id),
        generation: record.generation,
        source: record.source,
        native_id: record.native_id,
        data: decode_json(&record.data)?,
        subject,
        cause,
    })
}

pub(super) fn validate_event_cause_shape(
    cause: &core::EventCause,
    expected_command_id: Option<&str>,
) -> Result<()> {
    cause.validate()?;
    if expected_command_id.is_some_and(|expected| expected != cause.command_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "event cause binding is invalid",
        ));
    }
    Ok(())
}

pub(crate) fn decode_event_cause(
    encoded: Option<&str>,
    expected_command_id: Option<&str>,
) -> Option<core::EventCause> {
    let cause = serde_json::from_str::<core::EventCause>(encoded?).ok()?;
    validate_event_cause_shape(&cause, expected_command_id).ok()?;
    Some(cause)
}

/// Resolve the Store-owned source family for a normalized native event kind.
pub fn family_for_kind(kind: &str) -> Result<&'static str> {
    match kind {
        "session.ready"
        | "session.ended"
        | "session.usage"
        | "session.context.compacted"
        | eliot_core::UNCLASSIFIED_NATIVE_EVENT
        | eliot_core::NATIVE_WARNING_EVENT
        | "quota.observed" => Ok("session"),
        "turn.started"
        | "turn.completed"
        | "turn.usage"
        | "turn.unknown"
        | "turn.input_bound"
        | "turn.model_observed"
        | "turn.notice" => Ok("turn"),
        "message.completed" => Ok("message"),
        "tool.started"
        | "tool.completed"
        | "tool.background_ended"
        | "tool.file.edited"
        | "hook.before_tool"
        | "hook.after_tool" => Ok("tool"),
        "hook.before_model" => Ok("turn"),
        "request.opened" | "request.resolved" | "request.closed" => Ok("request"),
        other => Err(Error::new(
            ErrorCode::Unsupported,
            format!("L1 Store does not persist native event {other}"),
        )),
    }
}

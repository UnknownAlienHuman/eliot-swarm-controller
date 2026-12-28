use super::*;

pub(super) const UPDATE_LINKED_INPUT_SQL: &str = "UPDATE commands SET args = ?1, updated_at = ?2
                         WHERE id = ?3 AND state IN ('accepted', 'queued')";
pub(super) const UPDATE_SEND_ARGS_SQL: &str =
    "UPDATE commands SET args = ?1, updated_at = ?2 WHERE id = ?3";

pub(crate) fn mark_deleted_children_pruned(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET children_pruned=1 WHERE id IN (
             SELECT c.parent_command FROM deleted_commands d JOIN commands c ON c.id=d.id
             WHERE c.parent_command NOT IN (SELECT id FROM deleted_commands))",
        [],
    )
}

pub(crate) fn set_command_config_revision(
    c: &Connection,
    revision: i64,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = ?1 WHERE id = ?2",
        params![revision, id],
    )
}

pub(crate) fn inherit_command_config_revision(c: &Connection, id: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = 1 WHERE id = ?1",
        [id],
    )
}

pub(crate) fn stamp_send_command_config(
    c: &Connection,
    revision: i64,
    assignment_usage: Option<&str>,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET config_revision = ?1, assignment_usage = ?2 WHERE id = ?3",
        params![revision, assignment_usage, id],
    )
}

pub(crate) fn move_steer_to_next_input(
    c: &Connection,
    id: &str,
    outcome: &str,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args = json_set(args, '$.point', 'next_input'),
            turn_id = NULL, state = 'accepted', outcome = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, outcome, updated_at],
    )
}

pub(crate) fn set_command_turn_id(
    c: &Connection,
    turn_id: &str,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET turn_id = ?1 WHERE id = ?2",
        params![turn_id, id],
    )
}

pub(crate) fn capture_stop_expected_turn(
    c: &Connection,
    turn_id: &str,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET expected_turn_id = ?1
             WHERE id = ?2 AND state IN ('accepted', 'queued')",
        params![turn_id, id],
    )
}

pub(crate) fn link_interrupt_fallback_stop(
    c: &Connection,
    interrupt_id: &str,
    stop_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command = ?1, link_kind = 'interrupt_stop', ordinal = 0
                 WHERE id = ?2",
        params![interrupt_id, stop_id],
    )
}

pub(crate) fn set_command_outcome(
    c: &Connection,
    outcome: &str,
    id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET outcome=?1 WHERE id=?2",
        params![outcome, id],
    )
}

pub(crate) fn link_handoff_child(
    c: &Connection,
    parent: &str,
    ordinal: i64,
    child: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='handoff',ordinal=?2 WHERE id=?3",
        params![parent, ordinal, child],
    )
}

pub(crate) fn refresh_handoff_parent(
    c: &Connection,
    brief_state: &str,
    successor_gate: &str,
    updated_at: i64,
    parent: &str,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE commands SET outcome=json_set(outcome,'$.brief_state',?1,'$.successor_gate',?2),updated_at=?3 WHERE id=?4",params![brief_state,successor_gate,updated_at,parent])
}

pub(crate) fn link_selector_child(
    c: &Connection,
    parent: &str,
    link_kind: &str,
    ordinal: i64,
    child: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands
                 SET parent_command = ?1, link_kind = ?2, ordinal = ?3
                 WHERE id = ?4 AND parent_command IS NULL
                   AND link_kind IS NULL AND ordinal IS NULL",
        params![parent, link_kind, ordinal, child],
    )
}

pub(crate) fn bind_owner_stop_to_send_turn(
    c: &Connection,
    turn_id: &str,
    agent: i64,
    generation: i64,
    send_command_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET expected_turn_id = ?1
         WHERE target = ?2 AND generation = ?3 AND verb = 'stop' AND principal = 'owner'
           AND state IN ('dispatched','unknown') AND expected_turn_id IS NULL
           AND EXISTS (
             SELECT 1 FROM events AS stop_dispatch
             WHERE stop_dispatch.agent=?2 AND stop_dispatch.generation=?3
               AND stop_dispatch.kind='command.dispatched'
               AND json_extract(stop_dispatch.data,'$.command_id')=commands.id
               AND stop_dispatch.seq > (
                 SELECT MAX(send_dispatch.seq) FROM events AS send_dispatch
                 WHERE send_dispatch.agent=?2 AND send_dispatch.generation=?3
                   AND send_dispatch.kind='command.dispatched'
                   AND json_extract(send_dispatch.data,'$.command_id')=?4
               )
           )",
        params![turn_id, agent, generation, send_command_id],
    )
}

pub(crate) fn promote_deferred_sends(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    updated_at: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare_cached(
        "UPDATE commands SET generation=?2, updated_at=?3
         WHERE target=?1 AND generation<?2 AND verb='send' AND state IN ('accepted','queued')
           AND EXISTS (SELECT 1 FROM restart_deferred_sends d
               JOIN agents a ON a.id=?1 AND a.generation=?2
                 AND a.state IN ('idle','busy','waiting')
                 AND a.native_scope=d.native_scope AND a.native_ref=d.native_ref
               WHERE d.command_id=commands.id)
         RETURNING id",
    )?;
    statement
        .query_map(params![agent, generation, updated_at], |row| {
            row.get::<_, String>(0)
        })?
        .collect()
}

/// A partially retired expansion must never look like a complete child page.
pub(crate) fn retire_command_links<'a>(
    tx: &Transaction<'_>,
    links: impl Iterator<Item = (Option<&'a str>, Option<&'a str>)>,
) -> rusqlite::Result<()> {
    let mut mark =
        tx.prepare("UPDATE commands SET children_pruned=1 WHERE id=?1 AND children_pruned=0")?;
    let mut detach = tx.prepare(
        "UPDATE commands SET parent_command=NULL, link_kind=NULL, ordinal=NULL
         WHERE id=?1 AND parent_command IS NOT NULL",
    )?;
    for (parent, pinned) in links {
        if let Some(parent) = parent {
            mark.execute([parent])?;
        }
        if let Some(id) = pinned {
            detach.execute([id])?;
        }
    }
    Ok(())
}

pub(crate) struct CommandDeleter<'a> {
    statement: rusqlite::Statement<'a>,
}

impl CommandDeleter<'_> {
    pub(crate) fn delete(&mut self, id: &str) -> rusqlite::Result<usize> {
        self.statement.execute([id])
    }
}

pub(crate) fn prepare_command_deleter<'a>(
    tx: &'a Transaction<'_>,
) -> rusqlite::Result<CommandDeleter<'a>> {
    Ok(CommandDeleter {
        statement: tx.prepare("DELETE FROM commands WHERE id=?1")?,
    })
}

pub(crate) fn record_switch_source_stop(
    c: &Connection,
    stop_id: &str,
    switch_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args=json_set(args, '$.switch_source_stop_command', ?1)
                 WHERE id=?2",
        params![stop_id, switch_id],
    )
}

pub(crate) fn link_switch_source_stop(
    c: &Connection,
    switch_id: &str,
    stop_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=3 WHERE id=?2",
        params![switch_id, stop_id],
    )
}

pub(crate) fn set_switch_checkout_args(
    c: &Connection,
    args: &str,
    switch_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET args=?1 WHERE id=?2",
        params![args, switch_id],
    )
}

pub(crate) fn link_switch_launch(
    c: &Connection,
    switch_id: &str,
    launch_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=0 WHERE id=?2",
        params![switch_id, launch_id],
    )
}

pub(crate) fn link_switch_handoff(
    c: &Connection,
    switch_id: &str,
    handoff_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=1 WHERE id=?2",
        params![switch_id, handoff_id],
    )
}

pub(crate) fn link_switch_disposal(
    c: &Connection,
    switch_id: &str,
    disposal_id: &str,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET parent_command=?1,link_kind='switch',ordinal=2 WHERE id=?2",
        params![switch_id, disposal_id],
    )
}

pub(crate) fn refresh_disposal_parent_command(
    c: &Connection,
    child: &CommandRecordRaw,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE commands SET outcome=json_set(outcome,'$.disposal_state',?2,'$.disposal_reason',
             json_extract(?4,'$.message')), updated_at=?3
         WHERE id=?5 AND method='swarm.switch' AND state='failed'
           AND json_extract(outcome,'$.disposal_command')=?1",
        params![
            child.id,
            child.state,
            updated_at,
            child.outcome,
            child.parent_command
        ],
    )
}

pub(crate) const COMMAND_METHOD: &str = "command.submit";

pub(super) const COMMAND_RECORD_SELECT: &str = command_record_select!();

pub(crate) struct CommandRecord {
    pub(crate) command: Command,
    pub(crate) rowid: i64,
    pub(crate) payload_digest: Vec<u8>,
    pub(crate) parent_command: Option<String>,
    pub(crate) link_kind: Option<String>,
    pub(crate) ordinal: Option<i64>,
    pub(crate) children_pruned: bool,
    pub(crate) project_binding: Option<String>,
    pub(crate) state: CommandState,
    pub(crate) target: Option<i64>,
    pub(crate) expected_turn_id: Option<String>,
    /// Configuration revision captured at admission: the latest retained
    /// `agent_config` revision for the target Agent generation, or 0 when
    /// none existed (or the command is targetless). Never rewritten: a
    /// retry or redispatch keeps the original stamp.
    pub(crate) config_revision: i64,
}

pub(crate) struct CommandInsert<'a> {
    pub(crate) id: &'a str,
    pub(crate) principal: &'a str,
    pub(crate) method: &'a str,
    pub(crate) payload_digest: &'a [u8],
    pub(crate) target: Option<i64>,
    pub(crate) selector: Option<&'a str>,
    pub(crate) expected_generation: Option<i64>,
    pub(crate) generation: Option<i64>,
    pub(crate) expected_turn_id: Option<&'a str>,
    pub(crate) parent_command: Option<&'a str>,
    pub(crate) link_kind: Option<&'a str>,
    pub(crate) ordinal: Option<i64>,
    pub(crate) turn_id: Option<&'a str>,
    pub(crate) request_id: Option<&'a str>,
    pub(crate) probe: bool,
    pub(crate) verb: &'a str,
    pub(crate) args: &'a Value,
    pub(crate) state: CommandState,
    pub(crate) outcome: Option<&'a Value>,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
}

impl<'a> CommandInsert<'a> {
    pub(crate) fn admitted(
        principal: &'a str,
        request: &'a SubmitCommand,
        payload_digest: &'a [u8],
        target: (i64, i64),
        now: i64,
    ) -> Self {
        Self {
            id: &request.id,
            principal,
            method: COMMAND_METHOD,
            payload_digest,
            target: Some(target.0),
            selector: None,
            expected_generation: request.expected_generation,
            generation: Some(target.1),
            expected_turn_id: request.expected_turn_id.as_deref(),
            parent_command: None,
            link_kind: None,
            ordinal: None,
            turn_id: None,
            request_id: None,
            probe: request.probe,
            verb: &request.verb,
            args: &request.args,
            state: CommandState::Accepted,
            outcome: None,
            created_at: now,
            updated_at: now,
        }
    }

    pub(crate) fn targetless_admitted(
        principal: &'a str,
        request: &'a SubmitCommand,
        payload_digest: &'a [u8],
        now: i64,
    ) -> Self {
        Self {
            id: &request.id,
            principal,
            method: COMMAND_METHOD,
            payload_digest,
            target: None,
            selector: None,
            expected_generation: None,
            generation: None,
            expected_turn_id: None,
            parent_command: None,
            link_kind: None,
            ordinal: None,
            turn_id: None,
            request_id: None,
            probe: false,
            verb: &request.verb,
            args: &request.args,
            state: CommandState::Accepted,
            outcome: None,
            created_at: now,
            updated_at: now,
        }
    }
}

stored_row!(CommandRecordRaw, command_record_from_row, {
    rowid: i64,
    id: String,
    principal: String,
    method: String,
    target: Option<i64>,
    expected_generation: Option<i64>,
    generation: Option<i64>,
    expected_turn_id: Option<String>,
    turn_id: Option<String>,
    request_id: Option<String>,
    verb: String,
    args: String,
    state: String,
    outcome: Option<String>,
    created_at: i64,
    updated_at: i64,
    probe: bool,
    selector: Option<String>,
    config_revision: i64,
    payload_digest: Vec<u8>,
    parent_command: Option<String>,
    link_kind: Option<String>,
    ordinal: Option<i64>,
    cause: Option<String>,
    project_binding: Option<String>,
} legacy_defaults {
    assignment_usage: Option<String>,
    children_pruned: bool,
});

impl CommandRecordRaw {
    pub(crate) fn is_probe_send(&self, agent: i64, generation: i64) -> bool {
        self.probe
            && self.verb == "send"
            && self.target == Some(agent)
            && self.generation == Some(generation)
            && matches!(self.state.as_str(), "accepted" | "queued")
    }
}

pub(crate) fn command_from_raw(raw: CommandRecordRaw) -> Result<CommandRecord> {
    let target = raw.target;
    let state = parse_enum(&raw.state, "command state")?;
    Ok(CommandRecord {
        rowid: raw.rowid,
        payload_digest: raw.payload_digest,
        parent_command: raw.parent_command,
        link_kind: raw.link_kind,
        ordinal: raw.ordinal,
        children_pruned: raw.children_pruned,
        project_binding: raw.project_binding,
        command: Command {
            id: raw.id,
            principal: raw.principal,
            method: raw.method,
            verb: raw.verb,
            target: target.map(format_agent_id),
            selector: raw.selector,
            expected_generation: raw.expected_generation,
            generation: raw.generation,
            args: decode_json(&raw.args)?,
            state,
            turn_id: raw.turn_id,
            request_id: raw.request_id,
            outcome: raw.outcome.as_deref().map(decode_json).transpose()?,
            created_at: raw.created_at,
            updated_at: raw.updated_at,
            probe: raw.probe,
            config_revision: raw.config_revision,
            config: None,
        },
        state,
        target,
        expected_turn_id: raw.expected_turn_id,
        config_revision: raw.config_revision,
    })
}

pub(crate) fn load_command_row(
    connection: &Connection,
    id: &str,
) -> Result<Option<CommandRecordRaw>> {
    load_command_row_if(connection, id, None)
}

pub(crate) fn load_command_row_if(
    connection: &Connection,
    id: &str,
    predicate: Option<&str>,
) -> Result<Option<CommandRecordRaw>> {
    const SELECT: &str = concat!(command_record_select!(), " WHERE id = ?1");
    let filtered = predicate.map(|predicate| format!("{SELECT} AND ({predicate})"));
    connection
        .prepare_cached(filtered.as_deref().unwrap_or(SELECT))
        .map_err(sql_error!())?
        .query_row([id], command_record_from_row)
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn load_command_record(
    connection: &Connection,
    id: &str,
) -> Result<Option<CommandRecord>> {
    load_command_row(connection, id)?
        .map(command_from_raw)
        .transpose()
}

pub(crate) fn load_command(connection: &Connection, id: &str) -> Result<Option<Command>> {
    Ok(load_command_record(connection, id)?.map(|record| record.command))
}

pub(crate) fn command_binding(
    connection: &Connection,
    id: &str,
) -> Result<Option<(String, String, Vec<u8>)>> {
    Ok(
        load_command_row(connection, id)?
            .map(|row| (row.principal, row.method, row.payload_digest)),
    )
}

pub(crate) fn command_cause_tx(
    connection: &Connection,
    command_id: &str,
) -> Result<Option<core::EventCause>> {
    Ok(load_command_row(connection, command_id)?
        .and_then(|row| decode_event_cause(row.cause.as_deref(), Some(command_id))))
}

pub(crate) fn has_open_request_reply(
    connection: &Connection,
    agent: i64,
    generation: i64,
    request_id: &str,
    except_command: Option<&str>,
) -> Result<bool> {
    admission::request_reply_blocked(connection, agent, generation, request_id, except_command)
}

pub(crate) fn load_linked_command(
    connection: &Connection,
    parent: &str,
) -> Result<Option<Command>> {
    Ok(load_linked_command_record(connection, parent)?.map(|record| record.command))
}

pub(crate) fn load_linked_command_record(
    connection: &Connection,
    parent: &str,
) -> Result<Option<CommandRecord>> {
    let child = connection
        .query_row(
            concat!(
                command_record_select!(),
                " WHERE parent_command = ?1 AND link_kind = 'send' AND ordinal = 0"
            ),
            [parent],
            command_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    child.map(command_from_raw).transpose()
}

// Notice claim and command admission are separate transactions. Bind only
// the Store's frozen claim to its new send, never to a later inbox snapshot.
pub(crate) fn bind_notice_tx(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    events: &mut [Event],
    cause: core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(&cause, Some(&request.id))?;
    let changed = tx.execute(
        "UPDATE commands SET cause=?1 WHERE id=?2 AND principal='owner' AND verb='send'
            AND json_extract(args,'$.notice_kind')='mail'
            AND EXISTS(SELECT 1 FROM mail_notices WHERE recipient=commands.target AND open_notice_command=?2)",
        params![encode_json(&cause)?, request.id],
    ).map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "mail notice claim changed before admission",
        ));
    }
    for event in events {
        if event
            .cause
            .as_ref()
            .is_some_and(|old| old.command_id == request.id)
        {
            annotate_admission_event_cause_tx(tx, event, &cause)?;
        }
    }
    Ok(())
}

pub(crate) fn ordinary_command_cause(command_id: &str) -> core::EventCause {
    core::EventCause {
        command_id: command_id.to_owned(),
        rule: None,
        remote_call: None,
        depth: 0,
        trigger_path: Vec::new(),
    }
}

pub(crate) fn latest_command_rowid(tx: &Transaction<'_>) -> Result<i64> {
    tx.query_row("SELECT COALESCE(MAX(rowid), 0) FROM commands", [], |row| {
        row.get(0)
    })
    .map_err(sql_error!())
}

pub(crate) fn annotate_remote_submission(
    tx: &Transaction<'_>,
    admission: &mut Admission,
    remote: &core::RemoteCallContext,
    previous_command_rowid: i64,
) -> Result<()> {
    let root_cause = command_cause_tx(tx, &admission.command.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "new admission has no command cause",
        )
    })?;
    for event in &mut admission.events {
        annotate_remote_admission_event_tx(tx, event, &root_cause, remote, previous_command_rowid)?;
    }
    Ok(())
}

/// Associate every event returned by this fresh admission, including
/// agent.created, before its original transaction commits. Existing causal
/// command/rule/depth fields are preserved. The rowid fence prevents this
/// request from rewriting a command that predates the admission transaction.
fn annotate_remote_admission_event_tx(
    tx: &Transaction<'_>,
    event: &mut Event,
    root_cause: &core::EventCause,
    remote: &core::RemoteCallContext,
    previous_command_rowid: i64,
) -> Result<()> {
    if event.source != "daemon" {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission provenance requires a daemon event",
        ));
    }
    let mut cause = event.cause.clone().unwrap_or_else(|| root_cause.clone());
    let stored = command_cause_tx(tx, &cause.command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "admission event has no bound command",
        )
    })?;
    if stored.command_id != cause.command_id
        || stored.rule != cause.rule
        || stored.depth != cause.depth
        || stored
            .remote_call
            .as_ref()
            .is_some_and(|known| known != remote)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "admission event differs from its command cause",
        ));
    }
    cause.remote_call = Some(remote.clone());
    validate_event_cause_shape(&cause, Some(&cause.command_id))?;
    let encoded = encode_json(&cause)?;
    let changed = tx
        .execute(
            "UPDATE commands SET cause = ?1 WHERE id = ?2 AND rowid > ?3 AND cause = ?4",
            params![
                encoded,
                cause.command_id,
                previous_command_rowid,
                encode_json(&stored)?
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "remote cause does not name a newly admitted command",
        ));
    }
    annotate_admission_event_cause_tx(tx, event, &cause)
}

pub(crate) fn admit_linked_send(
    tx: &Transaction<'_>,
    principal: &str,
    parent: &str,
    (agent, generation): (i64, i64),
    text: &str,
    probe: bool,
    now: i64,
) -> Result<(String, Event)> {
    let agent_id = format_agent_id(agent);
    let mut request = SubmitCommand::new(format!("{parent}/send"), "send");
    request.args = json!({"text": text});
    request.expected_generation = Some(generation);
    request.probe = probe;
    check_rpc_frame(
        "agent.command",
        &json!({
            "agent_id": agent_id,
            "generation": generation,
            "command_id": request.id,
            "verb": "send",
            "args": request.args,
        }),
    )?;
    let digest = canonical::digest(&json!({
        "target": agent_id,
        "verb": "send",
        "args": request.args,
        "probe": probe,
        "expected_generation": generation,
        "expected_turn_id": Value::Null,
    }))?;
    let command = CommandInsert {
        parent_command: Some(parent),
        link_kind: Some("send"),
        ordinal: Some(0),
        state: CommandState::Queued,
        ..CommandInsert::admitted(principal, &request, &digest, (agent, generation), now)
    };
    let event = admit_command(
        tx,
        &command,
        json!({"command_id": request.id, "parent_command": parent, "verb": "send"}),
    )?;
    Ok((request.id, event))
}

pub(crate) fn reject_shaped_command_args(args: &Value) -> Result<()> {
    if core::SecretPolicy::default().contains_payload_secret(args) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "command arguments contain a credential",
        ));
    }
    Ok(())
}

pub(crate) fn insert_command(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
    cause: &core::EventCause,
) -> Result<()> {
    validate_event_cause_shape(cause, Some(command.id))?;
    if cause.depth != 0 || cause.rule.is_some() || !cause.trigger_path.is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "ordinary command admission must start at cause depth zero",
        ));
    }
    reject_shaped_command_args(command.args)?;
    let project_binding = projects::capture_project_command_binding_tx(tx, command)?;
    let assignment_binding = project_assignment::capture_binding(tx, command)?;
    validate_mutation_admission(tx, command.id)?;
    let args = encode_json(command.args)?;
    let outcome = encode_command_outcome(command.outcome)?;
    let cause = encode_json(cause)?;
    db!(tx.execute(
        "INSERT INTO commands(
             id, principal, method, payload_digest, target, expected_generation,
             generation, expected_turn_id, parent_command, link_kind, ordinal,
             turn_id, request_id, verb, args, state, outcome, created_at, updated_at, probe, cause,
             project_binding, selector, config_revision, assignment_binding
         ) VALUES (
             ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, 0, ?24
         )",
        params![
            command.id,
            command.principal,
            command.method,
            command.payload_digest,
            command.target,
            command.expected_generation,
            command.generation,
            command.expected_turn_id,
            command.parent_command,
            command.link_kind,
            command.ordinal,
            command.turn_id,
            command.request_id,
            command.verb,
            args,
            command.state.as_str(),
            outcome,
            command.created_at,
            command.updated_at,
            command.probe,
            cause,
            project_binding,
            command.selector,
            assignment_binding,
        ],
    ));
    Ok(())
}

/// Latest retained `configure` revision for one Agent generation, or 0 when
/// no `configure` ever applied. Reads inside the caller's transaction so an
/// admission stamp and a revision bump stay serialized.
pub(crate) fn current_config_revision_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<i64> {
    tx.query_row(
        "SELECT COALESCE(MAX(revision), 0) FROM agent_config WHERE agent = ?1 AND generation = ?2",
        params![agent, generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) fn update_command_state(
    tx: &Transaction<'_>,
    id: &str,
    state: CommandState,
    outcome: Option<&Value>,
    generation: Option<i64>,
    now: i64,
) -> Result<()> {
    let record = load_command_row(tx, id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "command state row was not found"))?;
    let previous: CommandState = parse_enum(&record.state, "command state")?;
    let verb = record.verb;
    // Exact input association is committed by native_events with its turn.
    // Same-state metadata refreshes do not authorize another dispatch.
    if state != previous && (core::is_start_verb(&verb) || matches!(verb.as_str(), "stop" | "send"))
    {
        return NativeOperation::Agent(id, previous, None, generation)
            .advance(tx, state, None, outcome, now)?
            .then_some(())
            .ok_or_else(|| Error::new(ErrorCode::BadState, "invalid native operation transition"));
    }
    if !core::command_transition_allowed(previous, state) {
        return Err(Error::new(
            ErrorCode::BadState,
            "command state transition is not allowed",
        ));
    }
    write_command_state(tx, id, state, outcome, generation, now)?;
    provider_holds::command_terminal_tx(tx, id, previous, state, now)
}

pub(crate) fn retain_interrupt_ack_tx(tx: &Transaction<'_>, id: &str, ack: &Value) -> Result<()> {
    db!(tx.execute(
        "UPDATE commands SET interrupt_ack=?2 WHERE id=?1 AND interrupt_ack IS NULL",
        params![id, encode_json(ack)?],
    ));
    Ok(())
}

fn encode_command_outcome(outcome: Option<&Value>) -> Result<Option<String>> {
    let policy = core::SecretPolicy::default();
    outcome
        .map(|value| {
            if policy.contains_native_key(value) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "command outcome key contains a credential",
                ));
            }
            encode_json(&policy.redacted_values(value.clone()))
        })
        .transpose()
}

pub(crate) fn write_command_state(
    tx: &Transaction<'_>,
    id: &str,
    state: CommandState,
    outcome: Option<&Value>,
    generation: Option<i64>,
    now: i64,
) -> Result<()> {
    let encoded_outcome = encode_command_outcome(outcome)?;
    let Some(row) = db!(tx
        .query_row(
            "UPDATE commands
         SET state = ?1, outcome = ?2, generation = COALESCE(?3, generation), updated_at = ?4
         WHERE id = ?5 RETURNING rowid, *",
            params![state.as_str(), encoded_outcome, generation, now, id],
            command_record_from_row,
        )
        .optional())
    else {
        return Ok(());
    };
    settle_owner_rules_failure_tx(tx, &row, state, outcome)?;
    coordination::settle_notice_terminal_tx(tx, &row, state, now)?;
    match row.link_kind.as_deref() {
        Some("handoff") => handoff::refresh_parent_tx(tx, &row, now),
        Some("switch") => switch::refresh_disposal_parent_tx(tx, &row, state, now),
        _ => Ok(()),
    }
}

impl Store {
    pub fn get_command(&self, id: &str) -> Result<Option<Command>> {
        load_command(&self.connection, id)
    }

    /// Read the retained SEND expansion of a start command.
    pub fn get_linked_send(&self, parent: &str) -> Result<Option<Command>> {
        load_linked_command(&self.connection, parent)
    }

    /// Original Owner input pinned by a root or chat, across generations.
    pub fn first_owner_message_command(&self, agent: &str) -> Result<Option<Command>> {
        self.ensure_committed_reads()?;
        if !self.has_first_owner_message {
            return Ok(None);
        }
        let id = load_agent_record(&self.connection, parse_agent_id(agent)?)?
            .and_then(|row| row.first_owner_command);
        match id {
            Some(id) => load_command(&self.connection, &id),
            None => Ok(None),
        }
    }

    /// Read the command that started the generation. Later Resume admissions
    /// can target the same generation without ever starting a Runtime.
    pub fn generation_start_command(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<Command>> {
        let id: Option<String> = self
            .connection
            .prepare_cached(
                "WITH start(id) AS (
                     SELECT COALESCE(
                         (SELECT json_extract(data, '$.command_id') FROM events
                          WHERE agent = ?1 AND generation = ?2 AND source = 'daemon'
                            AND kind = 'command.dispatched'
                            AND json_extract(data, '$.verb') IN ('launch', 'resume')
                          ORDER BY seq LIMIT 1),
                         (SELECT json_extract(data, '$.command_id') FROM events
                          WHERE agent = ?1 AND generation = ?2 AND source = 'daemon'
                            AND kind = 'agent.starting'
                          ORDER BY seq LIMIT 1))
                 )
                 SELECT c.id FROM commands c, start
                 WHERE c.target = ?1 AND c.generation = ?2 AND c.verb IN ('launch', 'resume')
                   AND (c.id = start.id OR (start.id IS NULL AND (
                       c.verb = 'launch' OR (
                           c.state IN ('dispatched', 'applied', 'failed', 'unknown')
                           AND (c.expected_generation IS NULL OR c.expected_generation < c.generation)
                           AND json_extract(c.outcome, '$.stage') IS NOT 'workspace'))))
                 ORDER BY c.created_at DESC, c.id DESC LIMIT 1",
            )
            .map_err(sql_error!())?
            .query_row(params![parse_agent_id(agent)?, generation], |row| row.get(0))
            .optional()
            .map_err(sql_error!())?;
        id.map(|id| self.get_command(&id))
            .transpose()
            .map(Option::flatten)
    }
}

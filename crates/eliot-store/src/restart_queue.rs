//! Retained session restart, parked SENDs and retired instance custody.

use super::*;
use eliot_core::ErrorCode;

// Explicit generation/turn bindings and linked/selector inputs keep their
// own lifecycle. Only an admitted, never-dispatched ordinary SEND may move.
pub(super) const CAN_PARK: &str = "commands.verb = 'send'
    AND commands.state IN ('accepted','queued')
    AND commands.parent_command IS NULL AND commands.selector IS NULL
    AND commands.expected_generation IS NULL AND commands.expected_turn_id IS NULL
    AND commands.turn_id IS NULL AND commands.principal NOT GLOB 'swarm_note:*'
    AND EXISTS (SELECT 1 FROM agents a WHERE a.id=commands.target
        AND a.generation=commands.generation AND a.observe_only=0 AND a.archived=0
        AND a.state IN ('idle','busy','waiting')
        AND trim(COALESCE(a.native_scope,''))<>'' AND trim(COALESCE(a.native_ref,''))<>'')";

impl Store {
    /// Select only prior instances of the same native session after exit and
    /// drain. Unresolved effects defer their own generation until a later resume.
    pub fn retired_plugin_instances(&self, agent: &Agent) -> Result<Vec<core::api::ArtifactView>> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(&agent.id)?;
        let mut query = self
            .connection
            .prepare_cached(&format!(
                "SELECT ar.body FROM artifacts ar JOIN agents a ON a.id=ar.agent
             JOIN custody_binding b ON b.singleton=1 AND b.namespace=a.custody_namespace
             WHERE ar.agent=?1 AND ar.generation<?2 AND a.generation=?2
               AND a.native_scope=?3 AND a.native_ref=?4 AND a.observe_only=0
               AND EXISTS (SELECT 1 FROM ({}) ready
                   WHERE ready.agent=?1 AND ready.generation=ar.generation
                     AND ready.native_scope=?3 AND ready.native_ref=?4)
               AND json_extract(ar.body,'$.purpose')='Swarm plugin instance directory'
               AND json_extract(ar.body,'$.state')='registered'
               AND NOT EXISTS (SELECT 1 FROM commands WHERE target=ar.agent
                    AND generation=ar.generation AND state IN ('dispatched','unknown'))
               AND NOT EXISTS (SELECT 1 FROM turns WHERE agent=ar.agent
                    AND generation=ar.generation AND state IN ('running','unknown'))",
                native_events::SESSION_USAGE_READY_SQL
            ))
            .map_err(sql_error!())?;
        let rows = query
            .query_map(
                params![id, agent.generation, agent.native_scope, agent.native_ref],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let mut roots = Vec::new();
        for row in rows {
            let body = row.map_err(sql_error!())?;
            let root: core::api::ArtifactView = serde_json::from_str(&body)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid plugin artifact"))?;
            if root.agent == agent.id
                && root.generation < agent.generation
                && root.kind == core::api::ArtifactKind::Other
                && self.cleanup_artifact_matches_registration(&root)?
                && self.has_owned_exit_and_reader_drain(&root.agent, root.generation)?
            {
                roots.push(root);
            }
        }
        Ok(roots)
    }

    pub fn restart_send_parked(&self, id: &str) -> Result<bool> {
        is_parked(&self.connection, id)
    }

    pub fn process_loss_send_held(&self, id: &str) -> Result<bool> {
        process_loss_send_held(&self.connection, id)
    }

    /// On the first upgrade from a release without a commit event, recover
    /// the preparation binding from the exact shutdown receipt being booted.
    pub fn import_update_commit(&mut self, attempt: &str, now: i64) -> Result<Option<Event>> {
        let Some((principal, method, digest, result)) = write_binding(&self.connection, attempt)?
        else {
            return Ok(None);
        };
        if principal != "owner"
            || method != "daemon.shutdown"
            || decode_json(&result)?["mode"] != "restart"
        {
            return Ok(None);
        }
        let preparations = {
            let mut query = self
                .connection
                .prepare(
                    "SELECT DISTINCT json_extract(c.args,'$.update_stop_preparation')
                 FROM commands c JOIN agents a ON a.id=c.target AND a.generation=c.generation
                 WHERE c.verb='stop' AND c.principal='owner' AND c.state='applied'
                   AND c.expected_turn_id IS NOT NULL
                   AND json_type(c.args,'$.update_stop_preparation')='text'
                   AND a.state='stopped' AND a.archived=0",
                )
                .map_err(sql_error!())?;
            let rows = query
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(sql_error!())?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(sql_error!())?
        };
        for restart_id in preparations {
            let payload = json!({"mode":"restart","restart_id":restart_id,"backup":true,"lossless_drain":true});
            if canonical::digest(&payload)?.as_slice() != digest {
                continue;
            }
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let already_recorded = tx
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM events WHERE kind='daemon.update_committed'
                   AND json_extract(data,'$.restart_id')=?1)",
                    [&restart_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?;
            let event = (!already_recorded)
                .then(|| record_update_committed(&tx, &restart_id, now))
                .transpose()?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(event);
        }
        Ok(None)
    }

    /// Page only Stops admitted by a settled update preparation. Repeat the
    /// generation and authority checks when admitting their continuations.
    pub fn settled_update_stops(
        &self,
        restart_id: Option<&str>,
        after: Option<(i64, i64)>,
        limit: usize,
    ) -> Result<Vec<((i64, i64), Command)>> {
        self.ensure_committed_reads()?;
        validate_limit(limit)?;
        let (depth, rowid) = after.unwrap_or((-1, 0));
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT a.depth, c.rowid, c.id FROM commands c
             JOIN agents a ON a.id=c.target AND (a.generation=c.generation
                         OR a.generation=c.expected_generation)
             WHERE c.verb='stop' AND c.principal='owner' AND c.expected_turn_id IS NOT NULL
               AND c.state IN ('accepted','queued','dispatched','unknown','applied','failed')
               AND a.archived=0 AND (a.depth,c.rowid)>(?2,?3)
               AND (?1 IS NULL OR json_extract(c.args,'$.update_stop_preparation')=?1)
               AND EXISTS (SELECT 1 FROM events e
                     WHERE e.kind IN ('daemon.update_cancelled','daemon.update_committed')
                     AND json_extract(e.data,'$.restart_id')=
                           json_extract(c.args,'$.update_stop_preparation'))
             ORDER BY a.depth,c.rowid LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![restart_id, depth, rowid, limit as i64], |row| {
                Ok((
                    (row.get::<_, i64>(0)?, row.get::<_, i64>(1)?),
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        rows.map(|row| {
            let (cursor, id) = row.map_err(sql_error!())?;
            let command = load_command(&self.connection, &id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "settled update Stop disappeared",
                )
            })?;
            Ok((cursor, command))
        })
        .collect()
    }

    pub fn sync_update_stop_wait(
        &mut self,
        stop: &str,
        wait: Option<&core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let subject = format!("update-stop:{stop}");
        if coordination::owner_wait_delivery_on(&self.connection, &subject)?.is_none()
            && wait.is_none()
        {
            return Ok(());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let resolved = wait.is_some()
            && tx
                .query_row(
                    &format!("SELECT EXISTS({RESOLVED_UPDATE_STOP} AND stopped.id=?1)"),
                    [stop],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?;
        let wait = if resolved { None } else { wait };
        coordination::sync_owner_wait_tx(&tx, &subject, wait, now)?;
        commit_transaction(tx, &self.write_faulted)
    }
}

pub(super) fn record_update_cancelled(
    tx: &Transaction<'_>,
    restart_id: &str,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        "daemon.update_cancelled",
        "daemon",
        None,
        None,
        json!({"restart_id": restart_id}),
    )
}

fn parking_refusal() -> Error {
    Error::new(
        ErrorCode::DaemonUpdateInProgress,
        "update can only park direct unbound SENDs to a live controlled native session",
    )
}

pub(super) fn validate_new_send(request: &SubmitCommand) -> Result<()> {
    if request.verb != "send"
        || request.target.is_none()
        || request.selector.is_some()
        || request.expected_generation.is_some()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
        || request.args.get("notice_kind").is_some()
    {
        return Err(parking_refusal());
    }
    Ok(())
}

fn park_matching(tx: &Transaction<'_>, restart_id: &str, id: Option<&str>) -> Result<usize> {
    let filter = if id.is_some() {
        "AND commands.id = ?2"
    } else {
        ""
    };
    let sql = format!(
        "INSERT INTO restart_deferred_sends(command_id, restart_id, native_scope, native_ref)
        SELECT commands.id, ?1, agent.native_scope, agent.native_ref FROM commands
        JOIN agents agent ON agent.id=commands.target AND agent.generation=commands.generation
        WHERE {CAN_PARK} {filter}
        ON CONFLICT(command_id) DO NOTHING"
    );
    let mut statement = tx.prepare_cached(&sql).map_err(sql_error!())?;
    match id {
        Some(id) => statement.execute(params![restart_id, id]),
        None => statement.execute([restart_id]),
    }
    .map_err(sql_error!())
}

pub(super) fn park_process_loss(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<()> {
    let sql = format!(
        "INSERT INTO restart_deferred_sends(command_id, restart_id, native_scope, native_ref, sealed)
         SELECT commands.id, 'process-loss:a' || agent.id || ':' || agent.generation,
                agent.native_scope, agent.native_ref, 1
         FROM commands JOIN agents agent ON agent.id=commands.target
         WHERE commands.target=?1 AND commands.generation=?2 AND {CAN_PARK}
         ON CONFLICT(command_id) DO UPDATE SET restart_id=excluded.restart_id, sealed=1"
    );
    tx.prepare_cached(&sql)
        .map_err(sql_error!())?
        .execute(params![agent, generation])
        .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn process_loss_send_held(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM commands c
             JOIN restart_deferred_sends d ON d.command_id=c.id
             WHERE c.id=?1 AND c.state IN ('accepted','queued')
               AND d.restart_id='process-loss:a' || c.target || ':' || c.generation)",
        )
        .map_err(sql_error!())?
        .query_row([id], |row| row.get(0))
        .map_err(sql_error!())
}

pub(super) fn park(tx: &Transaction<'_>, restart_id: &str) -> Result<()> {
    park_matching(tx, restart_id, None)?;
    Ok(())
}

pub(super) fn park_new(tx: &Transaction<'_>, restart_id: &str, id: &str) -> Result<()> {
    if park_matching(tx, restart_id, Some(id))? != 1 {
        // Roll back admission with the custody check, including any implicit
        // Resume expansion that would otherwise target a terminal session.
        return Err(parking_refusal());
    }
    Ok(())
}

/// Mark the exact preparation in the transaction that seals its restart.
pub(super) fn seal(tx: &Transaction<'_>, restart_id: &str, now: i64) -> Result<Event> {
    tx.execute(
        "UPDATE restart_deferred_sends SET sealed=1 WHERE restart_id=?1",
        [restart_id],
    )
    .map_err(sql_error!())?;
    record_update_committed(tx, restart_id, now)
}

fn record_update_committed(tx: &Transaction<'_>, restart_id: &str, now: i64) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        "daemon.update_committed",
        "daemon",
        None,
        None,
        json!({"restart_id": restart_id}),
    )
}

impl Store {
    pub fn expire_parked_restart(
        &mut self,
        restart_id: &str,
        now: i64,
    ) -> Result<Change<Option<Error>>> {
        self.ensure_writer_healthy()?;
        let result = self.expire_parked_restart_inner(restart_id, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn expire_parked_restart_inner(
        &mut self,
        restart_id: &str,
        now: i64,
    ) -> Result<Change<Option<Error>>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let error = unpark(&tx, restart_id).err();
        let mut events = Vec::new();
        if error.is_some() {
            // A DELETE refusal can leave the writer usable. Give these inputs
            // a durable terminal outcome even if the marker cannot be removed.
            settle_unsealed(&tx, Some(restart_id), now, &mut events)?;
        }
        events.push(record_update_cancelled(&tx, restart_id, now)?);
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: error,
            events,
        })
    }
}

pub(super) fn recover_unsealed(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    settle_unsealed(tx, None, now, events)?;
    tx.execute(
        "DELETE FROM restart_deferred_sends
         WHERE sealed=0 OR command_id IN (
           SELECT id FROM commands WHERE id=restart_deferred_sends.command_id
             AND state NOT IN ('accepted','queued')
         )",
        [],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn settle_unsealed(
    tx: &Transaction<'_>,
    restart_id: Option<&str>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx
        .prepare_cached(
            "SELECT c.id, c.target, c.generation
             FROM restart_deferred_sends d JOIN commands c ON c.id=d.command_id
             WHERE d.sealed=0 AND (?1 IS NULL OR d.restart_id=?1)
               AND c.verb='send' AND c.state IN ('accepted','queued') AND c.turn_id IS NULL",
        )
        .map_err(sql_error!())?;
    let sends = statement
        .query_map([restart_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    for (id, target, generation) in sends {
        events.push(reject_parked(
            tx,
            &id,
            target,
            generation,
            "restart_preparation_abandoned",
            "The update preparation ended before sealing. This queued input was never dispatched.",
            now,
        )?);
    }
    Ok(())
}

fn reject_parked(
    tx: &Transaction<'_>,
    id: &str,
    target: Option<i64>,
    generation: Option<i64>,
    code: &str,
    message: &str,
    now: i64,
) -> Result<Event> {
    let outcome = json!({"code":code,"message":message,"native_dispatched":false});
    update_command_state(tx, id, CommandState::Rejected, Some(&outcome), None, now)?;
    insert_daemon_command_event(
        tx,
        now,
        "command.rejected",
        target,
        generation,
        id,
        json!({"command_id":id,"state":"rejected","outcome":outcome}),
    )
}

pub(super) fn unpark(connection: &Connection, restart_id: &str) -> Result<()> {
    connection
        .execute(
            "DELETE FROM restart_deferred_sends WHERE restart_id=?1",
            [restart_id],
        )
        .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn is_parked(connection: &Connection, id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM restart_deferred_sends d
             JOIN commands c ON c.id=d.command_id
             WHERE c.id=?1 AND c.state IN ('accepted','queued'))",
            [id],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn pending_before_resume(
    connection: &Connection,
    agent_num: i64,
    agent: &Agent,
) -> Result<bool> {
    connection
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM commands c
               JOIN restart_deferred_sends d ON d.command_id=c.id
              WHERE c.target=?1 AND c.generation<?2 AND c.state IN ('accepted','queued')
                AND d.native_scope=?3 AND d.native_ref=?4)",
        )
        .map_err(sql_error!())?
        .query_row(
            params![
                agent_num,
                agent.generation,
                agent.native_scope,
                agent.native_ref
            ],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn consume_on_dispatch(tx: &Transaction<'_>, id: &str) -> Result<()> {
    clear_parked(tx, id)
}

fn clear_parked(tx: &Transaction<'_>, id: &str) -> Result<()> {
    tx.prepare_cached("DELETE FROM restart_deferred_sends WHERE command_id=?1")
        .map_err(sql_error!())?
        .execute([id])
        .map_err(sql_error!())?;
    Ok(())
}

/// Settle never-dispatched sealed input when this generation loses its
/// continuation. A Resume may keep only the exact captured native subject.
pub(super) fn retire_sealed(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    retained_subject: Option<(&str, &str)>,
    code: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let mut statement = tx
        .prepare_cached(
            "SELECT c.id, c.generation
         FROM commands c JOIN restart_deferred_sends d ON d.command_id=c.id
         WHERE c.target=?1 AND c.generation<=?2 AND c.verb='send'
           AND c.state IN ('accepted','queued') AND c.turn_id IS NULL AND d.sealed=1
           AND (?3 IS NULL OR d.native_scope IS NOT ?3 OR d.native_ref IS NOT ?4)",
        )
        .map_err(sql_error!())?;
    let (scope, reference) = retained_subject.map_or((None, None), |(scope, reference)| {
        (Some(scope), Some(reference))
    });
    let candidates = statement
        .query_map(params![agent, generation, scope, reference], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let mut events = Vec::with_capacity(candidates.len());
    for (id, original_generation) in candidates {
        events.push(reject_parked(
            tx, &id, Some(agent), Some(original_generation), code,
            "The Agent no longer has a matching continuation. This parked input was never dispatched.",
            now,
        )?);
    }
    tx.execute(
        "DELETE FROM restart_deferred_sends WHERE sealed=1 AND command_id IN (
           SELECT id FROM commands WHERE target=?1 AND generation<=?2 AND state NOT IN ('accepted','queued')
         )",
        params![agent, generation],
    ).map_err(sql_error!())?;
    Ok(events)
}

/// Rebind the original receipts after an applied Resume for the current
/// live generation. A historical settlement cannot release its inputs into
/// a lost or superseded generation.
pub(super) fn settle_applied_resume_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let (Some(agent), Some(generation)) = (record.target, record.command.generation) else {
        return Ok(());
    };
    if record.command.verb != "resume" {
        return Ok(());
    }
    close_resolved_update_stop_waits_tx(tx, Some(agent), now)?;
    if !load_agent_by_num(tx, agent)?.is_some_and(|current| {
        current.generation == generation
            && !current.observe_only
            && !current.archived
            && matches!(
                current.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            )
    }) {
        return Ok(());
    }
    if record
        .command
        .outcome
        .as_ref()
        .is_some_and(|outcome| outcome["restart_fresh_native"] == true)
    {
        events.extend(retire_sealed(
            tx,
            agent,
            generation - 1,
            None,
            "restart_native_subject_changed",
            now,
        )?);
        return Ok(());
    }

    let ids = promote_deferred_sends(tx, agent, generation, now).map_err(sql_error!())?;
    for id in ids {
        // Keep the marker through recovery and work scheduling. Dispatch
        // consumes it atomically with the no-replay boundary.
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.restart_released",
            Some(agent),
            Some(generation),
            &id,
            json!({"command_id":id}),
        )?);
    }

    // The matching, live bindings above now carry the new generation.
    // Any older pending receipt after an applied Resume cannot use it.
    let mut statement = tx
        .prepare_cached(
            "SELECT c.id, c.generation,
                    a.native_scope IS NOT d.native_scope OR a.native_ref IS NOT d.native_ref
               FROM commands c
               JOIN restart_deferred_sends d ON d.command_id=c.id
               JOIN agents a ON a.id=c.target AND a.generation=?2
              WHERE c.target=?1 AND c.generation<?2 AND c.verb='send'
                AND c.state IN ('accepted','queued')",
        )
        .map_err(sql_error!())?;
    let remaining = statement
        .query_map(params![agent, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    for (id, original_generation, changed_subject) in remaining {
        let (code, message) = if changed_subject {
            (
                "restart_native_subject_changed",
                "The resumed session has a different native identity. The queued input was never dispatched.",
            )
        } else {
            (
                "restart_resumed_session_unavailable",
                "The resumed session cannot accept queued input. The input was never dispatched.",
            )
        };
        events.push(reject_parked(
            tx,
            &id,
            Some(agent),
            Some(original_generation),
            code,
            message,
            now,
        )?);
        clear_parked(tx, &id)?;
    }
    tx.execute(
        "DELETE FROM restart_deferred_sends WHERE command_id IN (
           SELECT id FROM commands WHERE target=?1 AND generation<?2
             AND state NOT IN ('accepted','queued')
         )",
        params![agent, generation],
    )
    .map_err(sql_error!())?;
    Ok(())
}

// Recovery ends when the stopped Agent resumes or transfers its checkout.
// A same-checkout Switch records the handoff generation in agent_successors.
const RESOLVED_UPDATE_STOP: &str = "
    SELECT 1 FROM commands stopped JOIN agents a ON a.id=stopped.target
    WHERE stopped.verb='stop' AND stopped.state='applied'
      AND json_type(stopped.args,'$.update_stop_preparation')='text'
      AND (EXISTS (
        SELECT 1 FROM commands resumed
        WHERE resumed.target=stopped.target
          AND resumed.verb='resume' AND resumed.state='applied'
          AND resumed.generation>stopped.generation
          AND resumed.generation<=a.generation
      ) OR EXISTS (
        SELECT 1 FROM agent_successors handed
        WHERE handed.agent=stopped.target
          AND handed.generation BETWEEN stopped.generation AND a.generation
      ))";

pub(super) fn close_resolved_update_stop_waits_tx(
    tx: &Transaction<'_>,
    agent: Option<i64>,
    now: i64,
) -> Result<()> {
    let mut statement = tx
        .prepare_cached(&format!(
            "SELECT thread FROM messages
         WHERE recipient=0 AND owner_wait_closed_at IS NULL AND thread GLOB 'update-stop:*'
           AND EXISTS (
             {RESOLVED_UPDATE_STOP} AND stopped.id=substr(messages.thread,13)
             AND (?1 IS NULL OR stopped.target=?1)
           )"
        ))
        .map_err(sql_error!())?;
    let threads = statement
        .query_map([agent], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    for thread in threads {
        coordination::sync_owner_wait_tx(tx, &thread, None, now)?;
    }
    Ok(())
}

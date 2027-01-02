//! Hold undelivered input across process loss until the native session resumes.

use super::*;

// A linked Resume input has an internal generation binding. Once its
// parent applied it can follow the same native session like a direct send.
const CAN_PARK: &str = "commands.verb = 'send'
    AND commands.state IN ('accepted','queued')
    AND commands.selector IS NULL AND commands.expected_turn_id IS NULL
    AND ((commands.parent_command IS NULL AND commands.expected_generation IS NULL)
        OR (commands.link_kind='send' AND EXISTS (SELECT 1 FROM commands p
           WHERE p.id=commands.parent_command AND p.verb='resume' AND p.state='applied')))
    AND commands.turn_id IS NULL AND commands.principal NOT GLOB 'swarm_note:*'
    AND EXISTS (SELECT 1 FROM agents a WHERE a.id=commands.target
        AND a.generation=commands.generation AND a.observe_only=0 AND a.archived=0
        AND a.state IN ('idle','busy','waiting')
        AND trim(COALESCE(a.native_scope,''))<>'' AND trim(COALESCE(a.native_ref,''))<>'')";

impl Store {
    pub fn process_loss_send_held(&self, id: &str) -> Result<bool> {
        process_loss_send_held(&self.connection, id)
    }
}

pub(super) fn park_process_loss(tx: &Transaction<'_>, agent: i64, generation: i64) -> Result<()> {
    let sql = format!(
        "INSERT INTO restart_deferred_sends(command_id, restart_id, native_scope, native_ref)
         SELECT commands.id, 'process-loss:a' || agent.id || ':' || agent.generation,
                agent.native_scope, agent.native_ref
         FROM commands JOIN agents agent ON agent.id=commands.target
         WHERE commands.target=?1 AND commands.generation=?2 AND {CAN_PARK}
         ON CONFLICT(command_id) DO UPDATE SET restart_id=excluded.restart_id"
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

/// Settle never-dispatched deferred input when this generation loses its
/// continuation. A Resume may keep only the exact captured native subject.
pub(super) fn retire_deferred(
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
           AND c.state IN ('accepted','queued') AND c.turn_id IS NULL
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
        "DELETE FROM restart_deferred_sends WHERE command_id IN (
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
        events.extend(retire_deferred(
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

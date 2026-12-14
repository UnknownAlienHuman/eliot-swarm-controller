use super::*;

pub(crate) fn task_source_runtime_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<CommandScope>> {
    scope.validate()?;
    let encoded: Option<String> = conn
        .query_row(
            "SELECT scope_json FROM (
                 SELECT scope_json,source_state FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
                 ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1
             ) WHERE source_state='open'",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    encoded
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task runtime source scope could not be decoded",
            )
        })
}

pub(super) fn wip_start_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<(CommandScope, Option<TaskWip>)> {
    let (start, wip): (String, Option<String>) = db!(conn.query_row(
        "SELECT scope_json,wip_json FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
         ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1",
        params![scope.task, scope.r#gen, scope.attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    Ok((
        runtime::decode_runtime_json(&start)?,
        wip.as_deref().map(decode_wip).transpose()?,
    ))
}

pub(super) fn decode_wip(raw: &str) -> Result<TaskWip> {
    let wip: TaskWip = runtime::decode_runtime_json(raw)?;
    if wip.parent == wip.commit
        || !core::api::is_git_oid(&wip.parent)
        || !core::api::is_git_oid(&wip.commit)
        || wip.scan.tip != wip.commit
        || !core::api::is_git_oid(&wip.scan.base)
        || !core::api::is_git_oid(&wip.scan.tree)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid Task WIP commit binding",
        ));
    }
    Ok(wip)
}

pub(super) fn stop_wip_json(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    proof: &TaskStopProof,
    wip: Option<&TaskWip>,
) -> Result<Option<String>> {
    let expected = if matches!(proof, TaskStopProof::ProcessExited { .. }) {
        wip_start_on(tx, scope)?.1
    } else {
        None
    };
    if expected.as_ref() != wip {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task WIP differs from its scanned plan",
        ));
    }
    wip.map(encode_json).transpose()
}

pub(crate) fn require_task_source_scope_on(
    conn: &Connection,
    runtime: &CommandScope,
    batch: &CommandScope,
) -> Result<()> {
    if !task_source_scope_is_bound_on(conn, runtime, batch)? {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task native facts are not bound to a recorded start or revision intent",
        ));
    }
    Ok(())
}

fn task_source_scope_is_bound_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
) -> Result<bool> {
    if scope == runtime {
        return Ok(true);
    }
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM task_runtime_intents
             WHERE op_id=?1 AND kind='revision_changed'
               AND (state='applied' OR (state IN ('sending','unknown') AND
                    CASE WHEN json_valid(reason) THEN json_extract(reason,'$.revision_input') END=1))
               AND source_runtime_id=?2 AND scope_json=?3
         )",
        params![scope.op_id, runtime.op_id, encode_json(scope)?],
        |row| row.get(0),
    )))
}

pub(super) fn require_task_terminal_turn(conn: &Connection, scope: &CommandScope) -> Result<()> {
    task_terminal_turn_binding(conn, scope).map(|_| ())
}

pub(super) fn task_terminal_outcome(
    conn: &Connection,
    scope: &CommandScope,
    runtime_id: &str,
    turn: &str,
) -> Result<Option<String>> {
    // The native session binding is immutable for an Attempt. A promptless
    // resume can retain its exact turn while changing the Runtime start ID.
    Ok(db!(conn
        .query_row(
            "SELECT json_extract(data,'$.outcome') FROM events
         WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND kind='turn.completed'
           AND ((source IN ('runtime','native_readback') AND runtime_id IS NOT NULL)
                OR (source='runtime_exit' AND runtime_id=?4))
           AND json_extract(data,'$.turn_id')=?5
           AND json_extract(data,'$.outcome') IN ('success','failure','interrupted')
         ORDER BY (source='runtime_exit'),seq DESC LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, runtime_id, turn],
            |row| row.get(0),
        )
        .optional()))
}

impl Store {
    /// A retained Runtime terminal for the exact Attempt, start, revision and turn.
    /// Used when retiring old shutdown interrupts that predate their source notice.
    pub fn task_runtime_interrupted_turn(
        &self,
        runtime: &CommandScope,
        turn_id: &str,
    ) -> Result<bool> {
        self.ensure_committed_reads()?;
        runtime.validate()?;
        runtime::require_native_key(turn_id, "turn_id")?;
        Ok(db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM events
             WHERE task_id=?1 AND task_rev=?2 AND task_gen=?3 AND attempt_id=?4
               AND runtime_id=?5 AND source='runtime' AND kind='turn.completed'
               AND json_extract(data,'$.turn_id')=?6
               AND json_extract(data,'$.outcome')='interrupted')",
            params![
                runtime.task,
                runtime.rev,
                runtime.r#gen,
                runtime.attempt_id,
                runtime.op_id,
                turn_id
            ],
            |row| row.get(0),
        )))
    }
}

pub(super) fn unproven_task_terminal_turn() -> Error {
    Error::new(
        ErrorCode::ProcessCustodyUnproven,
        "The exact Task turn terminal outcome is unproven. Retain the original native session and source journal for readback",
    )
}

type TaskTurnBinding = (Option<String>, Option<String>, Option<String>);

/// Exit readback needs the admitted turn's identity even when its outcome is missing.
fn task_admitted_turn_binding(conn: &Connection, scope: &CommandScope) -> Result<TaskTurnBinding> {
    let (turn, state, runtime_id, possible_new_turn): (_, Option<String>, Option<String>, bool) =
        db!(conn.query_row(
            "SELECT c.turn_id,c.turn_start_state,
                 (SELECT i.op_id FROM task_runtime_intents i WHERE i.task_id=c.task_id
                    AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start'
                  ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1),
                 (EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.task_id=c.task_id
                    AND s.attempt_id=c.attempt_id AND s.state IN ('sending','unknown'))
                  OR EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=c.task_id
                    AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='revision_changed'
                    AND i.state IN ('sending','unknown')))
         FROM task_attempt_custody c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((
                row.get::<_, Option<String>>(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?
            )),
        ));
    if possible_new_turn || matches!(state.as_deref(), Some("sending" | "unknown")) {
        return Err(unproven_task_terminal_turn());
    }
    Ok((turn, state, runtime_id))
}

pub(super) fn task_terminal_turn_binding(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<TaskTurnBinding> {
    let (turn, state, runtime_id) = task_admitted_turn_binding(conn, scope)?;
    if let Some(turn) = &turn {
        let runtime_id = runtime_id
            .as_deref()
            .ok_or_else(unproven_task_terminal_turn)?;
        if task_terminal_outcome(conn, scope, runtime_id, turn)?.is_none() {
            return Err(unproven_task_terminal_turn());
        }
    } else if !matches!(
        state.as_deref(),
        None | Some("planned" | "refused" | "confirmed_absent")
    ) {
        return Err(unproven_task_terminal_turn());
    }
    Ok((turn, state, runtime_id))
}

pub(super) fn last_task_terminal_turn_on(
    conn: &Connection,
    scope: &CommandScope,
    runtime_id: &str,
) -> Result<Option<String>> {
    let retained: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(e.data,'$.turn_id') FROM events e
             JOIN task_attempt_custody c
               ON c.task_id=e.task_id AND c.gen=e.task_gen AND c.attempt_id=e.attempt_id
             WHERE e.task_id=?1 AND e.task_gen=?2 AND e.attempt_id=?3 AND e.kind='turn.completed'
               AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL
               AND ((e.source IN ('runtime','native_readback') AND e.runtime_id IS NOT NULL)
                    OR (e.source='runtime_exit' AND e.runtime_id=?4))
               AND EXISTS (SELECT 1 FROM task_runtime_intents i
                   WHERE i.op_id=e.runtime_id AND i.task_id=e.task_id AND i.gen=e.task_gen
                     AND i.attempt_id=e.attempt_id AND i.kind='start')
               AND json_extract(e.data,'$.outcome') IN ('success','failure','interrupted')
             ORDER BY e.seq DESC LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, runtime_id],
            |row| row.get(0),
        )
        .optional());
    match retained {
        Some(turn) => {
            runtime::require_native_key(&turn, "turn_id")?;
            Ok(Some(turn))
        }
        None => Ok(None),
    }
}

pub(super) fn pending_task_revision_input_on(
    conn: &Connection,
    runtime: &CommandScope,
) -> Result<Option<(CommandScope, String)>> {
    runtime.validate()?;
    let row: Option<(String, String)> = db!(conn
        .query_row(
            "SELECT i.scope_json,i.reason FROM task_runtime_intents i
             JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
             WHERE i.source_runtime_id=?1 AND i.task_id=?2 AND i.gen=?3 AND i.attempt_id=?4
               AND i.kind='revision_changed' AND i.state IN ('sending','unknown')
               AND c.turn_start_op_id='task-turn-' || i.op_id AND c.turn_start_state IN ('sending','unknown')",
            params![runtime.op_id, runtime.task, runtime.r#gen, runtime.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let Some((scope, reason)) = row else {
        return Ok(None);
    };
    let reason = TaskIntentReason::read(Some(reason))?;
    if !reason.revision_input {
        return Ok(None);
    }
    let scope: CommandScope = runtime::decode_runtime_json(&scope)?;
    let operation = reason.retry_turn.map_or_else(
        || format!("task-turn-{}", scope.op_id),
        |retry| retry.dispatch_id,
    );
    Ok(Some((scope, operation)))
}

pub(super) fn task_custody_wait_thread(scope: &CommandScope) -> String {
    format!("task-custody:{}", scope.attempt_id)
}

#[derive(Debug, PartialEq, Eq)]
pub struct TaskTerminalReadback {
    pub runtime: CommandScope,
    pub harness: String,
    pub native_scope: String,
    pub native_ref: String,
    pub turn_id: String,
    pub executable: Option<RouteExecutableIdentity>,
}

fn task_terminal_readback_on(
    conn: &Connection,
    scope: &CommandScope,
    original: Option<&CommandScope>,
    process: &ProcessIdentity,
) -> Result<Option<TaskTerminalReadback>> {
    let (turn, state, runtime_id) = task_admitted_turn_binding(conn, scope)?;
    let (Some(turn_id), Some("applied"), Some(runtime_id)) = (turn, state.as_deref(), runtime_id)
    else {
        return Ok(None);
    };
    task_terminal_readback_for_turn_on(conn, scope, original, process, &runtime_id, &turn_id)
}

/// Build the normal native terminal target for a caller-supplied turn bound
/// to this exact, already-dispatched Runtime. The detector exit path uses the
/// previous turn explicitly because its own unresolved steer makes the normal
/// terminal binding intentionally inconclusive.
pub(crate) fn task_terminal_readback_for_turn_on(
    conn: &Connection,
    scope: &CommandScope,
    original: Option<&CommandScope>,
    process: &ProcessIdentity,
    runtime_id: &str,
    turn_id: &str,
) -> Result<Option<TaskTerminalReadback>> {
    scope.validate()?;
    runtime::require_native_key(turn_id, "turn_id")?;
    let encoded: String = db!(conn.query_row(
        "SELECT scope_json FROM task_runtime_intents WHERE op_id=?1",
        [runtime_id],
        |row| row.get(0),
    ));
    let runtime: CommandScope = runtime::decode_runtime_json(&encoded)?;
    if runtime.execution_scope() != scope.execution_scope()
        || original.is_some_and(|original| *original != runtime)
    {
        return Err(unproven_task_terminal_turn());
    }
    let start = runtime::load_task_runtime_intent_on(conn, &runtime)?
        .ok_or_else(unproven_task_terminal_turn)?;
    if start.intent_kind != TaskIntentKind::Start
        || start.dispatch_state != TaskDispatchState::Applied
        || start.scope != runtime
    {
        return Err(unproven_task_terminal_turn());
    }
    let harness = start.attempt.route_binding.harness;
    if start.process_identity.as_ref() != Some(process) {
        return Ok(None);
    }
    Ok(start
        .native_scope
        .zip(start.native_ref)
        .map(|(native_scope, native_ref)| TaskTerminalReadback {
            runtime,
            harness,
            native_scope,
            native_ref,
            turn_id: turn_id.to_owned(),
            executable: start.qualified_executable,
        }))
}

impl Store {
    pub fn task_source_runtime(&self, scope: &CommandScope) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        task_source_runtime_on(&self.connection, scope)
    }

    pub fn pending_task_revision_input(
        &self,
        runtime: &CommandScope,
    ) -> Result<Option<(CommandScope, String)>> {
        self.ensure_committed_reads()?;
        pending_task_revision_input_on(&self.connection, runtime)
    }

    /// A frozen input uses the open start or a revision acknowledged by that same Runtime.
    pub fn task_input_uses_current_source(&self, scope: &CommandScope) -> Result<bool> {
        let Some(runtime) = self.task_source_runtime(scope)? else {
            return Ok(false);
        };
        task_source_scope_is_bound_on(&self.connection, &runtime, scope)
    }

    pub fn prove_task_stop_turn(&self, scope: &CommandScope) -> Result<()> {
        self.ensure_committed_reads()?;
        scope.validate()?;
        require_task_terminal_turn(&self.connection, scope)
    }

    pub fn task_terminal_readback(
        &self,
        scope: &CommandScope,
        original: Option<&CommandScope>,
        process: &ProcessIdentity,
    ) -> Result<Option<TaskTerminalReadback>> {
        self.ensure_committed_reads()?;
        task_terminal_readback_on(&self.connection, scope, original, process)
    }

    /// The host has proved this Runtime family's exit and drained its source.
    /// Missing native history settles the execution as interrupted by exit.
    pub fn record_task_terminal_after_exit(
        &mut self,
        scope: &CommandScope,
        process: &ProcessIdentity,
        readback: &TaskTerminalReadback,
        native_outcome: Option<core::api::TurnResolveStatus>,
        now: i64,
    ) -> Result<Option<Event>> {
        self.task_write(|tx| {
            if task_terminal_readback_on(tx, scope, Some(&readback.runtime), process)?.as_ref()
                != Some(readback)
            {
                return Err(unproven_task_terminal_turn());
            }
            match require_task_terminal_turn(tx, scope) {
                Ok(()) => return Ok(None),
                Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {}
                Err(error) => return Err(error),
            }
            use eliot_core::{TurnOutcome, api::TurnResolveStatus};
            let (source, outcome) = match native_outcome {
                Some(TurnResolveStatus::Completed) => ("native_readback", TurnOutcome::Success),
                Some(TurnResolveStatus::Failed) => ("native_readback", TurnOutcome::Failure),
                Some(TurnResolveStatus::Interrupted) => {
                    ("native_readback", TurnOutcome::Interrupted)
                }
                None => ("runtime_exit", TurnOutcome::Interrupted),
            };
            let event = EventInsert {
                ts: now,
                kind: "turn.completed",
                family: Some(family_for_kind("turn.completed")?),
                agent: None,
                generation: Some(readback.runtime.r#gen),
                source,
                native_id: None,
                cursor: None,
                payload_digest: None,
                subject: None,
                cause: None,
                data: json!({"turn_id": readback.turn_id, "outcome": outcome}),
            };
            // Cold evidence settles custody after exit. It cannot drive live turn detectors.
            coordination::sync_owner_wait_tx(
                tx,
                &turn_recovery::task_stall_subject(&readback.runtime.op_id, &readback.turn_id),
                None,
                now,
            )?;
            insert_task_native_event(tx, event, &readback.runtime, &readback.runtime.op_id, false)
                .map(Some)
        })
    }
}

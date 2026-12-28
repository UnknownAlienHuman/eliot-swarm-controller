//! Admission and evidence lookup for controls targeting a live native Task turn.

use super::super::tasks::{TaskAdmission, TaskAdmissionOutcome, admission_response, decode};
use super::*;
use eliot_core::api::{
    TaskInterruptRequest, TaskSteerRequest, TaskTurnAction, TaskTurnCommand,
    TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{NativeEvent, TurnOutcome};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TaskTurnAdmission {
    pub runtime: CommandScope,
    pub identity: ProcessIdentity,
    pub receipt: TaskTurnControlReceipt,
    interrupt: bool,
    dispatch_digest: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    correction_text: Option<String>,
    /// Sequence of this admission's Event, set in the admitting transaction.
    /// Correction order keeps it after event retention prunes that Event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    admission_seq: Option<i64>,
}

impl TaskTurnAdmission {
    pub fn command(&self, action: TaskTurnAction) -> TaskTurnCommand {
        TaskTurnCommand {
            scope: self.receipt.scope.clone(),
            runtime_id: self.runtime.op_id.clone(),
            turn_id: self.receipt.turn_id.clone(),
            action,
        }
    }

    pub fn proves_dispatch(&self, runtime: &CommandScope, rev: i64, digest: &[u8; 32]) -> bool {
        &self.runtime == runtime && self.receipt.scope.rev == rev && &self.dispatch_digest == digest
    }

    pub fn interrupt_turn(&self, runtime: &CommandScope, rev: i64) -> Option<&str> {
        (self.interrupt && &self.runtime == runtime && self.receipt.scope.rev == rev)
            .then_some(self.receipt.turn_id.as_str())
    }

    pub fn decode_source_receipt(&self, data: &Value) -> Result<TaskTurnControlReceipt> {
        let receipt: TaskTurnControlReceipt =
            serde_json::from_value(data["receipt"].clone()).map_err(|_| invalid_receipt())?;
        if data["code"] != "task_turn_control_receipt"
            || receipt.scope != self.receipt.scope
            || receipt.turn_id != self.receipt.turn_id
            || matches!(
                receipt.state,
                TaskTurnControlState::Unknown | TaskTurnControlState::Queued
            )
            || receipt.terminal_outcome.is_some()
        {
            return Err(invalid_receipt());
        }
        Ok(receipt)
    }
}

/// Authority for a live turn control: the scope names the current Attempt
/// and that Attempt may still run. The frozen revision fence travels in
/// the scope itself; unlike a steer, an interrupt of a stale turn stays
/// admissible while the planned newer revision waits for the turn end.
/// The revision the live turn runs on: the latest correction applied to
/// this Runtime, or its start when none was delivered yet.
fn live_task_revision_on(conn: &Connection, runtime: &CommandScope) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT MAX(rev) FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND (op_id=?4 OR (kind='revision_changed' AND state='applied'
             AND source_runtime_id=?4))",
        params![
            runtime.task,
            runtime.r#gen,
            runtime.attempt_id,
            runtime.op_id
        ],
        |row| row.get(0),
    )))
}

fn require_current_attempt_scope_on(conn: &Connection, scope: &CommandScope) -> Result<()> {
    scope.validate()?;
    let current: Option<(TaskStatus, AttemptStatus, Option<String>, AttemptRole)> = db!(conn
        .query_row(
            "SELECT t.status,a.status,t.held_reason,a.role
             FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
               AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.gen=?2 AND t.current_attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((
                read_task_enum(row, 0)?,
                read_task_enum(row, 1)?,
                row.get(2)?,
                read_task_enum(row, 3)?,
            )),
        )
        .optional());
    let Some((task_status, attempt_status, held_reason, role)) = current else {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task command scope no longer names the current Attempt",
        ));
    };
    // Only the live turn's input revision may pass here; anything else
    // never names a live turn.
    let runtime = task_source_runtime_on(conn, scope)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "Task Attempt has no live Runtime",
        )
    })?;
    if scope.rev != live_task_revision_on(conn, &runtime)? {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task command scope names a revision other than the live turn's input",
        ));
    }
    if !role.matches_task(task_status, held_reason.as_deref())
        || (scope.r#gen == 0 && role == AttemptRole::Executor)
        || !matches!(
            attempt_status,
            AttemptStatus::Starting | AttemptStatus::Running
        )
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task Attempt is no longer authorized for runtime input",
        ));
    }
    Ok(())
}

fn prepare_turn_control(
    tx: &Transaction<'_>,
    scope: CommandScope,
    action: TaskTurnAction,
) -> Result<TaskTurnAdmission> {
    let interrupt = matches!(action, TaskTurnAction::Interrupt);
    if interrupt {
        // The interrupt carries the turn's frozen revision, which may lag
        // the current one after an edit; authority is the live Attempt.
        require_current_task_scope_on(tx, &scope).or_else(|error| {
            if error.code == ErrorCode::StaleRevision {
                require_current_attempt_scope_on(tx, &scope)
            } else {
                Err(error)
            }
        })?;
    } else {
        require_current_task_scope_on(tx, &scope)?;
    }
    let runtime = task_source_runtime_on(tx, &scope)?.ok_or_else(no_live_turn)?;
    let (turn_id, identity): (String, String) = db!(tx
        .query_row(
            "SELECT c.turn_id,c.process_identity_json
         FROM task_attempt_custody c JOIN task_attempts a ON a.attempt_id=c.attempt_id
         WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3
           AND a.status='running' AND c.turn_start_state='applied'
           AND c.turn_id IS NOT NULL AND c.process_identity_json IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.attempt_id=c.attempt_id
              AND s.state IN ('sending','unknown'))
           -- An interrupt of a stale turn ends the turn that a planned
           -- revision waits for, so it stays admitted while that revision
           -- is pending. A current-revision interrupt still waits: it names
           -- no live turn, and steering the old turn cannot carry the new
           -- definition either.
           AND ((?4 AND (SELECT t.rev FROM tasks t WHERE t.id=c.task_id AND t.gen=c.gen) <> ?5)
             OR NOT EXISTS(SELECT 1 FROM task_runtime_intents r WHERE r.attempt_id=c.attempt_id
              AND r.kind='revision_changed' AND r.state IN ('planned','sending','unknown')))
        ",
            params![
                scope.task,
                scope.r#gen,
                scope.attempt_id,
                interrupt,
                scope.rev
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional())
    .ok_or_else(no_live_turn)?;
    let finished = task_terminal_outcome(tx, &scope, &runtime.op_id, &turn_id)?.is_some();
    if finished && interrupt {
        return Err(no_live_turn());
    }
    let command = TaskTurnCommand {
        scope,
        runtime_id: runtime.op_id.clone(),
        turn_id,
        action,
    };
    command.validate()?;
    let dispatch_digest = core::canonical_json_sha256(&admission_response(&command)?)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task turn command digest failed"))?;
    Ok(TaskTurnAdmission {
        runtime,
        identity: decode(&identity)?,
        receipt: TaskTurnControlReceipt {
            scope: command.scope,
            turn_id: command.turn_id,
            state: if finished {
                TaskTurnControlState::Queued
            } else {
                TaskTurnControlState::Unknown
            },
            terminal_outcome: None,
        },
        interrupt,
        dispatch_digest,
        admission_seq: None,
        correction_text: None,
    })
}

/// Stable interrupt id for one live revision and turn: the edit timestamp
/// as the ULID time and the hashed scope as its randomness, so every
/// refusal derives the same id and the admission replays instead of
/// duplicating.
fn stale_done_interrupt_id(
    task: &str,
    rev: i64,
    r#gen: i64,
    attempt_id: &str,
    turn_id: &str,
    created_at_ms: i64,
) -> Result<String> {
    let digest = core::canonical_json_sha256(&json!([
        "task-stale-done-interrupt",
        task,
        rev,
        r#gen,
        attempt_id,
        turn_id,
    ]))
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Task interrupt id could not be encoded",
        )
    })?;
    let mut random = [0u8; 16];
    random.copy_from_slice(&digest[..16]);
    Ok(Ulid::from_parts(
        u64::try_from(created_at_ms).unwrap_or(0),
        u128::from_be_bytes(random),
    )
    .to_string())
}

fn stale_done_interrupt_request_on(
    conn: &Connection,
    credential_digest: &str,
) -> Result<Option<(TaskInterruptRequest, bool)>> {
    validate_task_credential_digest(credential_digest)?;
    let credential: Option<(String, i64, String, i64, String)> = db!(conn
        .query_row(
            "SELECT task_id,gen,attempt_id,rev,op_id FROM task_runtime_intents
             WHERE credential_digest=?1 AND kind='start' AND source_state='open'
             ORDER BY created_at DESC,op_id DESC LIMIT 1",
            [credential_digest],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional());
    let Some((task, r#gen, attempt_id, credential_rev, runtime_id)) = credential else {
        return Ok(None);
    };
    let current: Option<(i64, String, String, String, i64, String)> = db!(conn
        .query_row(
            "SELECT t.rev,t.status,t.current_attempt_id,a.status,a.authorized_rev,a.role
             FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
               AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.gen=?2",
            params![task, r#gen],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?
            )),
        )
        .optional());
    let Some((rev, task_status, current_attempt, attempt_status, authorized_rev, role)) = current
    else {
        return Ok(None);
    };
    // Only the current executor Attempt counts: any other role or Attempt is
    // refused for its own reason, never with a daemon interrupt.
    let claimed = enum_text(TaskStatus::Claimed)?;
    let running = enum_text(TaskStatus::Running)?;
    let attempt_running = enum_text(AttemptStatus::Running)?;
    let executor = enum_text(AttemptRole::Executor)?;
    if current_attempt != attempt_id
        || rev <= credential_rev
        || authorized_rev != rev
        || (task_status != claimed && task_status != running)
        || attempt_status != attempt_running
        || role != executor
    {
        return Ok(None);
    }
    // The interrupt carries the live turn's input revision, which lags
    // the current one: every adapter checks the command against the
    // revision it retains, and the receipts resolve under that same
    // revision.
    let revision_planned: Option<i64> = db!(conn
        .query_row(
            "SELECT created_at FROM task_runtime_intents
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND rev=?4
               AND kind='revision_changed' AND state='planned'
             ORDER BY created_at LIMIT 1",
            params![task, r#gen, attempt_id, rev],
            |row| row.get(0),
        )
        .optional());
    let Some(revision_created_at) = revision_planned else {
        return Ok(None);
    };
    let live: Option<String> = db!(conn
        .query_row(
            "SELECT c.turn_id
             FROM task_attempt_custody c JOIN task_attempts a ON a.attempt_id=c.attempt_id
             WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3
               AND a.status='running' AND c.turn_start_state='applied'
               AND c.turn_id IS NOT NULL AND c.process_identity_json IS NOT NULL
               AND NOT EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.attempt_id=c.attempt_id
                  AND s.state IN ('sending','unknown'))",
            params![task, r#gen, attempt_id],
            |row| row.get(0),
        )
        .optional());
    let Some(turn_id) = live else {
        return Ok(None);
    };
    // The live turn runs on the latest correction applied to this Runtime,
    // or on its start when none was delivered yet.
    let live_rev = live_task_revision_on(
        conn,
        &CommandScope {
            op_id: runtime_id.clone(),
            task: task.clone(),
            rev: credential_rev,
            r#gen,
            attempt_id: attempt_id.clone(),
        },
    )?;
    let existing: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions
             WHERE task_id=?1 AND method='task.interrupt'
               AND (principal='owner' OR principal GLOB 'remote_access:*')
               AND json_extract(receipt,'$.receipt.scope.rev')=?2
               AND json_extract(receipt,'$.receipt.scope.attempt_id')=?3
               AND json_extract(receipt,'$.receipt.turn_id')=?4
             ORDER BY created_at,id LIMIT 1",
            params![task, live_rev, attempt_id, turn_id],
            |row| row.get(0),
        )
        .optional());
    // Every refusal derives the same id for one live revision and turn,
    // so admitting the returned request replays instead of duplicating it.
    let (existed, id) = match existing {
        Some(receipt) => {
            let admission: TaskTurnAdmission = decode(&receipt)?;
            (true, admission.receipt.scope.op_id)
        }
        None => (
            false,
            stale_done_interrupt_id(
                &task,
                live_rev,
                r#gen,
                &attempt_id,
                &turn_id,
                revision_created_at,
            )?,
        ),
    };
    let request = TaskInterruptRequest {
        id,
        task_id: task,
        expected_rev: live_rev,
        r#gen,
        attempt_id,
    };
    request.validate()?;
    Ok(Some((request, existed)))
}

impl Store {
    pub fn live_task_mail_scope(&self, task: &str) -> Result<CommandScope> {
        self.ensure_committed_reads()?;
        coordination::live_mail_scope(&self.connection, task)
    }

    /// Only a committed, addressed mail row can supply the steer text.
    /// Peer mail never acquires Owner control or queues an Owner correction.
    pub fn admit_live_task_mail(
        &mut self,
        attached: &CommandScope,
        delivery: &str,
        now: i64,
    ) -> Result<Option<(TaskTurnAdmission, TaskTurnAction)>> {
        self.task_write(|tx| {
            let task = &attached.task;
            let scope = coordination::live_mail_scope(tx, task)?;
            if scope.rev != attached.rev
                || scope.r#gen != attached.r#gen
                || scope.attempt_id != attached.attempt_id
            {
                return Ok(None);
            }
            let Some((_, text)) = coordination::claim_task_mail_tx(
                tx,
                &scope,
                &scope.op_id,
                Some(delivery),
                1,
                core::limits::MAX_TEXT_BYTES,
            )?
            .pop() else {
                return Ok(None);
            };
            let action = TaskTurnAction::Steer { text };
            let admission = prepare_turn_control(tx, scope.clone(), action.clone())?;
            if admission.receipt.state == TaskTurnControlState::Queued {
                return Err(no_live_turn());
            }
            insert_task_admission_tx(
                tx,
                &scope.op_id,
                "swarm",
                "task.steer",
                &admission.dispatch_digest,
                task,
                &admission,
                now,
            )?;
            Ok(Some((admission, action)))
        })
    }

    pub fn release_unsent_task_mail(&mut self, admission: &TaskTurnAdmission) -> Result<()> {
        let scope = &admission.receipt.scope;
        self.task_write(|tx| coordination::settle_task_mail_tx(tx, scope, &scope.op_id, None))
    }

    pub fn admit_task_steer(
        &mut self,
        principal: &str,
        request: &TaskSteerRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskTurnAdmission>> {
        request.validate()?;
        let admission =
            self.task_admission(principal, &request.id, "task.steer", request, secrets, now)?;
        self.admit_task_turn_control(
            principal,
            admission,
            request.scope(),
            TaskTurnAction::Steer {
                text: request.text.clone(),
            },
            now,
        )
    }

    pub fn admit_task_interrupt(
        &mut self,
        principal: &str,
        request: &TaskInterruptRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskTurnAdmission>> {
        request.validate()?;
        let admission = self.task_admission(
            principal,
            &request.id,
            "task.interrupt",
            request,
            secrets,
            now,
        )?;
        self.admit_task_turn_control(
            principal,
            admission,
            request.scope(),
            TaskTurnAction::Interrupt,
            now,
        )
    }

    fn admit_task_turn_control(
        &mut self,
        principal: &str,
        admission: TaskAdmission<'_>,
        scope: CommandScope,
        action: TaskTurnAction,
        now: i64,
    ) -> Result<Change<TaskTurnAdmission>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can control a live Task turn",
            ));
        }
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, payload| {
                let correction_text = match &action {
                    TaskTurnAction::Steer { text } => Some(text.clone()),
                    TaskTurnAction::Interrupt => None,
                };
                let response = prepare_turn_control(tx, scope, action)?;
                if response.receipt.state == TaskTurnControlState::Queued {
                    let digest = core::canonical_json_sha256(payload).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Task correction Envelope digest failed",
                        )
                    })?;
                    super::corrections::queue_correction_tx(
                        tx,
                        &response.runtime,
                        &response.receipt.scope,
                        digest,
                    )?;
                    detector::plan_idle_steer_tx(
                        tx,
                        &response.runtime,
                        &response.receipt.turn_id,
                        now,
                    )?;
                }
                let retained = TaskTurnAdmission {
                    correction_text,
                    ..response.clone()
                };
                Ok(TaskAdmissionOutcome {
                    task_id: response.receipt.scope.task.clone(),
                    receipt: admission_response(&retained)?,
                    response,
                    event_kind: "task.turn_control_admitted",
                    events: Vec::new(),
                    requeue: false,
                })
            })
        })
    }

    /// Interrupt request for a refused stale `task.done`: the current
    /// executor Attempt whose live turn blocks the planned revision
    /// correction. Returns `None` unless all of that holds, with whether
    /// an interrupt was already admitted for the same revision and turn.
    /// The request carries the turn's frozen revision; every refusal
    /// derives the same id, so admitting it replays instead of duplicating.
    pub fn stale_done_interrupt_request(
        &self,
        credential_digest: &str,
    ) -> Result<Option<(TaskInterruptRequest, bool)>> {
        self.ensure_committed_reads()?;
        stale_done_interrupt_request_on(&self.connection, credential_digest)
    }

    pub fn task_turn_admission(
        &self,
        task_id: &str,
        op_id: &str,
    ) -> Result<Option<TaskTurnAdmission>> {
        self.ensure_committed_reads()?;
        turn_admission_on(&self.connection, task_id, op_id)
    }

    /// Recheck dispatch authority after waiting for an admitted control's journal frame.
    pub fn check_task_turn_dispatch(&self, admission: &TaskTurnAdmission) -> Result<()> {
        self.ensure_writer_healthy()?;
        let scope = &admission.receipt.scope;
        if admission.interrupt {
            require_current_task_scope_on(&self.connection, scope).or_else(|error| {
                if error.code == ErrorCode::StaleRevision {
                    require_current_attempt_scope_on(&self.connection, scope)
                } else {
                    Err(error)
                }
            })?;
        } else {
            require_current_task_scope_on(&self.connection, scope)?;
        }
        task_source_runtime_on(&self.connection, scope)?
            .filter(|runtime| runtime.op_id == admission.runtime.op_id)
            .map(|_| ())
            .ok_or_else(no_live_turn)
    }

    pub fn task_turn_control_receipt(
        &self,
        admission: &TaskTurnAdmission,
        pending: Option<TaskTurnControlReceipt>,
    ) -> Result<TaskTurnControlReceipt> {
        self.ensure_committed_reads()?;
        if let Some((state, turn_id)) =
            super::corrections::correction_result_on(&self.connection, admission)?
        {
            if state == TaskTurnControlState::Unknown
                && let Some(pending) =
                    pending.filter(|receipt| receipt.state == TaskTurnControlState::Applied)
            {
                return Ok(pending);
            }
            let mut receipt = admission.receipt.clone();
            receipt.state = state;
            if let Some(turn_id) = turn_id {
                receipt.turn_id = turn_id;
            }
            return Ok(receipt);
        }
        let source =
            self.restore_task_source_fact(&admission.runtime, &admission.receipt.native_id())?;
        // The notice keeps the frame's revision, which may lag the receipt's
        // frozen one on adapters that retain the start scope; attempt,
        // runtime and turn name the turn on their own.
        let mut receipt = match source {
            Some((kind, _, data)) if kind == "turn.notice" => {
                admission.decode_source_receipt(&data)?
            }
            Some(_) => return Err(invalid_receipt()),
            None => pending.unwrap_or_else(|| admission.receipt.clone()),
        };
        let scope = &receipt.scope;
        let outcome: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT json_extract(data,'$.outcome') FROM events
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4
               AND source='runtime' AND kind='turn.completed' AND json_extract(data,'$.turn_id')=?5
               AND json_extract(data,'$.outcome') IN ('success','failure','interrupted')
             ORDER BY seq DESC LIMIT 1",
                params![
                    scope.task,
                    scope.r#gen,
                    scope.attempt_id,
                    admission.runtime.op_id,
                    receipt.turn_id
                ],
                |row| row.get(0),
            )
            .optional());
        receipt.terminal_outcome = match outcome.as_deref() {
            Some("interrupted") => Some(TurnOutcome::Interrupted),
            Some("success") => Some(TurnOutcome::Success),
            Some("failure") => Some(TurnOutcome::Failure),
            _ => None,
        };
        if admission.interrupt && receipt.state == TaskTurnControlState::Applied {
            receipt.state = match receipt.terminal_outcome {
                Some(TurnOutcome::Interrupted) => TaskTurnControlState::Applied,
                Some(TurnOutcome::Success | TurnOutcome::Failure) => TaskTurnControlState::Refused,
                _ => TaskTurnControlState::Unknown,
            };
        }
        if admission.interrupt
            && receipt.state == TaskTurnControlState::Unknown
            && matches!(
                receipt.terminal_outcome,
                Some(TurnOutcome::Success | TurnOutcome::Failure)
            )
        {
            // The turn ran to a natural terminal, so the interrupt provably
            // did not take effect: settle Refused instead of stranding
            // Unknown forever. An interrupted or unterminated turn stays
            // Unknown, since the effect remains uncertain.
            receipt.state = TaskTurnControlState::Refused;
        }
        Ok(receipt)
    }
}

fn turn_admission_on(
    conn: &Connection,
    task_id: &str,
    op_id: &str,
) -> Result<Option<TaskTurnAdmission>> {
    let encoded: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?2
           AND (principal='owner' OR principal GLOB 'remote_access:*'
                OR (principal='swarm' AND method='task.steer'))
           AND method IN ('task.steer','task.interrupt')",
            params![op_id, task_id],
            |row| row.get(0),
        )
        .optional());
    encoded.as_deref().map(decode).transpose()
}

pub(crate) fn validate_turn_control_fact(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    source: &CommandScope,
    event: &NativeEvent,
    current: bool,
    accepted_at: Option<i64>,
) -> Result<()> {
    let receipt: TaskTurnControlReceipt =
        serde_json::from_value(event.data["receipt"].clone()).map_err(|_| invalid_receipt())?;
    let admission =
        turn_admission_on(tx, &source.task, &receipt.scope.op_id)?.ok_or_else(invalid_receipt)?;
    // An interrupt receipt keeps its own frozen revision while the journal
    // frame may carry the Runtime start revision; runtime, native id and
    // the decoded source receipt still prove its identity.
    if &admission.runtime != runtime
        || event.native_id != receipt.native_id()
        || (!admission.interrupt && receipt.scope.rev != source.rev)
    {
        return Err(invalid_receipt());
    }
    admission.decode_source_receipt(&event.data)?;
    let Some(now) = accepted_at else {
        return Ok(());
    };
    if admission.interrupt {
        return Ok(());
    }
    if admission.correction_text.is_none() {
        // Peer mail falls back through the unread mailbox alone.
        return coordination::settle_task_mail_tx(
            tx,
            &receipt.scope,
            &receipt.scope.op_id,
            (receipt.state == TaskTurnControlState::Applied).then_some(now),
        );
    }
    if current && receipt.state == TaskTurnControlState::Unsupported {
        let digest: Vec<u8> = db!(tx.query_row(
            "SELECT digest FROM task_admissions WHERE id=?1",
            [&receipt.scope.op_id],
            |row| row.get(0)
        ));
        super::corrections::queue_correction_tx(
            tx,
            runtime,
            &receipt.scope,
            digest.try_into().map_err(|_| invalid_receipt())?,
        )?;
    }
    Ok(())
}

pub(super) fn retained_correction_on(
    conn: &Connection,
    scope: &CommandScope,
    binding: &core::TaskCorrectionBinding,
) -> Result<(String, Option<i64>, i64)> {
    // Order by the admission event both admission paths commit. Remote
    // admissions skip the Owner control journal, so control_seq is NULL for
    // them; the event sequence is the shared committed key.
    let (receipt, digest, created_at, event_seq): (String, Vec<u8>, i64, Option<i64>) = db!(conn
        .query_row(
            "SELECT a.receipt,a.digest,a.created_at,
                (SELECT MIN(e.seq) FROM events e WHERE e.kind='task.turn_control_admitted'
                 AND json_extract(e.data,'$.scope.op_id')=a.id)
             FROM task_admissions a WHERE a.id=?1 AND a.task_id=?2
               AND (a.principal='owner' OR a.principal GLOB 'remote_access:*')
               AND a.method='task.steer'",
            params![binding.envelope_id, scope.task],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ));
    let admission: TaskTurnAdmission = decode(&receipt)?;
    if digest != binding.envelope_digest
        || admission.receipt.scope.execution_scope() != scope.execution_scope()
        || admission.receipt.scope.rev != scope.rev
        || admission.receipt.scope.op_id != binding.envelope_id
    {
        return Err(invalid_receipt());
    }
    // The receipt keeps its admission position; receipts from earlier releases
    // use their admission Event while retention keeps it.
    Ok((
        admission.correction_text.ok_or_else(invalid_receipt)?,
        admission.admission_seq.or(event_seq),
        created_at,
    ))
}

fn invalid_receipt() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Task turn receipt does not match its original operation, Runtime and turn",
    )
}

fn no_live_turn() -> Error {
    Error::new(
        ErrorCode::StaleTurn,
        "The current Task Attempt has no proven live native turn",
    )
}

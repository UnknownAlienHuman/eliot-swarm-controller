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

fn prepare_turn_control(
    tx: &Transaction<'_>,
    scope: CommandScope,
    action: TaskTurnAction,
) -> Result<TaskTurnAdmission> {
    require_current_task_scope_on(tx, &scope)?;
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
           AND NOT EXISTS(SELECT 1 FROM task_runtime_intents r WHERE r.attempt_id=c.attempt_id
              AND r.kind='revision_changed' AND r.state IN ('planned','sending','unknown'))
        ",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional())
    .ok_or_else(no_live_turn)?;
    let finished = task_terminal_outcome(tx, &scope, &runtime.op_id, &turn_id)?.is_some();
    let interrupt = matches!(action, TaskTurnAction::Interrupt);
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
        require_current_task_scope_on(&self.connection, scope)?;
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
        let mut receipt = match source {
            Some((kind, rev, data))
                if kind == "turn.notice" && rev == admission.receipt.scope.rev =>
            {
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
             WHERE task_id=?1 AND task_rev=?2 AND task_gen=?3 AND attempt_id=?4 AND runtime_id=?5
               AND source='runtime' AND kind='turn.completed' AND json_extract(data,'$.turn_id')=?6
               AND json_extract(data,'$.outcome') IN ('success','failure','interrupted')
             ORDER BY seq DESC LIMIT 1",
                params![
                    scope.task,
                    scope.rev,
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
    if &admission.runtime != runtime
        || receipt.scope.rev != source.rev
        || event.native_id != receipt.native_id()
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

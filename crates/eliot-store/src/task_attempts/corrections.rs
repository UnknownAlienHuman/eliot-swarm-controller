//! Task correction Deliveries in the existing Runtime outbox.

use super::*;
use eliot_core::{TaskAttemptInitialSendParams, TaskCorrectionBinding, TaskInputCorrections};

#[derive(Serialize, Deserialize)]
pub(super) struct CorrectionDelivery {
    envelope: TaskCorrectionBinding,
    rev: i64,
    state: DeliveryState,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum DeliveryState {
    Stored,
    Superseded,
    Sending { input: InputFence },
    Applied { input: InputFence, turn_id: String },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct InputFence {
    runtime: CommandScope,
    scope: CommandScope,
    operation_id: String,
    digest: [u8; 32],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputReceipt {
    code: String,
    input: TaskInputCorrections,
    turn_id: String,
}

impl InputReceipt {
    fn decode(event: &core::NativeEvent) -> Result<Self> {
        let receipt: Self =
            serde_json::from_value(event.data.clone()).map_err(|_| invalid_receipt())?;
        if event.kind != "turn.notice"
            || receipt.code != "task_correction_receipt"
            || receipt.input.native_id() != event.native_id
            || receipt.input.deliveries.is_empty()
        {
            return Err(invalid_receipt());
        }
        super::runtime::require_native_key(&receipt.turn_id, "turn_id")?;
        Ok(receipt)
    }
}

pub struct TaskCorrectionReadback {
    input: InputFence,
    deliveries: Vec<TaskCorrectionBinding>,
}

impl TaskCorrectionReadback {
    pub fn runtime(&self) -> &CommandScope {
        &self.input.runtime
    }

    pub fn read_batch(&self, batch: &core::TaskSourceBatch) -> Result<Option<String>> {
        let native_id = format!("task-input:{}", self.input.operation_id);
        let Some(event) = batch
            .events
            .iter()
            .find(|event| event.native_id == native_id)
        else {
            return Ok(None);
        };
        let mut receipt = InputReceipt::decode(event)?;
        receipt
            .input
            .deliveries
            .sort_unstable_by(|a, b| a.envelope_id.cmp(&b.envelope_id));
        if batch.scope != self.input.scope || receipt.input.deliveries != self.deliveries {
            return Err(invalid_receipt());
        }
        Ok(Some(receipt.turn_id))
    }
}

fn invalid_receipt() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Task correction receipt does not match its frozen input",
    )
}

fn outboxes_on(
    conn: &Connection,
    owner: &core::ExecutionScope,
) -> Result<Vec<(String, TaskIntentReason)>> {
    let core::ExecutionScope::TaskAttempt {
        task_id,
        r#gen,
        attempt_id,
    } = owner
    else {
        return Err(invalid_receipt());
    };
    let mut rows = db!(conn.prepare(
        "SELECT op_id,reason FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
           AND CASE WHEN json_valid(reason) THEN json_type(reason,'$.corrections')='array' ELSE 0 END"
    ));
    let rows = db!(rows.query_map(params![task_id, r#gen, attempt_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    }));
    rows.map(|row| {
        let (id, reason) = row.map_err(sql_error!())?;
        Ok((id, TaskIntentReason::read(Some(reason))?))
    })
    .collect()
}

pub(super) fn queue_correction_tx(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    scope: &CommandScope,
    envelope_digest: [u8; 32],
) -> Result<()> {
    let raw: Option<String> = db!(tx.query_row(
        "SELECT reason FROM task_runtime_intents WHERE op_id=?1 AND scope_json=?2 AND kind='start'",
        params![runtime.op_id, encode_json(runtime)?],
        |row| row.get(0),
    ));
    if runtime.execution_scope() != scope.execution_scope() {
        return Err(invalid_receipt());
    }
    let mut reason = TaskIntentReason::read(raw)?;
    if !reason
        .corrections
        .iter()
        .any(|entry| entry.envelope.envelope_id == scope.op_id)
    {
        reason.corrections.push(CorrectionDelivery {
            envelope: TaskCorrectionBinding {
                envelope_id: scope.op_id.clone(),
                envelope_digest,
            },
            rev: scope.rev,
            state: DeliveryState::Stored,
        });
        write_task_intent_reason_tx(tx, &runtime.op_id, &reason)?;
    }
    Ok(())
}

pub(super) fn freeze_task_corrections_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    operation_id: &str,
    mut request: TaskAttemptInitialSendParams,
    revision_input: bool,
) -> Result<TaskAttemptInitialSendParams> {
    let mut outboxes = outboxes_on(tx, &scope.execution_scope())?;
    let mut pending = Vec::new();
    for (row, (_, reason)) in outboxes.iter().enumerate() {
        for (index, delivery) in reason.corrections.iter().enumerate() {
            if delivery.rev == scope.rev && matches!(delivery.state, DeliveryState::Stored) {
                let (text, event_seq, created_at) =
                    super::turn_control::retained_correction_on(tx, scope, &delivery.envelope)?;
                pending.push((event_seq, created_at, row, index, text));
            }
        }
    }
    // The admission sequence is unique and committed by both admission paths.
    // Receipts keep it; only an earlier release's receipt whose Event aged out
    // has none, and those sort first by admission time.
    pending.sort_unstable_by_key(|(seq, created, ..)| (seq.is_some(), seq.unwrap_or(0), *created));
    let mut selected = Vec::new();
    let mut changed = std::collections::BTreeSet::new();
    let mut bindings = Vec::new();
    let mut bytes = 0;
    let edit = if revision_input {
        let digest = core::canonical_json_sha256(&json!({
            "scope": scope,
            "input": request.text,
        }))
        .map_err(|_| invalid_receipt())?;
        Some(TaskCorrectionBinding {
            envelope_id: scope.op_id.clone(),
            envelope_digest: digest,
        })
    } else {
        None
    };
    if let Some(binding) = &edit {
        let text = "The Owner revised this Task. Use the definition in this input.";
        request.correction_texts.push(text.to_owned());
        bindings.push(binding.clone());
        bytes += text.len();
    }
    for (_, _, row, index, text) in pending.into_iter().take(32 - bindings.len()) {
        if bytes + text.len() > core::limits::MAX_TEXT_BYTES {
            break;
        }
        bytes += text.len();
        let delivery = &outboxes[row].1.corrections[index];
        bindings.push(delivery.envelope.clone());
        request.correction_texts.push(text);
        selected.push((row, index));
        changed.insert(row);
    }
    let mail = coordination::claim_task_mail_tx(
        tx,
        scope,
        operation_id,
        None,
        32 - bindings.len(),
        core::limits::MAX_TEXT_BYTES - bytes,
    )?;
    let mut new_deliveries: Vec<_> = edit.into_iter().collect();
    for (binding, text) in mail {
        bindings.push(binding.clone());
        new_deliveries.push(binding);
        request.correction_texts.push(text);
    }
    if bindings.is_empty() {
        return Ok(request);
    }
    let runtime = task_source_runtime_on(tx, scope)?.ok_or_else(invalid_receipt)?;
    request.corrections = Some(TaskInputCorrections {
        operation_id: operation_id.to_owned(),
        deliveries: bindings,
    });
    request.validate()?;
    let digest = core::canonical_json_sha256(
        &serde_json::to_value(&request).map_err(|_| invalid_receipt())?,
    )
    .map_err(|_| invalid_receipt())?;
    let input = InputFence {
        runtime,
        scope: scope.clone(),
        operation_id: operation_id.to_owned(),
        digest,
    };
    for (row, index) in selected {
        outboxes[row].1.corrections[index].state = DeliveryState::Sending {
            input: input.clone(),
        };
    }
    for row in changed {
        let (id, reason) = &outboxes[row];
        write_task_intent_reason_tx(tx, id, reason)?;
    }
    if !new_deliveries.is_empty() {
        let mut reason = task_intent_reason_on(tx, &input.runtime.op_id)?;
        for envelope in new_deliveries {
            reason.corrections.push(CorrectionDelivery {
                envelope,
                rev: scope.rev,
                state: DeliveryState::Sending {
                    input: input.clone(),
                },
            });
        }
        write_task_intent_reason_tx(tx, &input.runtime.op_id, &reason)?;
    }
    Ok(request)
}

pub(super) fn release_unsent_task_corrections_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    operation_id: &str,
) -> Result<()> {
    let still_authorized: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t
         JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND t.gen=?2 AND a.attempt_id=?3 AND t.rev=?4
           AND a.authorized_rev=t.rev AND t.status NOT IN ('done','cancelled'))",
        params![scope.task, scope.r#gen, scope.attempt_id, scope.rev],
        |row| row.get(0),
    ));
    for (id, mut reason) in outboxes_on(tx, &scope.execution_scope())? {
        let mut changed = false;
        for delivery in &mut reason.corrections {
            if let DeliveryState::Sending { input } = &delivery.state
                && input.scope == *scope
                && input.operation_id == operation_id
            {
                // Mail is reclaimed from its unread row, never from an Owner admission.
                delivery.state = if still_authorized
                    && delivery.envelope.envelope_id != scope.op_id
                    && !delivery.envelope.envelope_id.starts_with("task-mail-")
                {
                    DeliveryState::Stored
                } else {
                    DeliveryState::Superseded
                };
                changed = true;
            }
        }
        if changed {
            write_task_intent_reason_tx(tx, &id, &reason)?;
        }
    }
    coordination::settle_task_mail_tx(tx, scope, operation_id, None)
}

pub(crate) fn settle_task_input_corrections(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    scope: &CommandScope,
    event: &core::NativeEvent,
    now: i64,
) -> Result<Vec<Event>> {
    let receipt = InputReceipt::decode(event)?;
    let mut count = 0;
    let mut acknowledge_revision = false;
    for (id, mut reason) in outboxes_on(tx, &scope.execution_scope())? {
        let mut changed = false;
        for delivery in &mut reason.corrections {
            let (input, applied) = match &delivery.state {
                DeliveryState::Sending { input } => (input, None),
                DeliveryState::Applied { input, turn_id } => (input, Some(turn_id)),
                _ => continue,
            };
            if input.runtime != *runtime
                || input.scope != *scope
                || input.operation_id != receipt.input.operation_id
            {
                continue;
            }
            if !receipt.input.deliveries.contains(&delivery.envelope)
                || applied.is_some_and(|turn| *turn != receipt.turn_id)
            {
                return Err(invalid_receipt());
            }
            count += 1;
            if applied.is_none() {
                acknowledge_revision |= delivery.envelope.envelope_id == scope.op_id;
                delivery.state = DeliveryState::Applied {
                    input: input.clone(),
                    turn_id: receipt.turn_id.clone(),
                };
                changed = true;
            }
        }
        if changed {
            write_task_intent_reason_tx(tx, &id, &reason)?;
        }
    }
    if count != receipt.input.deliveries.len() {
        return Err(invalid_receipt());
    }
    coordination::settle_task_mail_tx(tx, scope, &receipt.input.operation_id, Some(now))?;
    if acknowledge_revision {
        let change = Store::record_task_turn_tx(
            tx,
            scope,
            &receipt.input.operation_id,
            &receipt.turn_id,
            &format!("edit-stop-{}", scope.op_id),
            now,
        )?;
        return Ok(change.events);
    }
    Ok(Vec::new())
}

/// A positive readback of the original initial-send operation proves that
/// every frozen correction carried by that operation reached the native turn.
/// Keep this transition inside the caller's exit-settlement transaction.
pub(super) fn settle_task_input_correction_readback_tx(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    scope: &CommandScope,
    operation_id: &str,
    turn_id: &str,
) -> Result<()> {
    for (id, mut reason) in outboxes_on(tx, &scope.execution_scope())? {
        let mut changed = false;
        for delivery in &mut reason.corrections {
            match &delivery.state {
                DeliveryState::Sending { input }
                    if input.runtime == *runtime
                        && input.scope == *scope
                        && input.operation_id == operation_id =>
                {
                    let input = input.clone();
                    delivery.state = DeliveryState::Applied {
                        input,
                        turn_id: turn_id.to_owned(),
                    };
                    changed = true;
                }
                DeliveryState::Applied {
                    input,
                    turn_id: applied,
                } if input.runtime == *runtime
                    && input.scope == *scope
                    && input.operation_id == operation_id
                    && applied != turn_id =>
                {
                    return Err(invalid_receipt());
                }
                _ => {}
            }
        }
        if changed {
            write_task_intent_reason_tx(tx, &id, &reason)?;
        }
    }
    // There can be no frozen correction for a steer. The exact native
    // operation readback still settles the steer itself in that case.
    Ok(())
}

pub(super) fn correction_result_on(
    conn: &Connection,
    admission: &super::TaskTurnAdmission,
) -> Result<Option<(core::api::TaskTurnControlState, Option<String>)>> {
    use eliot_core::api::TaskTurnControlState;
    let scope = &admission.receipt.scope;
    let reason: Option<String> = db!(conn
        .query_row(
            "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
            [&admission.runtime.op_id],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    let delivery = TaskIntentReason::read(reason)?
        .corrections
        .into_iter()
        .find(|delivery| delivery.envelope.envelope_id == scope.op_id && delivery.rev == scope.rev);
    Ok(delivery.map(|delivery| match delivery.state {
        DeliveryState::Stored => (TaskTurnControlState::Queued, None),
        DeliveryState::Sending { .. } => (TaskTurnControlState::Unknown, None),
        DeliveryState::Applied { turn_id, .. } => (TaskTurnControlState::Applied, Some(turn_id)),
        DeliveryState::Superseded => (TaskTurnControlState::Refused, None),
    }))
}

pub(super) fn supersede_stored_corrections_tx(
    tx: &Transaction<'_>,
    owner: &core::ExecutionScope,
    before_rev: Option<i64>,
) -> Result<()> {
    for (id, mut reason) in outboxes_on(tx, owner)? {
        let mut changed = false;
        for delivery in &mut reason.corrections {
            if matches!(delivery.state, DeliveryState::Stored)
                && before_rev.is_none_or(|rev| delivery.rev < rev)
            {
                delivery.state = DeliveryState::Superseded;
                changed = true;
            }
        }
        if changed {
            write_task_intent_reason_tx(tx, &id, &reason)?;
        }
    }
    Ok(())
}

pub(super) fn supersede_revoked_corrections_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    let owners = {
        let mut statement = db!(tx.prepare(
            "SELECT DISTINCT i.gen,i.attempt_id FROM task_runtime_intents i
             JOIN tasks t ON t.id=i.task_id WHERE i.task_id=?1 AND i.kind='start'
               AND (t.status IN ('done','cancelled') OR t.current_attempt_id IS NOT i.attempt_id OR t.gen<>i.gen)
               AND EXISTS (SELECT 1 FROM json_each(CASE WHEN json_valid(i.reason)
                       THEN json_extract(i.reason,'$.corrections') END) d
                   WHERE json_extract(d.value,'$.state.state')='stored')"
        ));
        db!(statement.query_map([task], |row| Ok((row.get(0)?, row.get(1)?))))
            .collect::<rusqlite::Result<Vec<(i64, String)>>>()
            .map_err(sql_error!())?
    };
    for (generation, attempt_id) in owners {
        supersede_stored_corrections_tx(
            tx,
            &core::ExecutionScope::TaskAttempt {
                task_id: task.to_owned(),
                r#gen: generation,
                attempt_id,
            },
            None,
        )?;
    }
    Ok(())
}

impl Store {
    /// Read the native turn from a committed receipt even after its Runtime exits.
    pub fn applied_task_correction_turn(
        &self,
        scope: &CommandScope,
        operation_id: &str,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let mut proven = None;
        for (_, reason) in outboxes_on(&self.connection, &scope.execution_scope())? {
            for delivery in reason.corrections {
                if let DeliveryState::Applied { input, turn_id } = delivery.state
                    && input.scope == *scope
                    && input.operation_id == operation_id
                {
                    if proven.as_ref().is_some_and(|previous| previous != &turn_id) {
                        return Err(invalid_receipt());
                    }
                    proven = Some(turn_id);
                }
            }
        }
        Ok(proven)
    }

    pub fn task_correction_readback(
        &self,
        admission: &super::TaskTurnAdmission,
    ) -> Result<Option<TaskCorrectionReadback>> {
        self.ensure_committed_reads()?;
        let scope = &admission.receipt.scope;
        let outboxes = outboxes_on(&self.connection, &scope.execution_scope())?;
        let Some(input) = outboxes
            .iter()
            .flat_map(|(_, reason)| &reason.corrections)
            .find_map(|entry| match &entry.state {
                DeliveryState::Sending { input }
                    if entry.envelope.envelope_id == scope.op_id && entry.rev == scope.rev =>
                {
                    Some(input.clone())
                }
                _ => None,
            })
        else {
            return Ok(None);
        };
        let mut deliveries: Vec<_> = outboxes
            .into_iter()
            .flat_map(|(_, reason)| reason.corrections)
            .filter_map(|entry| match entry.state {
                DeliveryState::Sending { input: bound }
                | DeliveryState::Applied { input: bound, .. }
                    if bound == input =>
                {
                    Some(entry.envelope)
                }
                _ => None,
            })
            .collect();
        deliveries.sort_unstable_by(|a, b| a.envelope_id.cmp(&b.envelope_id));
        Ok(Some(TaskCorrectionReadback { input, deliveries }))
    }

    pub fn prove_task_correction_dispatch(
        &self,
        runtime: &CommandScope,
        operation: &str,
        rev: i64,
        digest: &[u8; 32],
        terminal: bool,
    ) -> Result<Option<bool>> {
        self.ensure_committed_reads()?;
        let mut found = None;
        for (_, reason) in outboxes_on(&self.connection, &runtime.execution_scope())? {
            for entry in reason.corrections {
                let (input, settled) = match entry.state {
                    DeliveryState::Sending { input } => (input, false),
                    DeliveryState::Applied { input, .. } => (input, true),
                    _ => continue,
                };
                if input.operation_id == operation && input.runtime == *runtime {
                    if input.scope.rev != rev || &input.digest != digest || terminal && !settled {
                        return Ok(Some(false));
                    }
                    found = Some(true);
                }
            }
        }
        Ok(found)
    }
}

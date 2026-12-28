use super::*;

const MAX_CONTROL_RECORD: usize = core::limits::MAX_FRAME_BYTES;
const CONTROL_REPLAY_MISMATCH: &str = "Restored Task control differs from original admission";
const CONTROL_REPLAY_GUARD: &str = "task_control_replay_guard";

pub(crate) fn task_control_replay_active(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_temp_schema WHERE type='trigger' AND name=?1)",
            [CONTROL_REPLAY_GUARD],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRecord {
    version: u8,
    seq: i64,
    previous: String,
    id: String,
    principal: String,
    method: String,
    digest: Vec<u8>,
    payload: Value,
    at: i64,
    before: i64,
    after: i64,
    context: String,
    outcome: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    dependency_gate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submission: Option<ControlSubmission>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    adoption_claim: Option<crate::TaskClaimInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    field_intent_v1: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlSubmission {
    at: i64,
    data: Value,
}

pub(crate) struct TaskAdmission<'a> {
    principal: &'a str,
    id: &'a str,
    method: &'a str,
    secrets: &'a core::SecretPolicy,
    now: i64,
    payload: Value,
    digest: Vec<u8>,
    trigger: Option<crate::TriggerAdmission<'a>>,
    delegation: Option<DelegatedTaskFence>,
    replay_adopt_outcome: Option<&'a str>,
}

pub(crate) struct TaskAdmissionOutcome<T> {
    pub(crate) response: T,
    pub(crate) task_id: String,
    pub(crate) receipt: Value,
    pub(crate) event_kind: &'static str,
    pub(crate) events: Vec<Event>,
    pub(crate) requeue: bool,
}

impl<'a> TaskAdmission<'a> {
    pub(crate) fn prepare(
        principal: &'a str,
        id: &'a str,
        method: &'a str,
        request: &impl serde::Serialize,
        secrets: &'a core::SecretPolicy,
        now: i64,
    ) -> Result<Self> {
        validate_ulid(id)?;
        require_nonempty(principal, "principal")?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task request encoding failed"))?;
        let digest = canonical::digest(&payload)?;
        Ok(Self {
            principal,
            id,
            method,
            secrets,
            now,
            payload,
            digest,
            trigger: None,
            delegation: None,
            replay_adopt_outcome: None,
        })
    }

    pub(crate) fn with_replay_adopt_outcome(mut self, outcome: &'a str) -> Self {
        self.replay_adopt_outcome = Some(outcome);
        self
    }

    fn commit(
        self,
        tx: &Transaction<'_>,
        apply: impl FnOnce(&Transaction<'_>) -> Result<TaskMutationResponse>,
    ) -> Result<Change<TaskMutationResponse>> {
        let method = self.method;
        self.commit_with(tx, |tx, _| {
            let response = apply(tx)?;
            Ok(TaskAdmissionOutcome {
                task_id: response.task_id.clone(),
                receipt: admission_response(&response)?,
                response,
                event_kind: if method == TASK_INFRA_FIXED_METHOD {
                    TASK_INFRA_FIXED_METHOD
                } else {
                    "task.created"
                },
                events: Vec::new(),
                requeue: false,
            })
        })
    }

    pub(crate) fn replay_on<T: serde::de::DeserializeOwned>(
        &self,
        db: &Connection,
    ) -> Result<Option<T>> {
        // Delegated receipts require the same transaction-level authority as a write.
        if self.delegation.is_some() {
            return Ok(None);
        }
        replay(db, self.id, self.principal, self.method, &self.digest)
    }

    pub(crate) fn commit_with<T: serde::Serialize + serde::de::DeserializeOwned>(
        self,
        tx: &Transaction<'_>,
        apply: impl FnOnce(&Transaction<'_>, &Value) -> Result<TaskAdmissionOutcome<T>>,
    ) -> Result<Change<T>> {
        let Self {
            principal,
            id,
            method,
            secrets,
            now,
            payload,
            digest,
            trigger,
            delegation,
            replay_adopt_outcome,
        } = self;
        let receipt_principal = delegation
            .as_ref()
            .map_or(principal, |fence| fence.receipt_principal(method));
        let verified_scope = delegation
            .as_ref()
            .map(|fence| fence.verify_tx(tx, method, &payload))
            .transpose()?;
        let replayed = if let Some(fence) = &delegation {
            fence.replay::<T>(tx, id, method, &digest)?
        } else {
            replay(tx, id, principal, method, &digest)?
        };
        if let Some(value) = replayed {
            return Ok(Change::without_events(value));
        }
        if let Some(verified) = &verified_scope {
            verified.require_fresh_tx(tx)?;
        }
        if command_binding(tx, id)?.is_some() || write_exists(tx, id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation id is already bound to another mutation",
            ));
        }
        let trigger = if let Some(trigger) = trigger {
            Some((trigger, trigger.require_current_tx(tx, id)?))
        } else {
            validate_id_age(id, now)?;
            None
        };
        if secrets.contains_payload_secret(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task definition contains a credential",
            ));
        }
        RemoteFence::refuse_unfenced(principal)?;
        let verified_delegation = delegation.as_ref().zip(verified_scope);
        let mut control = match verified_delegation {
            Some(_) => None,
            None => task_control_context(tx, principal, method, &payload)?,
        };
        let TaskAdmissionOutcome {
            response: mut value,
            task_id,
            mut receipt,
            event_kind,
            mut events,
            requeue,
        } = apply(tx, &payload)?;
        if let Some((_, context)) = &mut control
            && matches!(method, "task.stop" | "task.resume" | "task.move")
        {
            *context = core::task_revision_digest(encode_json(&(&*context, &receipt))?.as_bytes());
        }
        if let Some((_, cause)) = &trigger
            && principal == "trigger"
        {
            match (method, event_kind) {
                ("task.create", "task.created") if task_id == id => {
                    // Exact replay returned before creation.
                    receipt["_trigger_origin"] = json!(cause);
                }
                ("triggers.folder_intake", "trigger.folder_intake") => {
                    // A scheduled replay of an existing brief has a
                    // different event kind and never rewrites its birth.
                    record_triggered_folder_birth_tx(tx, &task_id, cause)?;
                }
                _ => {}
            }
        }
        insert_write_tx(tx, id, receipt_principal, method, &digest, "null", now)?;
        insert_task_admission_tx(
            tx,
            id,
            receipt_principal,
            method,
            &digest,
            &task_id,
            &receipt,
            now,
        )?;
        let mut event_data = json!(value);
        if matches!(method, "task.steer" | "task.interrupt") {
            event_data = event_data["receipt"].clone();
        }
        if method == TASK_GATE_DECIDE {
            event_data["gate_id"] = payload["gate_id"].clone();
            if let Some(reason) = payload.get("reject") {
                event_data["reason"] = reason.clone();
            }
        }
        // A trigger owns its admission events, including a replay of a folder
        // brief whose existing Task may have a different birth.
        let event = if trigger.is_some() || method == "triggers.folder_intake" {
            insert_daemon_event(tx, now, event_kind, "task", None, None, event_data)?
        } else {
            insert_task_event(tx, now, event_kind, &task_id, event_data)?
        };
        // Correction order and the pause lookup need the admission position
        // after event retention. A pausing Stop receipt is a wrapper object;
        // other Stop receipts are replayed whole and stay unchanged.
        if matches!(method, "task.steer" | "task.interrupt" | "task.stop") {
            db!(tx.execute(
                "UPDATE task_admissions SET receipt=json_set(receipt,'$.admission_seq',?2)
                 WHERE id=?1 AND (?3 OR json_type(receipt,'$.pause')='object')",
                params![id, event.seq, method != "task.stop"],
            ));
        }
        if requeue {
            record_task_queue_ticket_tx(tx, &task_id, event.seq)?;
        }
        events.push(event);
        // Settlement reads the retained edit body. Return its final receipt
        // when admission and settlement share this transaction.
        if event_kind == "task.edit_pending"
            && receipt.get("gate").is_none()
            && let Some(applied) = settle_held_integration_tx(tx, &task_id, now)?
        {
            events.push(applied);
            value = replay_bound_with(
                tx,
                id,
                receipt_principal,
                method,
                &digest,
                serde_json::from_value,
            )?
            .ok_or_else(|| control_error("Missing settled edit receipt"))?;
        }
        if let Some((fence, scope)) = verified_delegation {
            let outcome =
                json!({"task_id": &task_id, "event": event_kind, "status": receipt.get("status")});
            events.push(fence.audit_tx(tx, now, id, method, &scope.primary_project, outcome)?);
        }
        record_task_control_tx(
            tx,
            control,
            principal,
            method,
            &digest,
            payload,
            secrets,
            &value,
            &events,
            now,
            replay_adopt_outcome,
            receipt.get("field_intent_v1").and_then(Value::as_str),
        )?;
        if let Some((trigger, cause)) = trigger {
            trigger.complete_tx(tx, cause, &mut events)?;
        }
        Ok(Change { value, events })
    }
}

pub(crate) fn admission_response(response: &impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(response)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task receipt encoding failed"))
}

/// The folder timer owner commits the source, timer receipt and Task together.
/// Attach a scheduled folder firing only to the Task it actually created,
/// without making source-dedupe replays retroactive owners.
fn record_triggered_folder_birth_tx(
    tx: &Transaction<'_>,
    task: &str,
    cause: &core::EventCause,
) -> Result<()> {
    if cause.trigger_path.is_empty() || cause.validate().is_err() || cause.command_id == task {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid folder Task birth cause",
        ));
    }
    let changed = tx
        .execute(
            "UPDATE task_admissions SET receipt=json_set(receipt,'$._trigger_origin',json(?2))
         WHERE id=?1 AND task_id=?1 AND principal='folder' AND method='task.create'
           AND json_type(receipt,'$._trigger_origin') IS NULL",
            params![task, encode_json(cause)?],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "The new folder Task has no unique birth receipt",
        ));
    }
    Ok(())
}

pub(crate) fn create_folder_task_tx(
    tx: &Transaction<'_>,
    request: &TaskCreateRequest,
    workflow_revision: i64,
    secrets: &core::SecretPolicy,
    now: i64,
) -> Result<Change<TaskMutationResponse>> {
    let admission =
        TaskAdmission::prepare("folder", &request.id, "task.create", request, secrets, now)?;
    admission.commit(tx, |tx| {
        let (workflow_rev, _) = accepted_task_workflow(tx)?;
        if workflow_rev != workflow_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "Workflow changed before folder Task admission",
            ));
        }
        create_task_definition_tx(tx, request, Ok(()), now)
    })
}

impl Store {
    /// Prepare a Task admission with the current delegated authority, if any.
    pub(crate) fn task_admission<'a>(
        &self,
        principal: &'a str,
        id: &'a str,
        method: &'a str,
        request: &impl serde::Serialize,
        secrets: &'a core::SecretPolicy,
        now: i64,
    ) -> Result<TaskAdmission<'a>> {
        if principal.starts_with("agent:")
            && core::api::PROJECT_MANAGER_TASK_METHODS.contains(&method)
        {
            return Err(project_assignment::local_task_scope_refusal());
        }
        let mut admission = TaskAdmission::prepare(principal, id, method, request, secrets, now)?;
        admission.delegation = self.delegated_task_fence();
        Ok(admission)
    }

    /// Commit a manual or trigger-backed folder intake through the shared Task
    /// admission receipt. The callback performs source dedupe and writes.
    pub(crate) fn folder_task_admission_tx(
        &mut self,
        id: &str,
        request: &impl serde::Serialize,
        secrets: &core::SecretPolicy,
        now: i64,
        trigger: Option<crate::TriggerAdmission<'_>>,
        apply: impl FnOnce(
            &Transaction<'_>,
            &Value,
        ) -> Result<TaskAdmissionOutcome<TaskMutationResponse>>,
    ) -> Result<Change<TaskMutationResponse>> {
        let principal = if trigger.is_some() {
            "trigger"
        } else {
            "folder"
        };
        let mut admission = TaskAdmission::prepare(
            principal,
            id,
            "triggers.folder_intake",
            request,
            secrets,
            now,
        )?;
        admission.trigger = trigger;
        self.task_write(|tx| admission.commit_with(tx, |tx, payload| apply(tx, payload)))
    }

    pub fn create_task(
        &mut self,
        principal: &str,
        request: &TaskCreateRequest,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        self.admit_task(
            principal,
            &request.id,
            "task.create",
            request,
            secrets,
            now,
            |tx| create_task_definition_tx(tx, request, scope_admission, now),
        )
    }

    pub fn create_task_from_trigger(
        &mut self,
        trigger: crate::TriggerAdmission<'_>,
        request: &TaskCreateRequest,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        let mut admission =
            TaskAdmission::prepare("trigger", &request.id, "task.create", request, secrets, now)?;
        admission.trigger = Some(trigger);
        self.task_write(|tx| {
            admission.commit(tx, |tx| {
                create_task_definition_tx(tx, request, scope_admission, now)
            })
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Task admission has one explicit identity, policy and transaction boundary"
    )]
    pub(crate) fn admit_task(
        &mut self,
        principal: &str,
        id: &str,
        method: &str,
        request: &impl serde::Serialize,
        secrets: &core::SecretPolicy,
        now: i64,
        apply: impl FnOnce(&Transaction<'_>) -> Result<TaskMutationResponse>,
    ) -> Result<Change<TaskMutationResponse>> {
        let admission = self.task_admission(principal, id, method, request, secrets, now)?;
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| admission.commit(tx, apply))
    }

    pub(crate) fn task_write<T>(
        &mut self,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let result = apply(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(result)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Store's last acknowledged journal frame. The empty digest denotes genesis.
    pub fn task_control_watermark(&self) -> Result<(i64, String)> {
        self.task_control_reader()?.watermark()
    }

    pub fn next_task_control(&self, after: i64) -> Result<Option<(i64, String, String)>> {
        self.task_control_reader()?.next_pending(after)
    }

    /// The pending frame for an admitted ID, or the current tail for a drain.
    pub fn pending_task_control(&self, id: Option<&str>) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        let sql = if id.is_some() {
            "SELECT control_seq FROM task_admissions WHERE control_record IS NOT NULL AND id=?1"
        } else {
            "SELECT control_seq FROM task_admissions WHERE control_record IS NOT NULL AND ?1 IS NULL
             ORDER BY control_seq DESC LIMIT 1"
        };
        self.connection
            .query_row(sql, [id], |row| row.get(0))
            .optional()
            .map_err(sql_error!())
    }

    /// A readback can see committed admission while its journal append is in progress.
    pub fn ensure_task_control_receipt_durable(&self, id: &str) -> Result<()> {
        if self.pending_task_control(Some(id))?.is_some() {
            return Err(Error::new(
                ErrorCode::AdmissionUnknown,
                "Task control journal acknowledgement is pending; read back the original ID",
            ));
        }
        Ok(())
    }

    pub fn task_control_reader(&self) -> Result<TaskControlReader<'_>> {
        self.ensure_committed_reads()?;
        Ok(TaskControlReader(&self.connection))
    }

    pub fn ensure_task_control_durable(&self) -> Result<()> {
        self.ensure_writer_healthy()?;
        self.require_acknowledged_controls()
    }

    pub(crate) fn require_acknowledged_controls(&self) -> Result<()> {
        if let Some((seq, _, _)) = self.next_task_control(0)? {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Task control record {seq} must reach control.log before dispatch"),
            ));
        }
        Ok(())
    }

    pub fn acknowledge_task_control(&mut self, seq: i64, hash: &str) -> Result<()> {
        self.task_write(|tx| {
            let changed = db!(tx.execute(
                "UPDATE task_admissions SET control_record=NULL
                 WHERE control_seq=?1 AND control_hash=?2 AND control_seq=(
                    SELECT MIN(control_seq) FROM task_admissions WHERE control_record IS NOT NULL)",
                params![seq, hash],
            ));
            if changed != 1 {
                return Err(control_error(
                    "journal acknowledgment differs from the first pending record",
                ));
            }
            Ok(())
        })
    }

    /// Decode the frame before boot releases any effect. The file reader checks
    /// its own length, checksum chain and independently stored endpoint.
    pub fn task_control_coordinates(raw: &str) -> Result<(i64, String, i64, i64, i64)> {
        let record = decode_control(raw)?;
        let first_boundary = record.before - i64::from(record.submission.is_some());
        Ok((
            record.seq,
            record.previous,
            first_boundary,
            record.before,
            record.after,
        ))
    }

    /// Boot-only replay through normal admission. The transaction checks the
    /// exact regenerated frame before committing any restored mutation.
    pub fn replay_task_control(&mut self, raw: &str, secrets: &core::SecretPolicy) -> Result<()> {
        let record = decode_control(raw)?;
        if record.method == "task.budget.approve" {
            return self.retire_task_budget_control(&record, raw, secrets);
        }
        if let Some(submission) = &record.submission
            && self.high_water()? == record.before - 1
        {
            if secrets.contains_payload_secret(&submission.data) {
                return Err(control_error("owner submission contains a credential"));
            }
            // The original RPC committed this audit Event before entering its
            // Task handler. Preserve the same boundary during recovery.
            self.task_write(|tx| {
                let event = insert_daemon_event(
                    tx,
                    submission.at,
                    "owner.submitted",
                    "owner",
                    None,
                    None,
                    submission.data.clone(),
                )?;
                if event.seq != record.before {
                    return Err(control_error(
                        "replayed owner submission has a different Event sequence",
                    ));
                }
                Ok(())
            })?;
        }
        let hash = core::task_revision_digest(raw.as_bytes());
        self.connection
            .execute_batch(&format!(
                "CREATE TEMP TRIGGER {CONTROL_REPLAY_GUARD}
             BEFORE UPDATE OF control_hash ON main.task_admissions
             WHEN NEW.control_hash IS NOT '{hash}' BEGIN
                 SELECT RAISE(ABORT, '{CONTROL_REPLAY_MISMATCH}');
             END;"
            ))
            .map_err(sql_error!())?;
        let applied = (|| {
            match record.method.as_str() {
                "task.create" => self
                    .create_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        Ok(()),
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD => self
                    .admit_launch_task(
                        &record.method,
                        decode_control_payload(&record)?,
                        None,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.adopt" => self.restore_external_task_adoption(
                    &decode_control_payload(&record)?,
                    record.adoption_claim.as_ref().ok_or_else(|| {
                        control_error("Task adoption frame has no original claim evidence")
                    })?,
                    secrets,
                    record.at,
                    &record.outcome,
                ),
                "task.edit" => self
                    .edit_task_with_dependency_gate(
                        "owner",
                        &decode_control_payload(&record)?,
                        (
                            Ok(()),
                            Some((record.dependency_gate, record.field_intent_v1.as_deref())),
                        ),
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.cancel" => self
                    .cancel_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.stop" => self
                    .stop_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.move" => self
                    .move_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.resume" if record.version == 3 => self
                    .replay_secret_scan_resume(
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.resume" => self
                    .resume_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.steer" => self
                    .admit_task_steer(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.interrupt" => self
                    .admit_task_interrupt(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                TASK_GATE_DECIDE => self.replay_task_gate_decision(
                    &decode_control_payload(&record)?,
                    secrets,
                    record.at,
                ),
                TASK_INFRA_FIXED_METHOD if record.version == 3 => self
                    .replay_secret_scan_infra_fixed(
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                TASK_INFRA_FIXED_METHOD => self
                    .mark_task_infra_fixed(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                _ => return Err(control_error("unsupported owner control")),
            }?;
            if self
                .next_task_control(record.seq - 1)?
                .is_none_or(|(seq, pending, _)| seq != record.seq || pending != hash)
            {
                return Err(control_error(
                    "replay did not recreate the original admission",
                ));
            }
            Ok(())
        })();
        let cleanup = self
            .connection
            .execute_batch(&format!("DROP TRIGGER temp.{CONTROL_REPLAY_GUARD};"))
            .map_err(sql_error!());
        applied.and(cleanup)
    }

    fn retire_task_budget_control(
        &mut self,
        record: &ControlRecord,
        raw: &str,
        secrets: &core::SecretPolicy,
    ) -> Result<()> {
        let task = record.payload["task_id"]
            .as_str()
            .ok_or_else(|| control_error("retired Task control has no Task id"))?;
        self.task_write(|tx| {
            let (seq, previous) = control_position(tx, false)?;
            let summary = task_summary(tx, task)?;
            if seq.checked_add(1) != Some(record.seq)
                || previous != record.previous
                || record.payload["expected_rev"].as_i64() != Some(summary.rev)
                || secrets.contains_payload_secret(&record.payload)
            {
                return Err(control_error("retired Task control has a different admission basis"));
            }
            if let Some(submission) = &record.submission
                && event_high_water(tx)? == record.before - 1
            {
                if secrets.contains_payload_secret(&submission.data) {
                    return Err(control_error("owner submission contains a credential"));
                }
                let event = insert_daemon_event(
                    tx, submission.at, "owner.submitted", "owner", None, None,
                    submission.data.clone(),
                )?;
                if event.seq != record.before {
                    return Err(control_error("retired owner submission has a different Event sequence"));
                }
            }
            if event_high_water(tx)? != record.before {
                return Err(control_error("retired Task control has a different Store Event boundary"));
            }
            // Retire the former allowance effects and preserve the witnessed sequence boundary.
            if record.after > record.before {
                crate::record_retired_task_control_boundary_tx(
                    tx, record.after, record.at, task, &record.id,
                )?;
            }
            insert_task_admission_tx(
                tx, &record.id, &record.principal, &record.method, &record.digest, task,
                &json!({"retired":true,"task_id":task,"rev":summary.rev}), record.at,
            )?;
            db!(tx.execute(
                "UPDATE task_admissions SET control_seq=?2,control_hash=?3,control_record=?4 WHERE id=?1",
                params![record.id, record.seq, core::task_revision_digest(raw.as_bytes()), raw],
            ));
            Ok(())
        })
    }

    pub fn record_task_control_notice(&mut self, message: &str, now: i64) -> Result<()> {
        self.task_write(|tx| {
            let exists: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE kind='x.user.notify' AND family='task.control'
                               AND json_extract(data,'$.message')=?1)",
                [message], |row| row.get(0),
            ));
            if !exists {
                insert_daemon_event(tx, now, "x.user.notify", "task.control", None, None,
                    json!({"title":"Task dispatch paused", "message":message}))?;
            }
            Ok(())
        })
    }
}

pub(super) fn control_error(message: &str) -> Error {
    Error::new(ErrorCode::SourceIntegrity, message)
}

fn decode_control(raw: &str) -> Result<ControlRecord> {
    if raw.len() > MAX_CONTROL_RECORD {
        return Err(control_error("owner control frame exceeds its size limit"));
    }
    let record: ControlRecord =
        decode(raw).map_err(|_| control_error("invalid owner control frame"))?;
    let field_shape_valid = match (record.version, record.field_intent_v1.as_deref()) {
        (1, None) => true,
        (2, Some(fingerprint)) => {
            record.method == "task.edit"
                && record.payload.get("field_intent").is_none()
                && fingerprint.len() == 64
                && fingerprint
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }
        (3, None) => matches!(
            record.method.as_str(),
            "task.resume" | TASK_INFRA_FIXED_METHOD
        ),
        _ => false,
    };
    if !field_shape_valid
        || record.seq < 1
        || record.principal != "owner"
        || record.before < 0
        || record.after < record.before
        || record.payload.get("id").and_then(Value::as_str) != Some(&record.id)
        || canonical::digest(&record.payload)? != record.digest
        || (record.method == "task.adopt") != record.adoption_claim.is_some()
        || record.submission.as_ref().is_some_and(|submission| {
            record.before == 0
                || submission.data.get("method").and_then(Value::as_str)
                    != Some(control_submission_method(&record.method))
                || submission.data.get("mutation_id").and_then(Value::as_str) != Some(&record.id)
        })
    {
        return Err(control_error(
            "owner control frame failed identity or ordering checks",
        ));
    }
    Ok(record)
}

fn decode_control_payload<T: serde::de::DeserializeOwned>(record: &ControlRecord) -> Result<T> {
    serde_json::from_value(record.payload.clone())
        .map_err(|_| control_error("invalid owner control payload"))
}

/// The Store evidence used to recover an owner control journal.
pub struct TaskControlReader<'a>(pub(crate) &'a Connection);

impl TaskControlReader<'_> {
    pub fn has_executor_move(&self) -> Result<bool> {
        self.0
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE method='task.move')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Tasks created by managers and triggers need not have an Owner frame.
    /// Include definitions awaiting a plan, edit or trigger admission.
    pub fn has_task_class(&self) -> Result<bool> {
        self.0.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM export_pending WHERE json_extract(definition,'$.class') IS NOT NULL
                UNION ALL
                SELECT 1 FROM task_admissions a, json_tree(a.receipt,'$.request') j
                WHERE a.method IN ('task.plan','task.edit') AND j.key='class' AND j.path LIKE '%.definition'
                UNION ALL
                SELECT 1 FROM accepted_definitions d, json_each(d.definition,'$.trigger') t
                WHERE d.kind='triggers' AND json_extract(t.value,'$.action.definition.class') IS NOT NULL
            )",
            [],
            |row| row.get(0),
        ).map_err(sql_error!())
    }

    pub fn watermark(&self) -> Result<(i64, String)> {
        control_position(self.0, true)
    }

    pub fn high_water(&self) -> Result<i64> {
        crate::event_high_water(self.0)
    }

    pub fn transferred_workspace_task(&self) -> Result<Option<String>> {
        self.0.query_row(
                "SELECT successor.task_id FROM task_custody_with_workspace successor
             JOIN task_custody_with_workspace prior ON prior.task_id=successor.task_id
               AND prior.gen=json_extract(successor.workspace_json,'$.handoff.source.gen')
               AND prior.attempt_id=json_extract(successor.workspace_json,'$.handoff.source.attempt_id')
             WHERE successor.workspace_state='ready' AND prior.workspace_state='removed'
               AND json_extract(successor.workspace_json,'$.worktree_path')=
                   json_extract(prior.workspace_json,'$.worktree_path')
             ORDER BY successor.task_id LIMIT 1",
            [],
            |row| row.get(0),
        ).optional().map_err(sql_error!())
    }

    /// An older daemon can decode this custody but cannot finish the active
    /// restart-clean cleanup while its Workspace writer gate is disabled.
    pub fn pending_nonterminal_restart_clean_cleanup_task(&self) -> Result<Option<String>> {
        self.0
            .query_row(
                "SELECT s.task_id FROM integration_steps s
                 JOIN tasks t ON t.id=s.task_id
                 WHERE s.kind='cleanup' AND s.state IN ('planned','sending','unknown','failed')
                   AND json_extract(s.admissions,'$.restart_clean_release') IS NOT NULL
                   AND t.status NOT IN ('done','cancelled')
                 ORDER BY s.task_id LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn detached_workspace_agent(&self) -> Result<Option<i64>> {
        self.0
            .query_row(
                "SELECT w.agent FROM workspaces w
                 WHERE w.phase!='removed'
                   AND (json_extract(w.outcome,'$.verified_creation.state')='verified_detached'
                     OR (json_extract(w.outcome,'$.stage')='creation'
                         AND json_extract(w.outcome,'$.result.state')='verified_detached')
                     OR json_extract(w.outcome,'$.resume_previous.outcome.verified_creation.state')='verified_detached'
                     OR (json_extract(w.outcome,'$.resume_previous.outcome.stage')='creation'
                         AND json_extract(w.outcome,'$.resume_previous.outcome.result.state')='verified_detached'))
                 ORDER BY w.agent LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn next_pending(&self, after: i64) -> Result<Option<(i64, String, String)>> {
        self.0
            .query_row(
                "SELECT control_seq,control_hash,control_record FROM task_admissions
             WHERE control_record IS NOT NULL AND control_seq>?1 ORDER BY control_seq LIMIT 1",
                [after],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())
    }
}

/// Read one consistent snapshot of the recovery evidence without migrating the Store.
pub fn read_task_control_store<T>(
    store_path: &std::path::Path,
    read: impl FnOnce(TaskControlReader<'_>) -> Result<T>,
) -> Result<T> {
    let mut connection =
        Connection::open_with_flags(store_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
    prepare_offline_workspace_reader(&connection)?;
    let snapshot = connection.transaction().map_err(sql_error!())?;
    read(TaskControlReader(&snapshot))
}

pub(crate) fn control_position(tx: &Connection, durable: bool) -> Result<(i64, String)> {
    let sql = if durable {
        "SELECT control_seq,control_hash FROM task_admissions WHERE control_seq IS NOT NULL
         AND control_record IS NULL ORDER BY control_seq DESC LIMIT 1"
    } else {
        "SELECT control_seq,control_hash FROM task_admissions WHERE control_seq IS NOT NULL
         ORDER BY control_seq DESC LIMIT 1"
    };
    Ok(tx
        .query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default())
}

pub(crate) fn task_control_context(
    tx: &Transaction<'_>,
    principal: &str,
    method: &str,
    payload: &Value,
) -> Result<Option<(i64, String)>> {
    if principal != "owner" {
        return Ok(None);
    }
    let context: Option<String> = if method == "task.adopt" {
        let project_id = payload["definition"]["project_id"]
            .as_str()
            .ok_or_else(|| control_error("Task adoption has no Project id"))?;
        let project = crate::projects::project_registration_tx(tx, project_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
        Some(encode_json(&(
            accepted_task_workflow(tx)?,
            project.id,
            project.revision,
            project.checkout,
            project.repo_common_dir,
        ))?)
    } else if matches!(
        method,
        "task.create" | LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        db!(tx
            .query_row(
                "SELECT json_array(revision,definition) FROM accepted_definitions
             WHERE kind='workflow' ORDER BY revision DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional())
    } else if matches!(method, "task.stop" | "task.resume" | "task.move") {
        db!(tx.query_row(
            "SELECT json_array(rev,gen,status,current_attempt_id,scope,budget_root_id,attempts_left,
                               wall_left_ms/60000,usd_left,held_reason,held_reason_before,
                               prev_status,pending,gate_wait)
             FROM tasks WHERE id=?1",
            [payload.get("task_id").and_then(Value::as_str)],
            |row| row.get(0),
        ).optional())
    } else {
        db!(tx
            .query_row(
                "SELECT json_array(rev,gen,status,current_attempt_id,scope,budget_root_id,
                              attempts_left,wall_left_ms/60000,usd_left)
             FROM tasks WHERE id=?1",
                [payload.get("task_id").and_then(Value::as_str)],
                |row| row.get(0),
            )
            .optional())
    };
    Ok(Some((
        event_high_water(tx)?,
        core::task_revision_digest(context.unwrap_or_default().as_bytes()),
    )))
}

fn control_submission_method(method: &str) -> &str {
    if matches!(
        method,
        LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        "command.submit"
    } else {
        method
    }
}

/// `task.adopt` response as releases before the adoption `state` field
/// encoded it (e1adfd20d): same field order, no `state`, both ids required.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PreStateAdoptResponse {
    id: String,
    task_id: String,
    attempt_id: String,
    start_id: String,
}

/// Outcome digest of a `task.adopt` result as a binary predating the adoption
/// `state` field encoded it: `state` removed from the response and from the
/// adopted/pending event data, the response re-encoded through its old shape
/// so the bytes match the original. Only an admitted adoption existed then, so
/// a response without both ids cannot match. Claim-event bytes are untouched:
/// the claim flow did not change across the releases that wrote adopt frames.
fn adopt_compat_outcome(response: &impl serde::Serialize, events: &[Event]) -> Result<String> {
    let mut response_value = serde_json::to_value(response)
        .map_err(|_| control_error("Task adoption replay response is not JSON"))?;
    if let Some(object) = response_value.as_object_mut() {
        let _removed = object.remove("state");
    }
    let mut events_value = serde_json::to_value(events)
        .map_err(|_| control_error("Task adoption replay events are not JSON"))?;
    if let Some(items) = events_value.as_array_mut() {
        for item in items {
            let is_adopt = item
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind == "task.adopted" || kind == "task.adoption_pending");
            if is_adopt && let Some(data) = item.get_mut("data").and_then(Value::as_object_mut) {
                let _removed = data.remove("state");
            }
        }
    }
    let response: PreStateAdoptResponse = serde_json::from_value(response_value)
        .map_err(|_| control_error(CONTROL_REPLAY_MISMATCH))?;
    let events: Vec<Event> = serde_json::from_value(events_value)
        .map_err(|_| control_error("Task adoption replay events changed shape"))?;
    Ok(core::task_revision_digest(
        encode_json(&(&response, &events))?.as_bytes(),
    ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The journal frame binds the original command to its transaction and outcome"
)]
pub(crate) fn record_task_control_tx(
    tx: &Transaction<'_>,
    context: Option<(i64, String)>,
    principal: &str,
    method: &str,
    digest: &[u8],
    payload: Value,
    secrets: &core::SecretPolicy,
    response: &impl serde::Serialize,
    events: &[Event],
    at: i64,
    replay_adopt_outcome: Option<&str>,
    field_intent_v1: Option<&str>,
) -> Result<()> {
    let Some((before, context)) = context else {
        return Ok(());
    };
    let id = payload["id"]
        .as_str()
        .ok_or_else(|| control_error("owner control is missing its admission id"))?
        .to_owned();
    let (previous_seq, previous) = control_position(tx, false)?;
    let submission: Option<(i64, String)> = db!(tx
        .query_row(
            "SELECT ts,data FROM events WHERE seq=?1 AND kind='owner.submitted' AND family='owner'
         AND json_extract(data,'$.method')=?2 AND json_extract(data,'$.mutation_id')=?3",
            params![before, control_submission_method(method), id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let submission = submission
        .map(|(at, data)| -> Result<_> {
            Ok(ControlSubmission {
                at,
                data: decode(&data)?,
            })
        })
        .transpose()?
        .filter(|entry| !secrets.contains_payload_secret(&entry.data));
    let adoption_claim = (method == "task.adopt")
        .then(|| Store::adoption_control_claim_on(tx, &id))
        .transpose()?;
    if let Some(claim) = &adoption_claim
        && secrets.contains_payload_secret(&admission_response(claim)?)
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Task adoption claim contains a credential",
        ));
    }
    let mut outcome = core::task_revision_digest(encode_json(&(response, events))?.as_bytes());
    if method == "task.adopt"
        && let Some(expected) = replay_adopt_outcome
        && outcome != expected
    {
        // Only the outcome encoding changed. Regenerate the rest of the
        // frame, including the accepted Project, under the exact hash guard.
        outcome = adopt_compat_outcome(response, events)?;
        if outcome != expected {
            return Err(control_error(CONTROL_REPLAY_MISMATCH));
        }
    }
    let scan_retry = matches!(method, "task.resume" | TASK_INFRA_FIXED_METHOD)
        && events.iter().any(|event| {
            event.kind == "task.secret_scan_retry_requested"
                && event.data.get("id").and_then(Value::as_str) == Some(id.as_str())
        });
    let record = ControlRecord {
        version: if scan_retry {
            3
        } else if field_intent_v1.is_some() {
            2
        } else {
            1
        },
        seq: previous_seq
            .checked_add(1)
            .ok_or_else(|| control_error("owner control sequence exhausted"))?,
        previous,
        id,
        principal: principal.to_owned(),
        method: method.to_owned(),
        digest: digest.to_vec(),
        payload,
        at,
        before,
        after: event_high_water(tx)?,
        context,
        outcome,
        dependency_gate: method == "task.edit"
            && events
                .iter()
                .any(|event| event.kind == "task.dependency_proposed"),
        submission,
        adoption_claim,
        field_intent_v1: field_intent_v1.map(str::to_owned),
    };
    let raw = encode_json(&record)?;
    if raw.len() > MAX_CONTROL_RECORD {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Owner control exceeds the journal frame size limit",
        ));
    }
    let changed = tx.execute(
        "UPDATE task_admissions SET control_seq=?2,control_hash=?3,control_record=?4 WHERE id=?1",
        params![
            record.id,
            record.seq,
            core::task_revision_digest(raw.as_bytes()),
            raw
        ],
    ).map_err(|error| match &error {
        rusqlite::Error::SqliteFailure(_, Some(message)) if message == CONTROL_REPLAY_MISMATCH => {
            control_error(CONTROL_REPLAY_MISMATCH)
        }
        _ => sql_error!(error),
    })?;
    if changed != 1 {
        return Err(control_error("owner control has no admission receipt"));
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Task admission records the exact command identity and receipt in its caller's transaction."
)]
pub(crate) fn insert_task_admission_tx<T: serde::Serialize>(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    task_id: &str,
    receipt: &T,
    now: i64,
) -> Result<()> {
    validate_mutation_admission(tx, id)?;
    db!(tx.execute(
        "INSERT INTO task_admissions(id,principal,method,digest,task_id,receipt,created_at,gate_depends)
         VALUES (?1,?2,?3,?4,?5,?6,?7,
                 CASE WHEN ?3='task.edit' THEN json_extract(?6,'$.gate.subject.depends') END)",
        params![
            id,
            principal,
            method,
            digest,
            task_id,
            encode_json(receipt)?,
            now
        ],
    ));
    Ok(())
}

pub(super) fn record_project_manager_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    method: &str,
    actor: &str,
    lease: &project_assignment::LocalTaskAssignment,
) -> Result<()> {
    // Rollback readers use the original Owner receipt. Keep attribution in a
    // companion admission so it shares the receipt's retention, not the Event's.
    let attribution = encode_json(&json!({"method": method, "project_id": lease.project,
        "epoch": lease.epoch, "revision": lease.revision}))?;
    let inserted = db!(tx.execute(
        "INSERT INTO task_admissions(id,principal,method,digest,task_id,receipt,created_at)
         SELECT ?1,?2,?3,digest,task_id,?4,created_at FROM task_admissions
         WHERE id=?5 AND method=?6 AND principal='owner'",
        params![
            project_manager_attribution_id(id),
            actor,
            LOCAL_MANAGER_ATTRIBUTION,
            attribution,
            id,
            method
        ],
    ));
    if inserted != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Delegated Task receipt is missing",
        ));
    }
    Ok(())
}

pub(crate) fn folder_task_create_receipt_on(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskMutationResponse> {
    let receipt: String = db!(conn.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1
         AND principal='folder' AND method='task.create'",
        [task_id],
        |row| row.get(0),
    ));
    decode(&receipt)
}

pub(crate) fn write_task_plan_receipt_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    plan_id: &str,
    record: &impl serde::Serialize,
) -> Result<()> {
    let rows = db!(tx.execute(
        "UPDATE task_admissions SET receipt=?3
                 WHERE id=?1 AND task_id=?2 AND method='task.plan'",
        params![plan_id, task_id, encode_json(record)?],
    ));
    if rows != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Plan admission disappeared",
        ));
    }
    Ok(())
}

/// Pending edits change their outcome, not the original local Owner input.
pub(super) fn finish_task_edit_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    task: &str,
    response: &impl serde::Serialize,
    dependency: bool,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=CASE
            WHEN json_type(receipt,'$.field_intent_v1')='text'
            THEN json_object('response',json(?3),'field_intent_v1',json_extract(receipt,'$.field_intent_v1'))
            ELSE ?3 END
         WHERE id=?1 AND task_id=?2 AND method='task.edit'
           AND (NOT ?4 OR json_extract(receipt,'$.gate.subject.kind')='dependency')",
        params![id, task, encode_json(response)?, dependency],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The Task edit is no longer pending",
        ));
    }
    Ok(())
}

/// A resume admission supersedes every earlier pause. Record that on those
/// Stop receipts so the pause lookup needs neither Event retention nor clocks.
pub(crate) fn supersede_owner_pauses_tx(
    tx: &Transaction<'_>,
    task: &str,
    resume: &str,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_set(receipt,'$.resumed_by',?2)
         WHERE task_id=?1 AND method='task.stop' AND json_type(receipt,'$.pause')='object'
           AND json_extract(receipt,'$.resumed_by') IS NULL",
        params![task, resume],
    ));
    Ok(())
}

pub(crate) fn approve_deferred_dependency_edit_tx(
    tx: &Transaction<'_>,
    task: &str,
    edit: &str,
    now: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_remove(receipt,'$.gate')
         WHERE id=?1 AND task_id=?2 AND method='task.edit'
           AND json_extract(receipt,'$.gate.subject.kind')='dependency'",
        params![edit, task],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The dependency edit is no longer pending",
        ));
    }
    append_task_pending_tx(tx, task, &json!({"kind":"edit","id":edit}), now)?;
    sync_dependency_gate_closed_tx(tx, task, now)
}

pub(crate) fn record_review_owner_approval_tx(
    tx: &Transaction<'_>,
    task: &str,
    verdict_id: &str,
    decision: &core::api::TaskGateDecisionRequest,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_set(receipt,'$.verdict.owner_approval',
           json_object('gate_id',?3,'decision_id',?4))
         WHERE id=?1 AND task_id=?2 AND method='task.verdict'
           AND json_extract(receipt,'$.verdict.gate')='accept_review'
           AND json_extract(receipt,'$.verdict.owner_approval') IS NULL",
        params![verdict_id, task, decision.gate_id, decision.id],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Review acceptance evidence changed",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn change_admission_requires_registered_origin_but_preserves_report_replay() {
    use crate::{ProjectRegistrationInput, SettingsRouteUpdate};
    use eliot_core::api::{
        AccountDefinition, RouteDefinition, RoutesDefinition, SUPPORTED_HARNESSES,
    };
    use serde_json::json;

    crate::store_regression_tests::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let at = ulid::Ulid::generate().timestamp_ms() as i64;
    let mut store = Store::open(&path).unwrap();
    let mut workflow = WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    let harness = SUPPORTED_HARNESSES[0];
    let routes = RoutesDefinition {
        account: [(
            "fixture".into(),
            AccountDefinition {
                max_live: 1,
                reserve: 0,
            },
        )]
        .into(),
        route: vec![RouteDefinition {
            id: "fixture".into(),
            harness: harness.into(),
            model: "fixture".into(),
            family: "fixture".into(),
            account: "fixture".into(),
            priority: 0,
            fallback: vec![],
            price: json!("unknown"),
            verified_version: "1".into(),
            legacy_profile: None,
        }],
        ..RoutesDefinition::default()
    };
    store
        .bootstrap_definitions(
            Some(&workflow),
            Some(SettingsRouteUpdate {
                expected_rev: 0,
                definition: routes,
            }),
            false,
            None,
        )
        .unwrap();
    let project = "fixture-project";
    let checkout = root.to_string_lossy().into_owned();
    store
        .upsert_project_registration(
            "owner",
            &ProjectRegistrationInput {
                id: project.into(),
                checkout: checkout.clone(),
                repo_common_dir: checkout,
                git: None,
                profiles: vec!["fixture".into()],
                actions: vec![],
            },
            at,
        )
        .unwrap();

    let report = TaskCreateRequest {
        id: id(),
        definition: serde_json::from_value(json!({
            "project_id": project, "source_request": "fixture", "goal": "fixture",
            "criteria": ["C1: fixture"], "scope": [], "kind": "report"
        }))
        .unwrap(),
    };
    let mut change = report.clone();
    change.id = id();
    change.definition.kind = core::api::TaskKind::Change;
    let secrets = core::SecretPolicy::default();
    for prefix in ["proj", "svcacct", "admin"] {
        let mut sensitive = report.clone();
        sensitive.definition.goal = format!("example sk-{prefix}-{}", "x".repeat(24));
        let refusal = store
            .create_task("owner", &sensitive, Ok(()), &secrets, at)
            .unwrap_err();
        assert_eq!(refusal.code, ErrorCode::SecretInPayload);
    }
    let refusal = store
        .create_task("owner", &change, Ok(()), &secrets, at)
        .unwrap_err();
    assert_eq!(refusal.code, ErrorCode::Invalid);
    assert_eq!(
        refusal.failure_where.as_deref(),
        Some("missing_publish_target")
    );
    let stored: i64 = store
        .connection
        .query_row(
            "SELECT (SELECT count(*) FROM tasks WHERE id=?1) +
                    (SELECT count(*) FROM task_attempts WHERE task_id=?1) +
                    (SELECT count(*) FROM task_admissions WHERE task_id=?1)",
            [&change.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, 0);

    let accepted = store
        .create_task("owner", &report, Ok(()), &secrets, at)
        .unwrap();
    report.validate_response(&accepted.value).unwrap();
    let replay = store
        .create_task(
            "owner",
            &report,
            Err(Error::new(
                ErrorCode::Internal,
                "replay must not recheck scope",
            )),
            &secrets,
            at + 1,
        )
        .unwrap();
    assert_eq!(replay.value, accepted.value);
    assert!(replay.events.is_empty());

    let edit = TaskEditRequest {
        id: id(),
        task_id: report.id.clone(),
        expected_rev: 1,
        definition: change.definition.clone(),
        field_intent: None,
    };
    let refusal = store
        .edit_task("owner", &edit, Ok(()), &secrets, at + 2)
        .unwrap_err();
    assert_eq!(
        refusal.failure_where.as_deref(),
        Some("missing_publish_target")
    );
    let (summary, definition) = store.task_definition(&report.id).unwrap();
    assert_eq!(summary.rev, 1);
    assert_eq!(definition.kind, core::api::TaskKind::Report);

    // Save the pre-receipt Store. Model a legacy admitted Change under the
    // old registration contract, then run real journal recovery on the copy.
    let busy: i64 = store
        .connection
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    drop(store);
    let restored_dir = root.join("restored");
    std::fs::create_dir(&restored_dir).unwrap();
    let restored_path = restored_dir.join("eliot.db");
    std::fs::copy(&path, &restored_path).unwrap();
    let mut legacy = Store::open(&path).unwrap();
    legacy
        .connection
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER {CONTROL_REPLAY_GUARD}
         BEFORE UPDATE OF control_hash ON main.task_admissions WHEN 0 BEGIN
             SELECT RAISE(ABORT, 'legacy fixture');
         END;"
        ))
        .unwrap();
    let old = legacy
        .create_task("owner", &change, Ok(()), &secrets, at + 3)
        .unwrap();
    let seq = legacy
        .pending_task_control(Some(&change.id))
        .unwrap()
        .unwrap();
    let (_, _, frame) = legacy.next_task_control(seq - 1).unwrap().unwrap();

    let mut restored = Store::open(&restored_path).unwrap();
    let (prior, _) = restored.task_definition(&report.id).unwrap();
    assert_eq!(prior.rev, accepted.value.rev);
    assert!(
        restored
            .pending_task_control(Some(&change.id))
            .unwrap()
            .is_none()
    );
    restored.replay_task_control(&frame, &secrets).unwrap();
    let (summary, _) = restored.task_definition(&change.id).unwrap();
    assert_eq!(summary.rev, old.value.rev);
    assert_eq!(summary.status, old.value.status);
    assert!(!task_control_replay_active(&restored.connection).unwrap());
    drop(restored);
    drop(legacy);
    temp.close().unwrap();
}

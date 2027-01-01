use super::*;
use eliot_core::api::TaskCancelRequest;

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
        })
    }

    pub(crate) fn check_cancel(&self) -> Result<()> {
        if self.secrets.contains_payload_secret(&self.payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task cancellation contains a credential",
            ));
        }
        Ok(())
    }

    pub(crate) fn control<T: serde::de::DeserializeOwned>(
        self,
        store: &mut Store,
        audit: Option<&OwnerProcess>,
        apply: impl FnOnce(Self, &Transaction<'_>) -> Result<Change<T>>,
    ) -> Result<Change<T>> {
        // Both commit paths check replay in the transaction. Only a closed
        // writer needs the separate read of a previously committed receipt.
        if let Err(error) = store.ensure_writer_healthy() {
            store.ensure_committed_reads()?;
            return self
                .replay_on(&store.connection)?
                .map(Change::without_events)
                .ok_or(error);
        }
        store.task_write(|tx| {
            let event = audit
                .map(|process| {
                    owner_submission_event_tx(tx, self.method, Some(self.id), process, self.now)
                })
                .transpose()?;
            let mut change = apply(self, tx)?;
            if let Some(event) = event {
                change.events.insert(0, event);
            }
            Ok(change)
        })
    }

    pub(crate) fn commit_cancel(
        self,
        tx: &Transaction<'_>,
        request: &TaskCancelRequest,
    ) -> Result<Change<TaskMutationResponse>> {
        Store::commit_cancel_tx(
            tx,
            request,
            self.now,
            self.payload,
            self.digest,
            self.delegation,
        )
    }

    pub(crate) fn commit(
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
        } = self;
        let receipt_principal = delegation
            .as_ref()
            .map_or(principal, DelegatedTaskFence::receipt_principal);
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
        let TaskAdmissionOutcome {
            response: mut value,
            task_id,
            mut receipt,
            event_kind,
            mut events,
            requeue,
        } = apply(tx, &payload)?;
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
            .ok_or_else(|| receipt_error("Missing settled edit receipt"))?;
        }
        if let Some((fence, scope)) = verified_delegation {
            let outcome =
                json!({"task_id": &task_id, "event": event_kind, "status": receipt.get("status")});
            events.push(fence.audit_tx(tx, now, id, method, &scope.primary_project, outcome)?);
        }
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
                if trigger.trigger_id == core::api::REPAIR_TRIGGER {
                    link_repair_tx(tx, trigger.firing)?;
                }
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
}

pub(super) fn receipt_error(message: &str) -> Error {
    Error::new(ErrorCode::SourceIntegrity, message)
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
                ..Default::default()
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
    drop(store);
    temp.close().unwrap();
}

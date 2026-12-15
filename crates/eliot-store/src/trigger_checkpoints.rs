//! The scheduler's single durable cursor and pending admission per trigger.

use super::*;
use eliot_core::api::{
    MAX_TRIGGERS, OwnerWait, TriggerCheckpointView, TriggerDefinition, TriggerFiringView,
    TriggersDefinition,
};

pub(super) fn read(db: &Connection) -> Result<Vec<TriggerCheckpointView>> {
    let mut statement = db
        .prepare(
            "SELECT trigger_id, revision, cursor, pending_id, pending_revision, pending_cursor,
                    disabled_reason FROM trigger_checkpoints ORDER BY trigger_id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            let pending_id: Option<String> = row.get(3)?;
            Ok(TriggerCheckpointView {
                trigger_id: row.get(0)?,
                revision: row.get(1)?,
                cursor: row.get(2)?,
                pending: match pending_id {
                    Some(id) => Some(TriggerFiringView {
                        id,
                        revision: row.get(4)?,
                        cursor: row.get(5)?,
                    }),
                    None => None,
                },
                disabled_reason: row.get(6)?,
            })
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
}

pub(super) fn accept_revision_tx(
    tx: &Transaction<'_>,
    rev: i64,
    definition: &TriggersDefinition,
    now: i64,
) -> Result<()> {
    let event_boundary = event_high_water(tx)?;
    // The revision this edit supersedes; absent on first accept, in which
    // case every trigger below is new. When the superseded revision itself
    // cannot decode, the Owner's expected-revision replacement must still
    // land (the decode error recommends exactly this repair): no ambiguous
    // old trigger counts as unchanged, so every trigger below takes the
    // new/changed path. Real store failures still propagate.
    let prior = match super::definitions::triggers_at_revision(tx, rev.saturating_sub(1)) {
        Ok(prior) => prior,
        Err(error) if super::definitions::is_definition_decode_failure(&error) => None,
        Err(error) => return Err(error),
    };
    let previous: std::collections::HashMap<&str, &TriggerDefinition> = prior
        .as_ref()
        .map(|accepted| {
            accepted
                .triggers
                .iter()
                .map(|trigger| (trigger.id.as_str(), trigger))
                .collect()
        })
        .unwrap_or_default();
    let checkpoints: std::collections::HashMap<String, TriggerCheckpointView> = read(tx)?
        .into_iter()
        .map(|checkpoint| (checkpoint.trigger_id.clone(), checkpoint))
        .collect();
    // A removed trigger keeps its pending firing for receipt readback.
    for (id, checkpoint) in &checkpoints {
        if definition.triggers.iter().any(|trigger| &trigger.id == id) {
            continue;
        }
        if checkpoint.disabled_reason.is_some() {
            coordination::sync_owner_wait_tx(tx, &wait_subject(id), None, now)?;
        }
        tx.execute(
            "UPDATE trigger_checkpoints SET retired=1, disabled_reason=NULL WHERE trigger_id=?1",
            params![id],
        )
        .map_err(sql_error!())?;
    }
    for trigger in &definition.triggers {
        let unchanged = previous
            .get(trigger.id.as_str())
            .is_some_and(|prior| *prior == trigger)
            && checkpoints.contains_key(&trigger.id);
        if unchanged {
            // Leave the definition revision and its firing identity intact.
            continue;
        }
        // A new definition starts at the edit boundary. An earlier firing
        // stays pending under its own revision until readback settles it.
        if checkpoints
            .get(&trigger.id)
            .is_some_and(|checkpoint| checkpoint.disabled_reason.is_some())
        {
            coordination::sync_owner_wait_tx(tx, &wait_subject(&trigger.id), None, now)?;
        }
        let cursor = if trigger.cron.is_some() {
            now
        } else {
            event_boundary
        };
        tx.execute(
            "INSERT INTO trigger_checkpoints(trigger_id, revision, cursor, enabled)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(trigger_id) DO UPDATE SET revision=excluded.revision,
                 enabled=excluded.enabled, cursor=excluded.cursor, retired=0,
                 disabled_reason=NULL",
            params![trigger.id, rev, cursor, trigger.enabled],
        )
        .map_err(sql_error!())?;
    }
    tx.execute(
        "DELETE FROM trigger_checkpoints WHERE retired=1 AND pending_id IS NULL",
        [],
    )
    .map_err(sql_error!())?;
    let count: i64 = tx
        .query_row("SELECT COUNT(*) FROM trigger_checkpoints", [], |row| {
            row.get(0)
        })
        .map_err(sql_error!())?;
    if count > MAX_TRIGGERS as i64 {
        return Err(Error::new(
            ErrorCode::Busy,
            "waiting for retired trigger firings before accepting more trigger ids",
        ));
    }
    Ok(())
}

/// Store-only authority to admit the action selected by the scheduler.
#[derive(Clone, Copy)]
pub struct TriggerAdmission<'a> {
    pub trigger_id: &'a str,
    pub firing: &'a TriggerFiringView,
}

impl TriggerAdmission<'_> {
    /// Called inside ordinary admission, after checking its original receipt.
    pub(super) fn require_current_tx(
        self,
        tx: &Transaction<'_>,
        id: &str,
    ) -> Result<core::EventCause> {
        let Self { trigger_id, firing } = self;
        if id != firing.id {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "action id differs from pending firing",
            ));
        }
        let source: Option<Option<i64>> = tx
            .query_row(
                "SELECT pending_event_seq FROM trigger_checkpoints
             WHERE trigger_id=?1 AND pending_id=?2 AND revision=?3 AND pending_revision=?3
               AND pending_cursor=?4 AND enabled=1 AND retired=0 AND disabled_reason IS NULL",
                params![trigger_id, firing.id, firing.revision, firing.cursor],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(source) = source else {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "trigger firing was superseded",
            ));
        };
        let mut path = source
            .map(|seq| event_trigger_path(tx, seq))
            .transpose()?
            .unwrap_or_default();
        // Current selection already checked these rules. Keep the exact same
        // fence when replaying a still-pending firing from before upgrade.
        if !can_follow(&path, trigger_id) {
            return Err(Error::new(
                ErrorCode::HistoryGap,
                "pending firing repeats or exceeds its trigger ancestry",
            ));
        }
        path.push(trigger_id.to_owned());
        Ok(core::EventCause {
            command_id: id.to_owned(),
            rule: None,
            depth: 0,
            remote_call: None,
            trigger_path: path,
        })
    }

    pub(super) fn complete_tx(
        self,
        tx: &Transaction<'_>,
        cause: core::EventCause,
        events: &mut [Event],
    ) -> Result<()> {
        for event in events {
            annotate_new_event_cause_tx(tx, event, cause.clone())?;
        }
        clear_pending_tx(tx, self.trigger_id, self.firing)
    }
}

enum TaskTriggerBirth {
    Untracked,
    Unknown,
    Proven(Box<core::EventCause>),
}

const PLAN_CHILD_TRIGGER_PRINCIPAL: &str = "internal:task-plan-child";
const PLAN_CHILD_TRIGGER_METHOD: &str = "task.plan.child_birth";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanChildTriggerBirth {
    pub child: String,
    pub parent: String,
    pub plan: String,
    pub slot: usize,
    pub origin: Option<core::EventCause>,
}

fn plan_child_trigger_birth_id(child: &str) -> String {
    format!("task-plan-child-birth/{child}")
}

pub(super) fn record_child_birth_tx(
    tx: &Transaction<'_>,
    parent: &str,
    child: &str,
    operation: &str,
    slot: usize,
    now: i64,
) -> Result<Option<core::EventCause>> {
    let origin = match task_trigger_birth(tx, parent)? {
        TaskTriggerBirth::Untracked => return Ok(None),
        TaskTriggerBirth::Unknown => None,
        TaskTriggerBirth::Proven(origin) => Some(*origin),
    };
    // The existing companion binds a creation operation and its output slot.
    // A deferred edit produces exactly one follow-up.
    let proof = PlanChildTriggerBirth {
        child: child.to_owned(),
        parent: parent.to_owned(),
        plan: operation.to_owned(),
        slot,
        origin,
    };
    crate::tasks::insert_task_admission_tx(
        tx,
        &plan_child_trigger_birth_id(child),
        PLAN_CHILD_TRIGGER_PRINCIPAL,
        PLAN_CHILD_TRIGGER_METHOD,
        &canonical::digest_serializable(&proof)?,
        child,
        &proof,
        now,
    )?;
    Ok(proof.origin)
}

fn task_trigger_birth(tx: &Transaction<'_>, task: &str) -> Result<TaskTriggerBirth> {
    let companion = plan_child_trigger_birth_id(task);
    let mut query = tx
        .prepare_cached(
            "SELECT id,task_id,principal,method,digest,receipt FROM task_admissions
           WHERE id IN (?1,?2) AND (id=?2 OR
              (task_id=?1 AND principal IN ('trigger','folder') AND method='task.create'))",
        )
        .map_err(sql_error!())?;
    let mut rows = query
        .query(params![task, companion])
        .map_err(sql_error!())?;
    let Some(row) = rows.next().map_err(sql_error!())? else {
        return Ok(TaskTriggerBirth::Untracked);
    };
    let (id, bound_task, principal, method, digest, raw) = (
        row.get::<_, String>(0).map_err(sql_error!())?,
        row.get::<_, String>(1).map_err(sql_error!())?,
        row.get::<_, String>(2).map_err(sql_error!())?,
        row.get::<_, String>(3).map_err(sql_error!())?,
        row.get::<_, Vec<u8>>(4).map_err(sql_error!())?,
        row.get::<_, String>(5).map_err(sql_error!())?,
    );
    if rows.next().map_err(sql_error!())?.is_some() {
        return Ok(TaskTriggerBirth::Unknown);
    }
    if id == companion {
        if bound_task != task
            || principal != PLAN_CHILD_TRIGGER_PRINCIPAL
            || method != PLAN_CHILD_TRIGGER_METHOD
        {
            return Ok(TaskTriggerBirth::Unknown);
        }
        return planned_child_trigger_origin(tx, task, &digest, &raw);
    }
    let Ok(mut receipt) = serde_json::from_str::<Value>(&raw) else {
        return Ok(TaskTriggerBirth::Unknown);
    };
    let Some(marker) = receipt
        .as_object_mut()
        .and_then(|record| record.remove("_trigger_origin"))
    else {
        return Ok(if principal == "folder" {
            // An unmarked folder Task may be manual or historical.
            TaskTriggerBirth::Untracked
        } else {
            TaskTriggerBirth::Unknown
        });
    };
    if receipt["id"].as_str() != Some(task) || receipt["task_id"].as_str() != Some(task) {
        return Ok(TaskTriggerBirth::Unknown);
    }
    let Ok(cause) = serde_json::from_value::<core::EventCause>(marker) else {
        return Ok(TaskTriggerBirth::Unknown);
    };
    if cause.trigger_path.is_empty() || cause.validate().is_err() {
        return Ok(TaskTriggerBirth::Unknown);
    }
    let verified = if principal == "trigger" {
        cause.command_id == task
    } else {
        cause.command_id != task && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_admissions
                 WHERE id=?1 AND task_id=?2 AND principal='trigger' AND method='triggers.folder_intake'
                   AND json_extract(receipt,'$.task_id')=?2 AND json_extract(receipt,'$.id')=?2)",
            params![cause.command_id,task],
            |row| row.get::<_,bool>(0),
        ).map_err(sql_error!())?
    };
    Ok(if verified {
        TaskTriggerBirth::Proven(Box::new(cause))
    } else {
        TaskTriggerBirth::Unknown
    })
}

fn planned_child_trigger_origin(
    tx: &Transaction<'_>,
    child: &str,
    digest: &[u8],
    raw: &str,
) -> Result<TaskTriggerBirth> {
    let Ok(proof) = serde_json::from_str::<PlanChildTriggerBirth>(raw) else {
        return Ok(TaskTriggerBirth::Unknown);
    };
    if proof.child != child
        || proof.parent == child
        || validate_ulid(&proof.parent).is_err()
        || validate_ulid(&proof.plan).is_err()
        || canonical::digest_serializable(&proof)?.as_slice() != digest
    {
        return Ok(TaskTriggerBirth::Unknown);
    }
    if !verified_child_slot(tx, &proof)? {
        return Ok(TaskTriggerBirth::Unknown);
    }
    Ok(match proof.origin {
        Some(cause)
            if !cause.trigger_path.is_empty()
                && cause.command_id != child
                && cause.validate().is_ok() =>
        {
            TaskTriggerBirth::Proven(Box::new(cause))
        }
        _ => TaskTriggerBirth::Unknown,
    })
}

fn verified_follow_up(tx: &Transaction<'_>, proof: &PlanChildTriggerBirth) -> Result<bool> {
    use eliot_core::api::TaskEditDisposition;
    let edit = match crate::tasks::task_edit_receipt_on(tx, &proof.plan) {
        Ok(Some(edit)) if edit.task_id == proof.parent && proof.slot == 0 => edit,
        Err(e) if e.code != ErrorCode::SourceIntegrity => return Err(e),
        _ => return Ok(false),
    };
    Ok(edit.response.is_some_and(|reply| {
        reply.id == proof.plan && reply.task_id == proof.parent &&
        matches!(reply.edit_disposition, Some(TaskEditDisposition::FollowUpTaskId(id)) if id == proof.child)
    }))
}

fn verified_child_slot(tx: &Transaction<'_>, proof: &PlanChildTriggerBirth) -> Result<bool> {
    use eliot_core::api::{TaskPlanChild, TaskPlanRequest, TaskPlanResponse, TaskPlanStatus};
    let evidence: Option<(Vec<u8>, String)> = tx
        .query_row(
            "SELECT digest,receipt FROM task_admissions
             WHERE id=?1 AND task_id=?2 AND method='task.plan'",
            params![proof.plan, proof.parent],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((request_digest, raw_plan)) = evidence else {
        return verified_follow_up(tx, proof);
    };
    #[derive(serde::Deserialize)]
    struct AppliedPlanReceipt {
        request: TaskPlanRequest,
        receipt: TaskPlanResponse,
    }
    let Ok(applied) = serde_json::from_str::<AppliedPlanReceipt>(&raw_plan) else {
        return Ok(false);
    };
    let request = &applied.request;
    let reply = &applied.receipt;
    Ok(request.id == proof.plan
        && request.task_id == proof.parent
        && canonical::digest_serializable(request)?.as_slice() == request_digest
        && reply.status == TaskPlanStatus::AppliedRevision
        && request.validate_response(reply).is_ok()
        && reply.child_ids.get(proof.slot) == Some(&proof.child)
        && matches!(
            request.full_next_child_set.0.get(proof.slot),
            Some(TaskPlanChild::New { .. })
        )
        && !request.full_next_child_set.0.iter().zip(&reply.child_ids)
            .any(|(slot, id)| matches!(slot, TaskPlanChild::Retained { task_id, .. } if task_id != id)))
}

pub(super) fn task_event_cause(
    tx: &Transaction<'_>,
    task: &str,
) -> Result<Option<core::EventCause>> {
    Ok(match task_trigger_birth(tx, task)? {
        TaskTriggerBirth::Proven(cause) => Some(*cause),
        TaskTriggerBirth::Untracked | TaskTriggerBirth::Unknown => None,
    })
}

// Legacy data can identify a missing proof, never supply the path to follow.
// Only decode Store-owned fields. In remote_result_rejected the top-level
// task_id is the provider's ID, not the Task that submitted the result.
fn lineage_task<'a>(kind: &str, data: &'a Value) -> Option<&'a str> {
    let task = match kind {
        "task.remote_result_rejected" => data.pointer("/scope/task")?.as_str(),
        "task.custody_reaped" | "task.runtime_adopted" => data.pointer("/start/task")?.as_str(),
        _ => match (data.get("task_id"), data.pointer("/scope/task")) {
            (Some(left), Some(right)) if left == right => left.as_str(),
            (Some(value), None) | (None, Some(value)) => value.as_str(),
            _ => None,
        },
    }?;
    validate_ulid(task).ok().map(|_| task)
}

fn event_trigger_path(tx: &Transaction<'_>, seq: i64) -> Result<Vec<String>> {
    let mut stmt = tx
        .prepare_cached(
            "SELECT source,cause,kind,family,task_id,data,
                agent IS NOT NULL AND generation IS NOT NULL AND native_id IS NOT NULL
         FROM events WHERE seq=?1",
        )
        .map_err(sql_error!())?;
    let mut rows = stmt.query([seq]).map_err(sql_error!())?;
    let row = rows
        .next()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::HistoryGap, "pending trigger Event is missing"))?;
    let source: String = row.get(0).map_err(sql_error!())?;
    let raw: Option<String> = row.get(1).map_err(sql_error!())?;
    let scoped: Option<String> = row.get(4).map_err(sql_error!())?;
    let agent_native: bool = row.get(6).map_err(sql_error!())?;
    if let Some(raw) = raw {
        let cause = serde_json::from_str::<core::EventCause>(&raw)
            .ok()
            .filter(|cause| {
                cause.validate().is_ok()
                    && (cause.trigger_path.is_empty()
                        || source == "daemon"
                        || agent_native
                        || scoped.is_some()
                            && matches!(
                                source.as_str(),
                                "runtime" | "native_readback" | "runtime_exit"
                            ))
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::HistoryGap,
                    "pending Event causal proof is unreadable",
                )
            })?;
        if !cause.trigger_path.is_empty() {
            return Ok(cause.trigger_path);
        }
        // Older inline notices had an ordinary command cause. A retained
        // trigger delivery tied to that exact command rules out a fresh root.
        if agent_native || source == "daemon" {
            let missing: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM messages m JOIN writes w
                    ON w.id=substr(m.delivery_id,1,instr(m.delivery_id,'/')-1)
                 WHERE m.presentation_command=?1 AND w.principal='trigger' AND w.method='mail.send')",
                [&cause.command_id], |r| r.get(0),
            ).map_err(sql_error!())?;
            if missing {
                return Err(Error::new(
                    ErrorCode::HistoryGap,
                    "mail notice lacks its retained trigger ancestry",
                ));
            }
        }
    }
    let kind: String = row.get(2).map_err(sql_error!())?;
    let family: Option<String> = row.get(3).map_err(sql_error!())?;
    if source == "daemon" && kind == "mail.delivered" {
        let encoded: String = row.get(5).map_err(sql_error!())?;
        let delivery = serde_json::from_str::<Value>(&encoded)
            .map_err(|_| Error::new(ErrorCode::HistoryGap, "unreadable mail delivery"))?;
        if let Some(id) = delivery["delivery_id"].as_str()
            && let Some((firing, _)) = id.split_once('/')
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM writes WHERE id=?1 AND principal='trigger' AND method='mail.send')",
                [firing], |r| r.get::<_,bool>(0),
            ).map_err(sql_error!())?
        {
            return Err(Error::new(ErrorCode::HistoryGap, "trigger delivery lacks its retained cause"));
        }
    }
    let data: Value;
    let task = if let Some(task) = scoped.as_deref() {
        task
    } else if source == "daemon"
        && (family.as_deref() == Some("task")
            && kind.starts_with("task.")
            && kind != "task.manager_mutation"
            || kind == "x.user.notify")
    {
        let encoded: String = row.get(5).map_err(sql_error!())?;
        data = serde_json::from_str(&encoded)
            .map_err(|_| Error::new(ErrorCode::HistoryGap, "unreadable Task event ancestry"))?;
        if kind == "x.user.notify" && data.get("task_id").is_none() {
            return Ok(Vec::new());
        }
        lineage_task(&kind, &data)
            .ok_or_else(|| Error::new(ErrorCode::HistoryGap, "Task event has no exact identity"))?
    } else {
        return Ok(Vec::new());
    };
    if !matches!(task_trigger_birth(tx, task)?, TaskTriggerBirth::Untracked) {
        return Err(Error::new(
            ErrorCode::HistoryGap,
            "trigger-created Task event has no retained causal proof",
        ));
    }
    Ok(Vec::new())
}

fn can_follow(path: &[String], trigger_id: &str) -> bool {
    // IDs, not revisions: editing a trigger cannot restart a causal chain.
    // The configured fleet-size limit also bounds chains across edits.
    path.len() < MAX_TRIGGERS && !path.iter().any(|ancestor| ancestor == trigger_id)
}

/// Scheduler outcomes that may advance or hold the durable cursor.
pub enum TriggerSettlement {
    Accepted,
    Superseded,
    Refused(ErrorCode),
    SourceGap,
}

/// What a reserved trigger slot proves about its source row.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TriggerSlotSource {
    /// A cron slot: no event row is involved.
    Cron,
    /// A surviving event row: floor and presence are proven here.
    Event,
    /// A compacted event row: the caller already proved the tombstone, so
    /// only the floor is rechecked and no source row is bound.
    CompactedEvent,
}

impl Store {
    /// Read the ordinary admission receipt before preparing an action again.
    /// Once fenced, the old firing cannot create a receipt after this transaction.
    pub fn trigger_firing_needs_dispatch(&mut self, trigger: TriggerAdmission<'_>) -> Result<bool> {
        self.write_trigger_checkpoint(|tx| {
            let TriggerAdmission { trigger_id, firing } = trigger;
            let active: Option<bool> = tx
                .query_row(
                    "SELECT revision=pending_revision AND enabled=1 AND retired=0
                            AND disabled_reason IS NULL
                     FROM trigger_checkpoints WHERE trigger_id=?1 AND pending_id=?2
                       AND pending_revision=?3 AND pending_cursor=?4",
                    params![trigger_id, firing.id, firing.revision, firing.cursor],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some(active) = active else { return Ok(false) };
            let admitted: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE id=?1
                             AND principal='trigger' AND method IN ('task.create','triggers.folder_intake'))
                         OR EXISTS(SELECT 1 FROM writes WHERE id=?1
                             AND principal='trigger' AND method='mail.send')",
                    [&firing.id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if active && !admitted {
                return Ok(true);
            }
            clear_pending_tx(tx, trigger_id, firing)?;
            Ok(false)
        })
    }

    /// Advance a nonmatching Event page or reserve one matching Event/cron
    /// slot. A concurrent config edit wins the revision/cursor comparison.
    /// A compacted firing keeps the original admission ID: its digest is the
    /// event firing's for the same trigger, revision and sequence.
    pub fn select_trigger_slot(
        &mut self,
        checkpoint: &TriggerCheckpointView,
        cursor: i64,
        source: TriggerSlotSource,
        matches: bool,
    ) -> Result<Option<TriggerFiringView>> {
        let mut pending = if matches {
            let digest = canonical::digest(&json!([
                "trigger-firing",
                checkpoint.trigger_id,
                checkpoint.revision,
                !matches!(source, TriggerSlotSource::Cron),
                cursor
            ]))?;
            let bytes = digest[..16].try_into().map_err(|_| {
                Error::new(ErrorCode::Internal, "trigger firing digest is too short")
            })?;
            Some(TriggerFiringView {
                // An internal admission id cannot start a new public write after receipt expiry.
                id: Ulid::from_parts(0, u128::from_be_bytes(bytes)).to_string(),
                revision: checkpoint.revision,
                cursor,
            })
        } else {
            None
        };
        self.write_trigger_checkpoint(|tx| {
            match source {
                TriggerSlotSource::Cron => {}
                TriggerSlotSource::Event => {
                    let floor = retention::coverage_pruned_through(tx)?;
                    if checkpoint.cursor < floor {
                        return Err(Error::new(ErrorCode::HistoryGap, "trigger Event history is missing"));
                    }
                    if matches {
                        let ancestry = event_trigger_path(tx, cursor)?;
                        if !can_follow(&ancestry, &checkpoint.trigger_id) {
                            pending = None;
                        }
                    } else if !tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM events WHERE seq=?1)", [cursor], |row| row.get::<_, bool>(0),
                    ).map_err(sql_error!())? {
                        return Err(Error::new(ErrorCode::HistoryGap, "trigger Event history is missing"));
                    }
                }
                TriggerSlotSource::CompactedEvent => {
                    let floor = retention::coverage_pruned_through(tx)?;
                    if checkpoint.cursor < floor {
                        return Err(Error::new(ErrorCode::HistoryGap, "trigger Event history is missing"));
                    }
                }
            }
            let changed = tx
                .execute(
                    "UPDATE trigger_checkpoints SET
                         cursor=CASE WHEN ?5 IS NULL THEN ?4 ELSE cursor END,
                         pending_id=?5,
                         pending_revision=CASE WHEN ?5 IS NOT NULL THEN ?2 END,
                         pending_cursor=CASE WHEN ?5 IS NOT NULL THEN ?4 END,
                         pending_event_seq=CASE WHEN ?5 IS NOT NULL AND ?6 THEN ?4 END
                     WHERE trigger_id=?1 AND revision=?2 AND cursor=?3 AND cursor < ?4
                       AND pending_id IS NULL AND enabled=1 AND retired=0 AND disabled_reason IS NULL",
                    params![checkpoint.trigger_id, checkpoint.revision, checkpoint.cursor, cursor,
                            pending.as_ref().map(|firing| firing.id.as_str()),
                            matches!(source, TriggerSlotSource::Event)],
                )
                .map_err(sql_error!())?;
            Ok(pending.filter(|_| changed == 1))
        })
    }

    pub fn settle_trigger(
        &mut self,
        trigger_id: &str,
        firing: &TriggerFiringView,
        settlement: TriggerSettlement,
        now: i64,
    ) -> Result<()> {
        self.write_trigger_checkpoint(|tx| {
            let active: Option<bool> = tx
                .query_row(
                    "SELECT revision=pending_revision AND enabled=1 AND retired=0 AND disabled_reason IS NULL
                     FROM trigger_checkpoints WHERE trigger_id=?1 AND pending_id=?2",
                    params![trigger_id, firing.id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some(active) = active else { return Ok(()) };
            match settlement {
                TriggerSettlement::Superseded if active => {
                    return Err(Error::new(ErrorCode::SourceIntegrity, "current trigger was reported superseded"));
                }
                TriggerSettlement::SourceGap if active => {
                    return hold_tx(tx, trigger_id, firing.revision, ErrorCode::HistoryGap, now);
                }
                TriggerSettlement::SourceGap => {}
                TriggerSettlement::Refused(code) if active => {
                    hold_tx(tx, trigger_id, firing.revision, code, now)?;
                }
                _ => {}
            }
            clear_pending_tx(tx, trigger_id, firing)
        })
    }

    pub fn hold_trigger_event_gap(
        &mut self,
        checkpoint: &TriggerCheckpointView,
        now: i64,
    ) -> Result<()> {
        self.write_trigger_checkpoint(|tx| {
            hold_tx(
                tx,
                &checkpoint.trigger_id,
                checkpoint.revision,
                ErrorCode::HistoryGap,
                now,
            )
        })
    }

    fn write_trigger_checkpoint<T>(
        &mut self,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let value = apply(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(value)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn clear_pending_tx(
    tx: &Transaction<'_>,
    trigger_id: &str,
    firing: &TriggerFiringView,
) -> Result<()> {
    tx.execute(
        "DELETE FROM trigger_checkpoints WHERE trigger_id=?1 AND pending_id=?2 AND retired=1",
        params![trigger_id, firing.id],
    )
    .map_err(sql_error!())?;
    tx.execute(
        "UPDATE trigger_checkpoints SET cursor=CASE WHEN revision=pending_revision
             THEN pending_cursor ELSE cursor END, pending_id=NULL, pending_revision=NULL,
             pending_cursor=NULL, pending_event_seq=NULL
         WHERE trigger_id=?1 AND pending_id=?2",
        params![trigger_id, firing.id],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn hold_tx(
    tx: &Transaction<'_>,
    trigger_id: &str,
    rev: i64,
    code: ErrorCode,
    now: i64,
) -> Result<()> {
    let changed = tx.execute(
        "UPDATE trigger_checkpoints SET disabled_reason=?3
         WHERE trigger_id=?1 AND revision=?2 AND enabled=1 AND retired=0 AND disabled_reason IS NULL",
        params![trigger_id, rev, code.as_str()],
    ).map_err(sql_error!())?;
    if changed == 1 {
        coordination::sync_owner_wait_tx(
            tx,
            &wait_subject(trigger_id),
            Some(&OwnerWait {
                reason: format!(
                    "Trigger {trigger_id} revision {rev} is held ({})",
                    code.as_str()
                ),
                next_step: "Swarm will resume scheduling after a new definition is accepted".into(),
                next_at_ms: None,
                owner_action: Some(
                    "Read triggers.get and use triggers.edit to accept a corrected revision".into(),
                ),
            }),
            now,
        )?;
    }
    Ok(())
}

fn wait_subject(trigger_id: &str) -> String {
    format!("trigger:{trigger_id}")
}

#[cfg(test)]
mod task_completion_cause_tests {
    use super::*;
    use eliot_core::api::{TaskMutationResponse, TaskStatus};

    #[test]
    fn completion_inherits_only_valid_direct_birth_without_changing_typed_replay() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE task_admissions(id TEXT PRIMARY KEY,principal TEXT,method TEXT,
                 digest BLOB,task_id TEXT,receipt TEXT,created_at INTEGER,gate_depends TEXT);
             CREATE TABLE tasks(id TEXT,parent TEXT,rev INTEGER,gen INTEGER,
                 terminal_seq INTEGER,terminal_kind TEXT,terminal_rev INTEGER,terminal_gen INTEGER);
             CREATE TABLE integration_steps(id TEXT,task_id TEXT,rev INTEGER,gen INTEGER);
             CREATE TABLE commands(id TEXT);
             CREATE TABLE writes(id TEXT);
             CREATE TABLE events(seq INTEGER PRIMARY KEY,ts INTEGER,kind TEXT,family TEXT,
                 agent TEXT,generation INTEGER,source TEXT,native_id TEXT,cursor TEXT,
                 payload_digest BLOB,data TEXT,subject TEXT,cause TEXT,task_id TEXT);",
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        let task = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let cause = core::EventCause {
            command_id: task.into(),
            rule: None,
            depth: 0,
            trigger_path: vec!["trigger-a".into(), "trigger-b".into()],
            remote_call: None,
        };
        let response = TaskMutationResponse {
            id: task.into(),
            task_id: task.into(),
            rev: 1,
            status: TaskStatus::Queued,
            held_reason: None,
            plan_ready: false,
            edit_disposition: None,
        };
        let mut receipt = json!(response);
        receipt["_trigger_origin"] = json!(cause);
        let digest = [7_u8];
        crate::tasks::insert_task_admission_tx(
            &tx,
            task,
            "trigger",
            "task.create",
            &digest,
            task,
            &receipt,
            1,
        )
        .unwrap();
        let replayed = crate::tasks::replay::<TaskMutationResponse>(
            &tx,
            task,
            "trigger",
            "task.create",
            &digest,
        )
        .unwrap();
        assert_eq!(replayed, Some(response));

        let mut completion_seqs = Vec::new();
        for (kind, data) in [
            (
                "task.done_submitted",
                json!({"task_id":task,"scope":{"task":task}}),
            ),
            ("task.done", json!({"scope":{"task":task}})),
            ("task.step_merged", json!({"task_id":task})),
        ] {
            let committed = insert_task_event(&tx, 3, kind, task, data).unwrap();
            assert_eq!(committed.cause.as_ref(), Some(&cause));
            completion_seqs.push(committed.seq);
            let path = event_trigger_path(&tx, committed.seq).unwrap();
            assert_eq!(path, cause.trigger_path);
            assert!(!can_follow(&path, "trigger-a"));
            assert!(can_follow(&path, "different-trigger"));
        }

        tx.commit().unwrap();
        let tx = db.transaction().unwrap();
        for seq in completion_seqs {
            assert_eq!(event_trigger_path(&tx, seq).unwrap(), cause.trigger_path);
        }

        tx.execute(
            "UPDATE task_admissions SET receipt=json_remove(receipt, '$._trigger_origin')",
            [],
        )
        .unwrap();
        let legacy = insert_task_event(&tx, 4, "task.done", task, json!({"task_id":task})).unwrap();
        assert!(legacy.cause.is_none());
        assert_eq!(
            event_trigger_path(&tx, legacy.seq).unwrap_err().code,
            ErrorCode::HistoryGap
        );

        receipt["_trigger_origin"]["command_id"] = json!("wrong-firing");
        tx.execute(
            "UPDATE task_admissions SET receipt=?1",
            [receipt.to_string()],
        )
        .unwrap();
        let malformed =
            insert_task_event(&tx, 5, "task.step_merged", task, json!({"task_id":task})).unwrap();
        assert!(malformed.cause.is_none());
        assert_eq!(
            event_trigger_path(&tx, malformed.seq).unwrap_err().code,
            ErrorCode::HistoryGap
        );

        let unrelated = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let ordinary =
            insert_task_event(&tx, 6, "task.done", unrelated, json!({"task_id":unrelated}))
                .unwrap();
        assert!(ordinary.cause.is_none());
        assert!(event_trigger_path(&tx, ordinary.seq).unwrap().is_empty());
        let ambiguous = insert_daemon_event(
            &tx,
            7,
            "task.done",
            "task",
            None,
            None,
            json!({"task_id":task,"scope":{"task":unrelated}}),
        )
        .unwrap();
        assert_eq!(
            event_trigger_path(&tx, ambiguous.seq).unwrap_err().code,
            ErrorCode::HistoryGap
        );
    }
}

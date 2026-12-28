use super::owner_inbox::OwnerInboxItemSink;
use super::{
    Error, Result, Store, TransactionBehavior, canonical, command_binding, commit_transaction,
    decode_json, encode_json, insert_write_tx, validate_external_call_id, validate_id_age,
    write_binding,
};
use eliot_core::ErrorCode;
use eliot_core::GitPathStatus;
use eliot_core::api::{
    CommandWithoutDispatcherStatus, OwnerAction, OwnerDecideRequest, OwnerInboxItem,
    OwnerInboxItemRef, OwnerInboxKind, SwarmLiveness, UnreadableTaskWait,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    time::Duration,
};

const METHOD: &str = "owner.decide";
pub(crate) const BATCH_METHOD: &str = "owner.decide.bulk";

/// Only a new receipt creates work. Replaying a completed batch cannot reopen it.
pub(crate) fn enqueue_batch_tx(tx: &rusqlite::Transaction<'_>, id: &str) -> Result<()> {
    db!(tx.execute("INSERT INTO owner_decision_batches(id) VALUES (?1)", [id]));
    Ok(())
}

#[derive(Deserialize)]
struct BatchBinding {
    decisions: Vec<OwnerDecideRequest>,
}

fn batch_decisions(value: Value) -> Result<Vec<OwnerDecideRequest>> {
    // A stored decision whose kind this binary no longer knows was bound
    // by an older daemon and may not have been dispatched yet. Dropping
    // it would report an empty batch outcome and retire the batch, so
    // fail recoverably instead: the batch stays bound (boot recovery
    // logs `daemon.owner_batch_recovery_failed` and moves on to later
    // batches) until a binary that knows the kind replays it.
    if let Some(decisions) = value.get("decisions").and_then(Value::as_array) {
        let retired = decisions.iter().any(|decision| {
            decision
                .get("item")
                .and_then(|item| item.get("kind"))
                .and_then(Value::as_str)
                .is_some_and(|kind| {
                    !OwnerInboxKind::ALL
                        .iter()
                        .any(|known| known.as_str() == kind)
                })
        });
        if retired {
            return Err(Error::new(
                ErrorCode::Corrupt,
                "stored owner decision batch contains a retired inbox kind",
            ));
        }
    }
    serde_json::from_value::<BatchBinding>(value)
        .map(|binding| binding.decisions)
        .map_err(|_| Error::new(ErrorCode::Corrupt, "invalid stored owner decision batch"))
}

/// The existing writes table binds the decision ID and its exact inner
/// mutation ID. An admitted command replays through its own ordinary receipt.
#[derive(Serialize, Deserialize)]
pub enum OwnerDecisionAdmission {
    Snoozed,
    Acknowledged { delivery_id: String },
    Action { id: String, action: OwnerAction },
}

pub type StuckStates = HashMap<String, StuckState>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StuckState {
    pub reason: String,
    due_at: Option<i64>,
}

impl StuckState {
    fn due_at(item: &OwnerInboxItem, now: i64) -> Option<i64> {
        // An overdue timer or assignment can advance to a different
        // occurrence between samples without changing the reason.
        (item.subject.starts_with("timer:") || item.subject.starts_with("assignment:"))
            .then(|| now.saturating_sub(item.age_ms))
    }
}

pub struct OwnerInboxSweep {
    pub candidates: StuckStates,
    pub retired_snoozes: Vec<OwnerInboxItemRef>,
}

pub struct OwnerProjection {
    pub items: Vec<OwnerInboxItem>,
    pub owner_inbox: BTreeMap<OwnerInboxKind, usize>,
    pub waiting_over_24h: usize,
    pub liveness: SwarmLiveness,
    pub command_without_dispatcher: CommandWithoutDispatcherStatus,
    pub tasks_without_progress: usize,
    pub unreadable_task_waits: Vec<UnreadableTaskWait>,
}

pub struct OwnerInboxPage {
    pub after: Option<String>,
    pub aged_only: bool,
    pub limit: usize,
}

struct OwnerProjectionSink<'s, 'c> {
    now: i64,
    confirmed: &'c StuckStates,
    snoozed: HashSet<(OwnerInboxKind, &'s str, &'s str)>,
    page: Option<OwnerInboxPage>,
    items: Vec<OwnerInboxItem>,
    page_groups: HashMap<String, OwnerInboxItem>,
    counted_groups: HashSet<String>,
    owner_inbox: BTreeMap<OwnerInboxKind, usize>,
    waiting_over_24h: usize,
    unreportable_stuck: usize,
    unreportable_reasons: HashMap<String, usize>,
    command_without_dispatcher_count: usize,
    oldest_command_without_dispatcher: Option<(i64, String)>,
    stalled_tasks: HashSet<String>,
    unreadable_task_waits: Vec<UnreadableTaskWait>,
}

impl OwnerProjectionSink<'_, '_> {
    fn push_page_item(&mut self, item: OwnerInboxItem) {
        let Some(page) = &self.page else {
            return;
        };
        if let Some(after) = &page.after
            && item.page_cursor() <= *after
        {
            return;
        }
        let index = self
            .items
            .partition_point(|existing| existing.page_key() < item.page_key());
        if index > page.limit {
            return;
        }
        if self.items.len() > page.limit {
            self.items.pop();
        }
        self.items.insert(index, item);
    }

    fn collect_page_item(&mut self, mut item: OwnerInboxItem) {
        let Some(page) = &self.page else { return };
        if page.aged_only && !item.waiting_over_24h() {
            return;
        }
        let Some(group) = &item.group else {
            self.push_page_item(item);
            return;
        };
        match self.page_groups.entry(group.id.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(item);
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                let affected = current.group.as_ref().map_or(1, |group| group.affected) + 1;
                if item.age_ms > current.age_ms
                    || (item.age_ms == current.age_ms && item.subject < current.subject)
                {
                    std::mem::swap(current, &mut item);
                }
                if let Some(group) = &mut current.group {
                    group.affected = affected;
                }
            }
        }
    }
}

fn count_inbox_item(
    counts: &mut BTreeMap<OwnerInboxKind, usize>,
    groups: &mut HashSet<String>,
    item: &OwnerInboxItem,
) {
    if item
        .group
        .as_ref()
        .is_none_or(|group| groups.insert(group.id.clone()))
    {
        *counts.entry(item.kind).or_default() += 1;
    }
}

fn is_snoozed(item: &OwnerInboxItem, snoozed: &HashSet<(OwnerInboxKind, &str, &str)>) -> bool {
    !item.has_unknown_outcome()
        && snoozed.contains(&(item.kind, item.subject.as_str(), item.revision.as_str()))
}

impl OwnerInboxItemSink for OwnerProjectionSink<'_, '_> {
    fn push(&mut self, item: OwnerInboxItem) {
        self.record(item, None);
    }

    fn push_task_stall(&mut self, item: OwnerInboxItem, task_id: String) {
        self.record(item, Some(task_id));
    }
}

impl OwnerProjectionSink<'_, '_> {
    fn record(&mut self, item: OwnerInboxItem, stalled_task: Option<String>) {
        if !is_reportable(&item, self.now, self.confirmed) {
            self.unreportable_stuck += 1;
            *self.unreportable_reasons.entry(item.reason).or_default() += 1;
            return;
        }

        self.waiting_over_24h += usize::from(item.waiting_over_24h());
        if item.kind == OwnerInboxKind::Stuck && item.reason == "command_without_dispatcher" {
            self.command_without_dispatcher_count += 1;
            // project() sorts by kind and subject before selecting the oldest;
            // retain that first subject when ages tie.
            if self
                .oldest_command_without_dispatcher
                .as_ref()
                .is_none_or(|(age, subject)| {
                    item.age_ms > *age || (item.age_ms == *age && item.subject < *subject)
                })
            {
                self.oldest_command_without_dispatcher = Some((item.age_ms, item.subject.clone()));
            }
        }

        if is_snoozed(&item, &self.snoozed) {
            return;
        }
        count_inbox_item(&mut self.owner_inbox, &mut self.counted_groups, &item);
        if let Some(task_id) = stalled_task {
            self.stalled_tasks.insert(task_id);
        }
        self.collect_unreadable_task_wait(&item);
        self.collect_page_item(item);
    }

    /// Name a broken Task route in `swarm status` without another read: a
    /// wait that could not be projected, a wait whose executor route is
    /// still unverified, a readable typed route failure
    /// (`blocked:route_missing`, `blocked:route_qualification`) for a
    /// retained executor whose route is gone, or a ready Task stopped by a
    /// Definition claim blocker. The blocker detail names the cause, so
    /// project binding, adoption and workflow-policy blockers show with
    /// their own detail too. Keyed on the failure reason, not just a gate
    /// reason. Independent of page selection, so page=None status reads see
    /// the same entries as the paged inbox.
    fn collect_unreadable_task_wait(&mut self, item: &OwnerInboxItem) {
        if item.kind != OwnerInboxKind::TaskWait {
            return;
        }
        let Some(wait) = item.owner_wait() else {
            return;
        };
        let route_unverified = wait.owner_action.is_none()
            && item.detail.as_deref().is_some_and(|detail| {
                detail
                    .strip_prefix(super::owner_inbox::EXECUTOR_ROUTE_UNVERIFIED_DETAIL)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('\n'))
            });
        let definition_blocked = wait.reason == "task_claim_blocked_definition";
        let route_blocked =
            eliot_core::TaskRouteWait::from_reason(&wait.reason).is_some() || definition_blocked;
        if wait.reason != super::owner_inbox::UNREADABLE_TASK_WAIT_REASON
            && !route_unverified
            && !route_blocked
        {
            return;
        }
        let Some(task_id) = item.subject.strip_prefix("task:") else {
            return;
        };
        // The unverified-route wait keeps the ordinary gate reason
        // (`gate:claim`/`gate:replace_executor`); status must name the route
        // failure instead, which lives in the inbox detail.
        let reason = if route_unverified {
            super::owner_inbox::EXECUTOR_ROUTE_UNVERIFIED_DETAIL.to_owned()
        } else {
            wait.reason.clone()
        };
        // The Definition reason alone does not name the cause; the blocker
        // detail does. Carry it in front of the next step so status shows
        // the cause without another read.
        let next_step = match (definition_blocked, &item.detail) {
            (true, Some(detail)) if !detail.is_empty() => {
                format!("{detail} {}", wait.next_step)
            }
            _ => wait.next_step.clone(),
        };
        self.unreadable_task_waits.push(UnreadableTaskWait {
            task_id: task_id.to_owned(),
            reason,
            next_step,
        });
    }
}

struct OwnerInboxCountSink<'s, 'c> {
    counts: BTreeMap<OwnerInboxKind, usize>,
    groups: HashSet<String>,
    snoozed: HashSet<(OwnerInboxKind, &'s str, &'s str)>,
    confirmed: &'c StuckStates,
    now: i64,
}

impl OwnerInboxItemSink for OwnerInboxCountSink<'_, '_> {
    fn push(&mut self, item: OwnerInboxItem) {
        if !is_reportable(&item, self.now, self.confirmed) || is_snoozed(&item, &self.snoozed) {
            return;
        }
        count_inbox_item(&mut self.counts, &mut self.groups, &item);
    }
}

pub(crate) fn is_reportable(item: &OwnerInboxItem, now: i64, confirmed: &StuckStates) -> bool {
    item.kind != OwnerInboxKind::Stuck
        // A persisted interrupted fence already establishes the wait.
        || item.reason == super::owner_inbox::SWITCH_FENCE_NEEDS_OWNER
        // The startup probe-recovery attempt already establishes the wait for
        // a fenced unknown artifact; a second sample would delay the alert.
        || item.reason == super::owner_inbox::PROBE_RECOVERY_NEEDS_OWNER
        || item.reason == super::owner_inbox::RESTART_CAPACITY_NEEDS_OWNER
        // Capacity has already been checked by the journal that fenced the source.
        || item.reason == super::coordination::RUNTIME_JOURNAL_WAIT_REASON
        // A committed incident or custody wait needs no second liveness sample.
        || ((super::coordination::is_daemon_incident_subject(&item.subject)
            || item.subject.starts_with("scratch:")
            || item.subject.starts_with("handoff:agent:")
            || item.subject.starts_with("git-integration:")
            || item.subject.starts_with("disk-reserve:"))
            && item.envelope.is_some())
        || confirmed.get(&item.subject).is_some_and(|state| {
            state.reason == item.reason && state.due_at == StuckState::due_at(item, now)
        })
}

fn inbox_snoozes(connection: &Connection) -> Result<Vec<OwnerInboxItemRef>> {
    let mut statement = connection
        .prepare_cached("SELECT kind, subject, revision FROM owner_inbox_snoozes")
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    let rows = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    // Snoozes for retired inbox kinds stay in the table (a rollback still
    // reads them) but can never match a projected item, so skip them here
    // instead of failing every projection over a retired kind.
    Ok(rows
        .into_iter()
        .filter_map(|(kind, subject, revision)| {
            OwnerInboxKind::ALL
                .into_iter()
                .find(|value| value.as_str() == kind)
                .map(|kind| OwnerInboxItemRef {
                    kind,
                    subject,
                    revision,
                })
        })
        .collect())
}

fn read_inbox_snapshot<T>(path: &Path, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    #[cfg(windows)]
    let path = &eliot_core::verbatim_path(path);
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(sql_error!())?;
    connection
        .busy_timeout(Duration::from_secs(1))
        .map_err(sql_error!())?;
    crate::settings::prepare_routing_reader(&connection, path)?;
    // Readers share the pooled-reader contract: durable custody only, no
    // writer-local cache-workspace tokens. Register the same empty busy
    // function Store::open_read_only installs, or the liveness projection
    // fails with `no such function` when handoff resume refusal reaches
    // require_workspace_unreserved (workspace/preparation.rs) through
    // project_supervisor_waits.
    let _cache_workspace = super::cleanup::cache_workspace_slot(&connection)?;
    let tx = connection.unchecked_transaction().map_err(sql_error!())?;
    read(&tx)
}

impl Store {
    /// Return the retained rows closing the existing SEND outcome gate for a
    /// queued send, for read-only diagnosis and Owner projections.
    pub fn queued_send_gate_blockers(
        &self,
        command_id: &str,
    ) -> Result<Vec<super::SendOutcomeGateBlocker>> {
        super::queued_send_gate_blockers(&self.connection, command_id)
    }

    /// Check that a sampled reason still names the current command before mailing its issuer.
    pub fn command_still_stuck(&self, subject: &str, reason: &str, now: i64) -> Result<bool> {
        Ok(
            super::owner_inbox::project_item(
                &self.connection,
                OwnerInboxKind::Stuck,
                subject,
                now,
            )?
            .is_some_and(|item| item.reason == reason),
        )
    }

    /// Liveness, backlog age and command-without-dispatcher counts include snoozed items.
    /// The Goal count reflects the visible inbox items.
    pub fn read_owner_projection(
        path: &Path,
        now: i64,
        confirmed: &StuckStates,
        page: Option<OwnerInboxPage>,
    ) -> Result<OwnerProjection> {
        read_inbox_snapshot(path, |connection| {
            Self::owner_projection(connection, now, confirmed, page)
        })
    }

    /// Read the Owner view inside the caller's read-only snapshot.
    pub fn owner_projection_from_snapshot(
        &self,
        now: i64,
        confirmed: &StuckStates,
        page: Option<OwnerInboxPage>,
    ) -> Result<OwnerProjection> {
        Self::owner_projection(&self.connection, now, confirmed, page)
    }

    fn owner_projection(
        connection: &Connection,
        now: i64,
        confirmed: &StuckStates,
        page: Option<OwnerInboxPage>,
    ) -> Result<OwnerProjection> {
        let snoozes = inbox_snoozes(connection)?;
        let snoozed = snoozes
            .iter()
            .map(|r| (r.kind, r.subject.as_str(), r.revision.as_str()))
            .collect();
        let mut sink = OwnerProjectionSink {
            now,
            confirmed,
            snoozed,
            page,
            items: Vec::new(),
            page_groups: HashMap::new(),
            counted_groups: HashSet::new(),
            owner_inbox: OwnerInboxKind::ALL
                .into_iter()
                .map(|kind| (kind, 0))
                .collect(),
            waiting_over_24h: 0,
            unreportable_stuck: 0,
            unreportable_reasons: HashMap::new(),
            command_without_dispatcher_count: 0,
            oldest_command_without_dispatcher: None,
            stalled_tasks: HashSet::new(),
            unreadable_task_waits: Vec::new(),
        };
        let mut liveness = super::owner_inbox::project_into(connection, now, &mut sink)?;
        for item in std::mem::take(&mut sink.page_groups).into_values() {
            sink.push_page_item(item);
        }
        liveness.stuck = liveness.stuck.saturating_sub(sink.unreportable_stuck);
        for (reason, count) in &sink.unreportable_reasons {
            if let Some(current) = liveness.reasons.get_mut(reason) {
                *current = current.saturating_sub(*count);
            }
        }
        liveness.reasons.retain(|_, count| *count > 0);
        let command_without_dispatcher = match sink.oldest_command_without_dispatcher {
            Some((age_ms, subject)) => {
                let id = subject
                    .strip_prefix("command:")
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Corrupt, "invalid command liveness subject")
                    })?;
                CommandWithoutDispatcherStatus {
                    count: sink.command_without_dispatcher_count,
                    oldest_id: Some(id.to_owned()),
                    oldest_age_ms: Some(age_ms),
                }
            }
            None => CommandWithoutDispatcherStatus::default(),
        };
        Ok(OwnerProjection {
            items: sink.items,
            owner_inbox: sink.owner_inbox,
            waiting_over_24h: sink.waiting_over_24h,
            liveness,
            command_without_dispatcher,
            tasks_without_progress: sink.stalled_tasks.len(),
            unreadable_task_waits: sink.unreadable_task_waits,
        })
    }

    /// Count the same visible, unsnoozed inbox projection inside the caller's
    /// read-only snapshot. Pooled sidebar polls reuse the warm reader
    /// connection instead of opening a fresh one per call; the projection,
    /// confirmation and snooze rules are unchanged.
    pub fn owner_inbox_counts_from_snapshot(
        &self,
        now: i64,
        confirmed: &StuckStates,
    ) -> Result<BTreeMap<OwnerInboxKind, usize>> {
        Self::owner_inbox_counts(&self.connection, now, confirmed)
    }

    fn owner_inbox_counts(
        connection: &Connection,
        now: i64,
        confirmed: &StuckStates,
    ) -> Result<BTreeMap<OwnerInboxKind, usize>> {
        let snoozes = inbox_snoozes(connection)?;
        let snoozed = snoozes
            .iter()
            .map(|row| (row.kind, row.subject.as_str(), row.revision.as_str()))
            .collect();
        let mut sink = OwnerInboxCountSink {
            counts: OwnerInboxKind::ALL
                .into_iter()
                .map(|kind| (kind, 0))
                .collect(),
            groups: HashSet::new(),
            snoozed,
            confirmed,
            now,
        };
        super::owner_inbox::project_into(connection, now, &mut sink)?;
        Ok(sink.counts)
    }

    pub fn read_owner_inbox_sweep(path: &Path, now: i64) -> Result<OwnerInboxSweep> {
        read_inbox_snapshot(path, |connection| {
            let (items, _) = super::owner_inbox::project(connection, now)?;
            let subjects = items
                .iter()
                .map(|item| (item.kind, item.subject.as_str()))
                .collect::<HashSet<_>>();
            let mut retired_snoozes = Vec::new();
            for row in inbox_snoozes(connection)? {
                if !subjects.contains(&(row.kind, row.subject.as_str())) {
                    retired_snoozes.push(row);
                    if retired_snoozes.len() == 64 {
                        break;
                    }
                }
            }
            let candidates = items
                .iter()
                .filter(|item| {
                    item.kind == OwnerInboxKind::Stuck
                        // A fenced probe artifact is already reportable from the
                        // startup recovery attempt; a second liveness sample only
                        // duplicates the daemon log line.
                        && item.reason != super::owner_inbox::PROBE_RECOVERY_NEEDS_OWNER
                        && item.reason != super::owner_inbox::RESTART_CAPACITY_NEEDS_OWNER
                        && item.reason != super::coordination::RUNTIME_JOURNAL_WAIT_REASON
                })
                .map(|item| {
                    (
                        item.subject.clone(),
                        StuckState {
                            reason: item.reason.clone(),
                            due_at: StuckState::due_at(item, now),
                        },
                    )
                })
                .collect();
            Ok(OwnerInboxSweep {
                candidates,
                retired_snoozes,
            })
        })
    }

    pub fn prune_owner_inbox_snoozes(
        &mut self,
        rows: &[OwnerInboxItemRef],
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            for row in rows {
                if super::owner_inbox::project_item(&tx, row.kind, &row.subject, now)?.is_none() {
                    tx.execute(
                        "DELETE FROM owner_inbox_snoozes WHERE kind=?1 AND subject=?2 AND revision=?3",
                        params![row.kind.as_str(), row.subject, row.revision],
                    ).map_err(sql_error!())?;
                }
            }
            commit_transaction(tx, &self.write_faulted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn admit_owner_decision(
        &mut self,
        request: &OwnerDecideRequest,
        action_id: String,
        now: i64,
        confirmed: &StuckStates,
    ) -> Result<OwnerDecisionAdmission> {
        self.ensure_writer_healthy()?;
        let result = self.admit_owner_decision_inner(request, action_id, now, confirmed);
        self.fault_on_persistence_error(&result);
        result
    }

    fn admit_owner_decision_inner(
        &mut self,
        request: &OwnerDecideRequest,
        action_id: String,
        now: i64,
        confirmed: &StuckStates,
    ) -> Result<OwnerDecisionAdmission> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let digest = canonical::digest_serializable(request)?;
        if let Some(admission) = retained_decision(&tx, request, &digest)? {
            return Ok(admission);
        }
        if command_binding(&tx, &request.id)?.is_some() {
            return Err(decision_id_conflict());
        }
        validate_id_age(&request.id, now)?;
        let item = current_item(&tx, &request.item, now)?;
        if !is_reportable(&item, now, confirmed) {
            return Err(stale_item());
        }
        let admission = if request.choice == "acknowledge" {
            if request.args.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Envelope acknowledgement accepts no arguments",
                ));
            }
            let envelope = item.envelope.ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "This item has no open Owner Envelope")
            })?;
            super::coordination::acknowledge_owner_wait_tx(&tx, &envelope, now)?;
            OwnerDecisionAdmission::Acknowledged {
                delivery_id: envelope.id,
            }
        } else if request.choice == "snooze" {
            if request.args.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "snooze accepts no arguments",
                ));
            }
            if item.has_unknown_outcome() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "an unknown outcome remains visible until resolved",
                ));
            }
            tx.execute(
                "INSERT INTO owner_inbox_snoozes(kind, subject, revision) VALUES (?1, ?2, ?3)
                 ON CONFLICT(kind, subject) DO UPDATE SET revision = excluded.revision",
                params![item.kind.as_str(), item.subject, item.revision],
            )
            .map_err(sql_error!())?;
            OwnerDecisionAdmission::Snoozed
        } else {
            let mut action = if request.choice == "recommended" {
                item.recommended
            } else {
                item.choices
                    .into_iter()
                    .find(|action| action.choice == request.choice)
            }
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "choice is unavailable for this item"))?;
            complete_action(
                &mut action,
                request.args.as_ref().and_then(Value::as_object),
            )?;
            OwnerDecisionAdmission::Action {
                id: action_id,
                action,
            }
        };
        let result = encode_json(&admission)?;
        if result.len() > super::MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "owner choice exceeds 64 KiB",
            ));
        }
        let effect_id = match &admission {
            OwnerDecisionAdmission::Action { id, .. } => id,
            OwnerDecisionAdmission::Snoozed | OwnerDecisionAdmission::Acknowledged { .. } => {
                &request.id
            }
        };
        let effect = super::WriteEffect {
            id: &request.id,
            effect_id,
            settled_at: Some(now),
        };
        super::insert_effect_write_tx(&tx, effect, "owner", METHOD, &digest, &result, now)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(admission)
    }

    /// The caller holds the daemon writer through the original mutation's
    /// admission. Before any effect, the same item must still be current.
    pub fn check_owner_decision(
        &self,
        item: &OwnerInboxItemRef,
        action_id: &str,
        now: i64,
    ) -> Result<()> {
        if command_binding(&self.connection, action_id)?.is_some()
            || write_binding(&self.connection, action_id)?.is_some()
            || self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE id=?1 AND principal='owner')",
                [action_id], |row| row.get(0),
            ).map_err(sql_error!())?
        {
            // The original mutation validates the retained ID's method and
            // payload before replaying the result.
            return Ok(());
        }
        current_item(&self.connection, item, now).map(|_| ())
    }

    pub fn owner_task_action_receipt(
        &self,
        id: &str,
        action: &OwnerAction,
    ) -> Result<Option<Value>> {
        self.ensure_committed_reads()?;
        super::tasks::owner_task_receipt(&self.connection, id, action)
    }

    /// Bind before dispatch, including on a full retry that never reached us.
    /// The original wire payload remains the digest input for recommended refs.
    pub fn bind_owner_decision_batch(
        &mut self,
        id: &str,
        payload: &Value,
        decisions: &[OwnerDecideRequest],
        now: i64,
    ) -> Result<Vec<OwnerDecideRequest>> {
        let binding = json!({"decisions":decisions});
        let write = self.record_write(id, "owner", BATCH_METHOD, payload, &binding, now)?;
        batch_decisions(write.result)
    }

    pub fn owner_decision_batch(&self, id: &str, now: i64) -> Result<Vec<OwnerDecideRequest>> {
        self.ensure_committed_reads()?;
        let Some((principal, method, _, result)) = write_binding(&self.connection, id)? else {
            validate_external_call_id(&self.connection, id, now)?;
            return Err(Error::new(
                ErrorCode::NotFound,
                "owner decision batch not found",
            ));
        };
        if principal != "owner" || method != BATCH_METHOD {
            return Err(decision_id_conflict());
        }
        batch_decisions(decode_json(&result)?)
    }

    pub fn next_owner_batch(&self, after: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT id FROM owner_decision_batches WHERE id>?1 ORDER BY id LIMIT 1",
                [after],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn retire_owner_batch(&mut self, id: &str) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = self
            .connection
            .execute("DELETE FROM owner_decision_batches WHERE id=?1", [id])
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        result.map(|_| ())
    }

    /// Follow retained authority before checking age. None permits an automatic
    /// same-ID retry through normal admission, never an inference of failure.
    pub fn read_owner_decision(
        &self,
        request: &OwnerDecideRequest,
        now: i64,
    ) -> Result<Option<Value>> {
        self.ensure_committed_reads()?;
        let digest = canonical::digest_serializable(request)?;
        let Some(admission) = retained_decision(&self.connection, request, &digest)? else {
            validate_id_age(&request.id, now)?;
            return Ok(None);
        };
        match admission {
            OwnerDecisionAdmission::Snoozed => Ok(Some(json!({"snoozed":true,"result":null}))),
            OwnerDecisionAdmission::Acknowledged { delivery_id } => Ok(Some(json!({
                "snoozed":false, "result":{"acknowledged":delivery_id},
            }))),
            OwnerDecisionAdmission::Action { id, action } => {
                let receipt =
                    if action.method.starts_with("task.") {
                        self.ensure_task_control_receipt_durable(&id)?;
                        self.owner_task_action_receipt(&id, &action)?
                    } else if action.method == "command.submit" {
                        self.get_command(&id)?.map(|command| json!({
                        "command_id":id, "state":command.state, "agent":null,
                        "generation":command.generation, "outcome":null, "linked_command":null,
                    }))
                    } else if let Some((principal, method, _, raw)) =
                        write_binding(&self.connection, &id)?
                    {
                        if principal != "owner" || method != action.method {
                            return Err(decision_id_conflict());
                        }
                        Some(decode_json(&raw)?)
                    } else {
                        None
                    };
                if receipt.is_none() {
                    // The outer choice can predate its inner admission. Follow
                    // the same fence as the action that would accept that ID.
                    if action.method == "command.submit" {
                        validate_external_call_id(&self.connection, &id, now)?;
                    } else if action.method == "auth.login" {
                        // Native sign-in has no replay key. Observe the harness
                        // in the bound action (the subject can be a Hold).
                        let harness = action.args["harness"].as_str().ok_or_else(|| {
                            Error::new(ErrorCode::Corrupt, "missing sign-in harness")
                        })?;
                        let state: Option<String> = self
                            .connection
                            .query_row(
                                "SELECT CASE WHEN resolved THEN 'signed_in' ELSE phase END
                             FROM harness_auth WHERE harness=?1",
                                [harness],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(sql_error!())?;
                        return Ok(Some(json!({"snoozed":false, "result":{
                            "auth_state":state.as_deref().unwrap_or("unavailable")
                        }})));
                    } else {
                        validate_id_age(&id, now)?;
                    }
                }
                Ok(receipt.map(|result| json!({"snoozed":false,"result":result})))
            }
        }
    }
}

fn retained_decision(
    connection: &Connection,
    request: &OwnerDecideRequest,
    digest: &[u8],
) -> Result<Option<OwnerDecisionAdmission>> {
    let Some((principal, method, stored_digest, result)) = write_binding(connection, &request.id)?
    else {
        return Ok(None);
    };
    if principal != "owner" || method != METHOD || stored_digest != digest {
        return Err(decision_id_conflict());
    }
    serde_json::from_value(decode_json(&result)?)
        .map(Some)
        .map_err(|_| Error::new(ErrorCode::Internal, "stored owner decision is invalid"))
}

fn current_item(
    connection: &Connection,
    item: &OwnerInboxItemRef,
    now: i64,
) -> Result<OwnerInboxItem> {
    let snooze: Option<String> = connection
        .query_row(
            "SELECT revision FROM owner_inbox_snoozes WHERE kind = ?1 AND subject = ?2",
            params![item.kind.as_str(), item.subject],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    if snooze.as_ref() != Some(&item.revision)
        && let Some(current) =
            super::owner_inbox::project_item(connection, item.kind, &item.subject, now)?
        && current.matches(item)
    {
        return Ok(current);
    }
    Err(stale_item())
}

fn stale_item() -> Error {
    Error::new(
        ErrorCode::StaleItem,
        "owner inbox item changed; read the inbox again",
    )
}

fn decision_id_conflict() -> Error {
    Error::new(
        ErrorCode::IdConflict,
        "decision id is already bound to another mutation",
    )
}

fn complete_action(action: &mut OwnerAction, supplied: Option<&Map<String, Value>>) -> Result<()> {
    let approval = action.method == "command.submit"
        && matches!(action.args["verb"].as_str(), Some("approve" | "deny"));
    let (target, supplied, permitted): (&mut Value, Option<&Map<String, Value>>, &[&str]) =
        match action.method.as_str() {
            "command.resolve" | "turn.resolve" => (&mut action.args, supplied, &["reason"]),
            "task.gate.decide" => (&mut action.args, supplied, &["reject"]),
            "task.cancel" => (&mut action.args, supplied, &["reason"]),
            "task.edit" => (&mut action.args, supplied, &["goal"]),
            "workspace.verify_work_commit" => {
                (&mut action.args, supplied, &["retained_ref", "commit"])
            }
            "provider.clear_hold" => (&mut action.args, supplied, &["corrective_evidence"]),
            "artifact.reconcile" => (&mut action.args, supplied, &["release_custody"]),
            "command.submit" if approval || action.args["verb"] == "answer" => {
                let supplied = match supplied {
                    Some(args) if args.contains_key("args") && args.len() == 1 => Some(
                        args.get("args")
                            .and_then(Value::as_object)
                            .ok_or_else(invalid_args)?,
                    ),
                    other => other,
                };
                let fields: &[&str] = if approval {
                    &["choice_id", "feedback"]
                } else {
                    &["answers"]
                };
                (&mut action.args["args"], supplied, fields)
            }
            _ => (&mut action.args, supplied, &[]),
        };
    if let Some(supplied) = supplied {
        for (key, value) in supplied {
            if !permitted.contains(&key.as_str())
                || !target.get(key).is_some_and(Value::is_null)
                || value.is_null()
            {
                return Err(invalid_args());
            }
            target[key] = value.clone();
        }
    }
    if approval {
        eliot_core::requests::ApprovalArgs::parse(target)?;
    } else if permitted
        .iter()
        .any(|key| target.get(key).is_some_and(Value::is_null))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "choice requires arguments shown in the inbox",
        ));
    }
    Ok(())
}

fn invalid_args() -> Error {
    Error::new(
        ErrorCode::Invalid,
        "decision arguments may only fill the choice's input fields",
    )
}

// Work-in-Git proof, extracted from the retired work_not_in_git donor.
const WORK_COMMIT_METHOD: &str = "workspace.verify_work_commit";

#[derive(Deserialize, Serialize)]
pub struct WorkCommitRequest {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub observation_seq: i64,
    pub retained_ref: String,
    pub commit: String,
}

#[derive(Serialize)]
pub struct WorkCommitProof {
    pub observation_seq: i64,
    pub head: String,
    pub dirty_digest: String,
    pub retained_ref: String,
    pub ref_tip: String,
    pub commit: String,
}

pub struct MissingWork {
    pub repo: String,
    pub common_dir: String,
    pub head: String,
    pub dirty: Vec<GitPathStatus>,
    pub digest: String,
}

impl Store {
    pub fn work_commit_receipt(&self, request: &WorkCommitRequest) -> Result<Option<Value>> {
        work_commit_receipt(&self.connection, request)
    }

    pub fn missing_work(
        &self,
        request: &WorkCommitRequest,
        item: &OwnerInboxItemRef,
        now: i64,
    ) -> Result<MissingWork> {
        missing_work(&self.connection, request, item, now)
    }

    pub fn settle_work_commit(
        &mut self,
        request: &WorkCommitRequest,
        item: &OwnerInboxItemRef,
        proof: &WorkCommitProof,
        now: i64,
    ) -> Result<Value> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(receipt) = work_commit_receipt(&tx, request)? {
                return Ok(receipt);
            }
            if command_binding(&tx, &request.id)?.is_some() {
                return Err(decision_id_conflict());
            }
            validate_id_age(&request.id, now)?;
            let observed = missing_work(&tx, request, item, now)?;
            if observed.digest != proof.dirty_digest
                || observed.head != proof.head
                || request.observation_seq != proof.observation_seq
                || request.commit != proof.commit
                || request.retained_ref != proof.retained_ref
            {
                return Err(stale_item());
            }
            let result = serde_json::to_value(proof).map_err(|_| {
                Error::new(ErrorCode::Internal, "could not encode work commit proof")
            })?;
            super::workspace::record_work_commit_outcome_tx(
                &tx,
                eliot_core::parse_agent_id(&request.agent)?,
                request.generation,
                &result.to_string(),
            )?;
            insert_write_tx(
                &tx,
                &request.id,
                "owner",
                WORK_COMMIT_METHOD,
                &canonical::digest(&json!(request))?,
                &result.to_string(),
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(result)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn work_commit_receipt(db: &Connection, request: &WorkCommitRequest) -> Result<Option<Value>> {
    let Some((principal, method, digest, result)) = write_binding(db, &request.id)? else {
        return Ok(None);
    };
    if principal != "owner"
        || method != WORK_COMMIT_METHOD
        || digest != canonical::digest(&json!(request))?
    {
        return Err(decision_id_conflict());
    }
    Ok(Some(decode_json(&result)?))
}

fn missing_work(
    db: &Connection,
    request: &WorkCommitRequest,
    item: &OwnerInboxItemRef,
    now: i64,
) -> Result<MissingWork> {
    if item.kind != OwnerInboxKind::WorkNotInGit
        || item.subject != format!("{}:g{}:worktree", request.agent, request.generation)
    {
        return Err(stale_item());
    }
    let current = current_item(db, item, now)?;
    if !current.choices.iter().any(|action| {
        action.method == WORK_COMMIT_METHOD
            && action.args["observation_seq"].as_i64() == Some(request.observation_seq)
    }) {
        return Err(stale_item());
    }
    let agent = eliot_core::parse_agent_id(&request.agent)?;
    let (repo, common_dir, workspace, outcome): (String, String, String, String) = db
        .query_row(
            "SELECT repo_path, repo_common_dir, worktree_path, outcome
             FROM workspaces WHERE agent = ?1 AND target_generation = ?2",
            params![agent, request.generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(sql_error!())?;
    let observed = super::owner_inbox::recorded_missing_work(
        db,
        agent,
        request.generation,
        &workspace,
        &decode_json(&outcome)?,
    )?
    .ok_or_else(stale_item)?;
    Ok(MissingWork {
        repo,
        common_dir,
        head: observed.head,
        dirty: observed.dirty,
        digest: observed.digest.ok_or_else(stale_item)?,
    })
}

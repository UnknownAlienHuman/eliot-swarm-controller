//! Bounded physical retention through the Store writer (docs/spec/core.md#retention).
//! Deletion is silent. Event gaps and filtered replay coverage are recorded
//! in the same transaction as removal.

use super::*;
use eliot_core::ErrorCode;

pub(super) fn advance_rule_history_for_deleted_agents_tx(
    tx: &Transaction<'_>,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE rule_history_coverage SET pruned_through=MAX(pruned_through,COALESCE((SELECT MAX(seq) FROM events WHERE agent IN (SELECT id FROM deleted_agents)),0)) WHERE singleton=1",[])
}

const MS_PER_SECOND: i64 = 1_000;
const MS_PER_DAY: i64 = 24 * 60 * 60 * MS_PER_SECOND;
const EXTERNAL_CALL_RETENTION_MS: i64 = EXTERNAL_CALL_RETRY_WINDOW_MS + RETRY_CLOCK_SKEW_MS + 1;
/// Keep deletes small even when catching up after a long pause.
const RETENTION_EVENT_BATCH_ENTRIES: i64 = 32;
// Task readers use these immutable decision facts even after the general
// Event replay floor advances past them. Manager mutation Events bind
// delegated receipts to their originating identities for readback.
const EXPIRED_EVENTS: &str = "ts<=?1
AND NOT EXISTS (SELECT 1 FROM trigger_checkpoints WHERE pending_event_seq<=events.seq)
AND kind NOT IN (
    'task.stop','task.stop_confirmed','task.stop_unknown',
    'task.integration_stop_after_merge','task.integration_stop_applied',
    'task.verdict_recorded','task.verdict_gate','task.review_accepted','task.review_rejected',
    'task.plan_replayed',
    'task.gate_opened','task.gate_auto_approved','task.gate_approved','task.gate_rejected',
    'task.gate_superseded','task.budget_gate_opened','task.budget_gate_approved',
    'task.dependency_proposed','task.dependency_edit_rejected',
    'task.workspace_cleanup_approved','task.workspace_cleanup_rejected',
    'remote.mutation','task.manager_mutation'
)
AND NOT (kind='command.interrupt_acknowledged' AND EXISTS (
    SELECT 1 FROM commands WHERE id=json_extract(events.data,'$.command_id')
      AND state='dispatched'
))
AND NOT (native_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM source_state s
    WHERE s.agent=events.agent AND s.generation=events.generation
      AND s.source=events.source AND s.state='open'
      AND events.seq>=COALESCE(json_extract(s.last_batch_ack,'$.first_seq'),0)
))
AND NOT ((task_id IS NOT NULL OR kind GLOB 'task.*') AND EXISTS (
    SELECT 1 FROM tasks t WHERE (t.status NOT IN ('done','cancelled')
      OR (t.status='done' AND t.journal_oid IS NULL AND t.done_seq=events.seq
          AND events.kind='task.done_submitted' AND json_extract(t.result,'$.kind')='change'))
      AND t.id=COALESCE(events.task_id, json_extract(events.data,'$.scope.task'),
                        json_extract(events.data,'$.task_id'), json_extract(events.data,'$.start.task'))
))";
/// Process, command and write retention delete at most this many rows
/// of each kind per Store-lock acquisition. The daemon releases it between calls.
const RETENTION_BATCH_ENTRIES: i64 = 128;
/// Incremental auto-vacuum work is page-bounded for fairness with writers.
const INCREMENTAL_VACUUM_PAGES: i64 = 32;
/// Stream roots in index order. The plan holds any unfinished tree.
const PRUNE_COMMAND_CANDIDATES_FIRST: &str =
    "SELECT id, created_at FROM commands INDEXED BY commands_prune_roots
     WHERE parent_command IS NULL AND created_at <= ?1 ORDER BY created_at, id";
const PRUNE_COMMAND_CANDIDATES_AFTER: &str =
    "SELECT id, created_at FROM commands INDEXED BY commands_prune_roots
     WHERE parent_command IS NULL AND created_at <= ?1
       AND (created_at, id) > (?2, ?3) ORDER BY created_at, id";

/// SQLite storage facts exposed by the daemon retention status.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionSpaceStatus {
    /// SQLite PRAGMA auto_vacuum: 0=none, 1=full, 2=incremental.
    pub auto_vacuum_mode: i64,
    pub page_count: i64,
    pub freelist_pages: i64,
}

/// Result of an explicitly configured startup conversion for an existing DB.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreCompactionReport {
    pub converted: bool,
    pub pages_before: i64,
    pub pages_after: i64,
    pub freelist_pages: i64,
}

/// Outcome of one bounded maintenance pass, including SQLite space handling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub events_deleted: i64,
    pub pruned_through: i64,
    pub commands_deleted: i64,
    pub command_scan_more: bool,
    pub writes_deleted: i64,
    pub mail_deleted: i64,
    pub processes_deleted: i64,
    pub processes_examined: i64,
    pub process_scan_more: bool,
    pub pages_reclaimed: i64,
    pub freelist_pages: i64,
    pub auto_vacuum_mode: i64,
    pub wal_frames: i64,
    pub checkpointed_frames: i64,
    pub checkpoint_busy: bool,
}

impl RetentionReport {
    pub fn rows_deleted(&self) -> i64 {
        self.events_deleted
            + self.commands_deleted
            + self.writes_deleted
            + self.mail_deleted
            + self.processes_deleted
    }

    pub fn work_count(&self) -> i64 {
        self.rows_deleted() - self.processes_deleted
            + self.processes_examined
            + self.pages_reclaimed
    }

    pub fn accumulate(&mut self, batch: Self) {
        self.events_deleted += batch.events_deleted;
        self.pruned_through = batch.pruned_through;
        self.commands_deleted += batch.commands_deleted;
        self.command_scan_more = batch.command_scan_more;
        self.writes_deleted += batch.writes_deleted;
        self.mail_deleted += batch.mail_deleted;
        self.processes_deleted += batch.processes_deleted;
        self.processes_examined += batch.processes_examined;
        self.process_scan_more = batch.process_scan_more;
        self.pages_reclaimed += batch.pages_reclaimed;
        self.freelist_pages = batch.freelist_pages;
        self.auto_vacuum_mode = batch.auto_vacuum_mode;
        self.wal_frames = batch.wal_frames;
        self.checkpointed_frames = batch.checkpointed_frames;
        self.checkpoint_busy |= batch.checkpoint_busy;
    }
}

/// One prepared, bounded retention transaction. Build one value per Store
/// writer acquisition; command discovery and its membership checks happen on
/// a projection snapshot before this value reaches the writer.
pub struct RetentionBatch<'a>(RetentionOperation<'a>, i64);

/// Independent Store-owned retention families between history passes.
#[derive(Clone, Copy)]
pub enum RetentionFamily {
    Writes,
}

enum RetentionOperation<'a> {
    Events {
        cutoff: i64,
        candidates: String,
    },
    Commands(&'a mut CommandRetention),
    Writes(WriteRetentionBatch),
    Mail {
        delivery_cutoff: i64,
        acknowledged: String,
    },
    Processes {
        cutoff: i64,
    },
    ProcessesDisabled,
    ReclaimSpace,
}

impl Store {
    /// Discover expensive history candidates in one committed read. The writer
    /// still owns current pins, cursor movement and deletion of entire trees.
    pub fn retention_batches(
        &self,
        events_seconds: i64,
        processes_seconds: Option<i64>,
        now: i64,
        limit: i64,
    ) -> Result<(i64, Vec<RetentionBatch<'static>>)> {
        use RetentionOperation::*;
        let limit = limit.clamp(1, RETENTION_BATCH_ENTRIES);
        let event_limit = limit.min(RETENTION_EVENT_BATCH_ENTRIES);
        let _snapshot = self.begin_projection()?;
        if events_seconds <= 0 || processes_seconds.is_some_and(|seconds| seconds <= 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event and process retention windows must be positive seconds",
            ));
        }
        let seconds_cutoff =
            |seconds: i64| now.saturating_sub(seconds.saturating_mul(MS_PER_SECOND));
        let cutoff = seconds_cutoff(events_seconds);
        let delivery_cutoff = now.saturating_sub(7 * MS_PER_DAY);
        let conn = &self.connection;
        let floor = coverage_pruned_through(conn)?;
        // Agent deletion can advance the replay floor over retained events.
        // Expiry depends on age and live references, never on that floor.
        let candidates: String = db!(conn.query_row(
            &format!(
                "SELECT json_group_array(seq) FROM (
                SELECT seq FROM events INDEXED BY events_expiry WHERE {EXPIRED_EVENTS}
                ORDER BY ts LIMIT ?2)"
            ),
            params![cutoff, event_limit],
            |row| row.get(0),
        ));
        let acknowledged: String = db!(conn.query_row(
            &format!(
                "SELECT json_group_array(delivery_id) FROM ({})",
                coordination::ACKNOWLEDGED_MAIL
            ),
            params![delivery_cutoff, limit],
            |row| row.get(0),
        ));
        let batches = [
            (candidates != "[]").then_some(Events { cutoff, candidates }),
            (acknowledged != "[]").then_some(Mail {
                delivery_cutoff,
                acknowledged,
            }),
            Some(
                processes_seconds.map_or(ProcessesDisabled, |seconds| Processes {
                    cutoff: seconds_cutoff(seconds),
                }),
            ),
        ];
        Ok((
            floor,
            batches
                .into_iter()
                .flatten()
                .map(|op| RetentionBatch(op, limit))
                .collect(),
        ))
    }

    /// Read only the active family's candidates. No writer is needed when its
    /// committed snapshot contains no eligible keys.
    pub fn retention_family_batch(
        &self,
        family: RetentionFamily,
        now: i64,
        limit: i64,
    ) -> Result<Option<RetentionBatch<'static>>> {
        use RetentionFamily::*;
        let limit = limit.clamp(1, RETENTION_BATCH_ENTRIES);
        let _snapshot = self.begin_projection()?;
        let conn = &self.connection;
        let op = match family {
            Writes => {
                let cutoff = now.saturating_sub(EXTERNAL_CALL_RETENTION_MS);
                let writes = WriteRetentionBatch::prepare(conn, cutoff, limit)?;
                (!writes.is_empty()).then_some(RetentionOperation::Writes(writes))
            }
        };
        Ok(op.map(|op| RetentionBatch(op, limit)))
    }
}

impl RetentionBatch<'static> {
    /// One bounded reclaim per writer acquisition.
    pub fn reclaim_space() -> Self {
        Self(RetentionOperation::ReclaimSpace, 0)
    }
}

impl RetentionBatch<'_> {
    /// Apply exactly one prepared bounded retention transaction.
    pub fn apply(self, store: &mut Store) -> Result<RetentionReport> {
        store.ensure_writer_healthy()?;
        let limit = self.1;
        let result = (|| {
            let mut report = RetentionReport::default();
            match self.0 {
                RetentionOperation::Events { cutoff, candidates } => {
                    (report.events_deleted, report.pruned_through) =
                        store.prune_events(cutoff, &candidates)?;
                }
                RetentionOperation::Commands(plan) => {
                    (report.commands_deleted, report.command_scan_more) =
                        store.prune_commands(plan)?;
                }
                RetentionOperation::Writes(batch) => {
                    report.writes_deleted = store.prune_writes(batch)?;
                }
                RetentionOperation::Mail {
                    delivery_cutoff,
                    acknowledged,
                } => {
                    report.mail_deleted = db!(coordination::delete_acknowledged_messages(
                        &store.connection,
                        delivery_cutoff,
                        &acknowledged
                    )) as i64;
                }
                RetentionOperation::Processes { cutoff } => {
                    (
                        report.processes_deleted,
                        report.processes_examined,
                        report.process_scan_more,
                    ) = store.prune_exited_processes(cutoff, limit)?;
                }
                RetentionOperation::ProcessesDisabled => {
                    store.retention_processes_cursor = None;
                }
                RetentionOperation::ReclaimSpace => {
                    let (pages, space) = store.reclaim_retention_space()?;
                    report.pages_reclaimed = pages;
                    report.freelist_pages = space.freelist_pages;
                    report.auto_vacuum_mode = space.auto_vacuum_mode;
                }
            }
            Ok(report)
        })();
        store.fault_on_persistence_error(&result);
        result
    }
}

/// Each scan owns its root cursor and at most one unfinished tree.
pub struct CommandRetention {
    cutoff: i64,
    next: Option<(i64, String)>,
    more: bool,
    trees: Vec<Vec<SubtreeMember>>,
    pending: Vec<SubtreeMember>,
    skip_pending: bool,
    database: String,
}

impl CommandRetention {
    pub fn batch(&mut self) -> RetentionBatch<'_> {
        RetentionBatch(RetentionOperation::Commands(self), 0)
    }

    pub fn discover(&mut self, readers: &ProjectionReaders, limit: i64) -> Result<()> {
        let limit = limit.clamp(1, RETENTION_BATCH_ENTRIES) as usize;
        if !self.trees.is_empty() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "command retention batch is still pending",
            ));
        }
        if self.skip_pending {
            self.pending.clear();
            self.skip_pending = false;
        }
        if self.pending.is_empty() {
            readers.read(|reader| {
                if database_file(&reader.connection)? != self.database {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "retention plan belongs to another Store",
                    ));
                }
                reader.discover_command_retention(self, limit)
            })?;
        } else {
            self.take_batch(limit);
        }
        Ok(())
    }

    fn take_batch(&mut self, limit: usize) {
        let count = self.pending.len().min(limit);
        self.trees.push(
            self.pending
                .drain(self.pending.len() - count..)
                .rev()
                .collect(),
        );
    }
}

#[derive(PartialEq)]
struct SubtreeMember {
    parent: Option<String>,
    id: String,
    depth: i64,
    state: String,
    created_at: i64,
    turn_state: Option<String>,
    turn: Option<String>,
    workspace_ref: bool,

    goal_ref: bool,
    config_ref: bool,
    first_owner_message_ref: bool,
}

fn command_cutoff(days: i64, now: i64) -> Result<i64> {
    if days <= 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "retention windows must be positive days",
        ));
    }
    // Even a ULID generated the full allowed skew ahead must read back as
    // id_expired after pruning. The retry floor includes that skew plus 1 ms.
    let window = days
        .saturating_mul(MS_PER_DAY)
        .max(EXTERNAL_CALL_RETENTION_MS);
    Ok(now.saturating_sub(window))
}

impl Store {
    /// Read SQLite's current physical-retention mode and page inventory.
    pub fn retention_space_status(&self) -> Result<RetentionSpaceStatus> {
        Ok(RetentionSpaceStatus {
            auto_vacuum_mode: self
                .connection
                .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
                .map_err(sql_error!())?,
            page_count: self
                .connection
                .query_row("PRAGMA page_count", [], |row| row.get(0))
                .map_err(sql_error!())?,
            freelist_pages: self
                .connection
                .query_row("PRAGMA freelist_count", [], |row| row.get(0))
                .map_err(sql_error!())?,
        })
    }

    /// Owner-opt-in conversion for an existing database. `VACUUM` runs only
    /// during startup, before the daemon serves requests; ordinary live
    /// retention uses bounded page reuse/checkpointing instead.
    pub fn compact_to_incremental(&mut self) -> Result<StoreCompactionReport> {
        self.ensure_writer_healthy()?;
        let before = self.retention_space_status()?;
        let converted = before.auto_vacuum_mode != 2;
        if converted {
            self.connection
                .execute_batch("PRAGMA auto_vacuum=INCREMENTAL; VACUUM;")
                .map_err(sql_error!())?;
        }
        read_passive_checkpoint(&self.connection)?;
        let space = self.retention_space_status()?;
        if space.auto_vacuum_mode != 2 {
            return Err(Error::new(
                ErrorCode::Internal,
                "SQLite did not enable incremental auto-vacuum",
            ));
        }
        Ok(StoreCompactionReport {
            converted,
            pages_before: before.page_count,
            pages_after: self.retention_space_status()?.page_count,
            freelist_pages: space.freelist_pages,
        })
    }

    fn reclaim_retention_space(&mut self) -> Result<(i64, RetentionSpaceStatus)> {
        let before = self.retention_space_status()?;
        if before.auto_vacuum_mode != 2 || before.freelist_pages == 0 {
            return Ok((0, before));
        }
        // Incremental vacuum yields a row per step. Finishing the statement
        // commits the bounded set, even when no rows expired in this pass.
        {
            let mut statement = self
                .connection
                .prepare(&format!(
                    "PRAGMA incremental_vacuum({INCREMENTAL_VACUUM_PAGES})"
                ))
                .map_err(sql_error!())?;
            let mut rows = statement.query([]).map_err(sql_error!())?;
            while rows.next().map_err(sql_error!())?.is_some() {}
        }
        let after = self.retention_space_status()?;
        Ok((before.page_count.saturating_sub(after.page_count), after))
    }

    /// Checkpoint without the shared Store writer and release large reusable WAL files.
    pub fn checkpoint_retention(path: &Path) -> Result<(i64, i64, bool)> {
        const WAL_TRUNCATE_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024;
        let wal_bytes = std::fs::metadata(path.with_extension("db-wal"))
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        #[cfg(windows)]
        let path = &core::verbatim_path(path);
        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(sql_error!())?;
        connection
            .busy_timeout(Duration::ZERO)
            .map_err(sql_error!())?;
        let (frames, checkpointed, mut busy) = read_passive_checkpoint(&connection)?;
        if !busy && wal_bytes > WAL_TRUNCATE_THRESHOLD_BYTES {
            // Transactions may start between checkpoints. With a zero busy timeout
            // SQLite can defer the truncation to the next maintenance pass.
            let truncate_busy: i64 = connection
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
                .map_err(sql_error!())?;
            busy = truncate_busy != 0;
        }
        Ok((frames, checkpointed, busy))
    }

    fn prune_events(&mut self, cutoff: i64, candidates: &str) -> Result<(i64, i64)> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        // Recheck only the prepared keys. Coverage and deletion use the exact same set.
        let (ids, last): (String, Option<i64>) = db!(tx.query_row(
            &format!(
                "SELECT json_group_array(seq),MAX(seq) FROM events NOT INDEXED
                  WHERE seq IN (SELECT value FROM json_each(?2)) AND {EXPIRED_EVENTS}"
            ),
            params![cutoff, candidates],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ));
        let filter = "seq IN (SELECT value FROM json_each(?1))";
        db!(crate::event_coverage::record_event_pruning_tx(
            &tx,
            filter,
            [&ids]
        ));
        let deleted = db!(delete_events_where_tx(&tx, filter, [&ids]));
        let floor = db!(tx.query_row(
            "UPDATE rule_history_coverage SET pruned_through=MAX(pruned_through,?1)
             WHERE singleton=1 RETURNING pruned_through",
            [last.unwrap_or(0)],
            |row| row.get(0),
        ));
        commit_transaction(tx, &self.write_faulted)?;
        Ok((deleted as i64, floor))
    }

    /// Start a command-retention scan. Discovered trees are rechecked
    /// against the live rows inside the deletion transaction, so no
    /// observation has to be registered before the first reader snapshot.
    pub fn begin_command_retention(&mut self, days: i64, now: i64) -> Result<CommandRetention> {
        self.ensure_writer_healthy()?;
        let cutoff = command_cutoff(days, now)?;
        Ok(CommandRetention {
            cutoff,
            next: None,
            more: true,
            trees: Vec::new(),
            pending: Vec::new(),
            skip_pending: false,
            database: database_file(&self.connection)?,
        })
    }

    fn discover_command_retention(
        &self,
        plan: &mut CommandRetention,
        mut remaining: usize,
    ) -> Result<()> {
        let sql = if plan.next.is_some() {
            PRUNE_COMMAND_CANDIDATES_AFTER
        } else {
            PRUNE_COMMAND_CANDIDATES_FIRST
        };
        let mut statement = self.connection.prepare_cached(sql).map_err(sql_error!())?;
        let mut roots = match &plan.next {
            None => statement.query([plan.cutoff]),
            Some((time, id)) => statement.query(params![plan.cutoff, time, id]),
        }
        .map_err(sql_error!())?;
        while remaining > 0 {
            let Some(row) = roots.next().map_err(sql_error!())? else {
                plan.more = false;
                break;
            };
            let root: String = row.get(0).map_err(sql_error!())?;
            let mut members = subtree_members(&self.connection, &root)?;
            plan.next = Some((row.get(1).map_err(sql_error!())?, root));
            if prunable_tree(&members, plan.cutoff) {
                members.sort_unstable_by_key(|m| m.depth);
                if members.len() > remaining {
                    plan.pending = members;
                    plan.take_batch(remaining);
                    break;
                }
                remaining -= members.len();
                members.reverse();
                plan.trees.push(members);
            }
        }
        Ok(())
    }

    fn prune_commands(&mut self, plan: &mut CommandRetention) -> Result<(i64, bool)> {
        if plan.trees.is_empty() {
            return Ok((0, plan.more));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut doomed: Vec<&SubtreeMember> = Vec::new();
        for (index, expected) in plan.trees.iter().enumerate() {
            if !tree_unchanged(&tx, expected)? {
                if index + 1 == plan.trees.len() && !plan.pending.is_empty() {
                    // The pending remainder shares this tree's snapshot;
                    // drop it so the next scan rediscovers the tree whole.
                    plan.skip_pending = true;
                }
                continue;
            }
            doomed.extend(expected);
        }
        retire_command_links(
            &tx,
            doomed.iter().map(|m| {
                (
                    m.parent.as_deref(),
                    m.first_owner_message_ref.then_some(m.id.as_str()),
                )
            }),
        )
        .map_err(sql_error!())?;
        let deleted = delete_commands_tx(
            &tx,
            doomed
                .iter()
                .filter(|m| !m.first_owner_message_ref)
                .map(|m| m.id.as_str()),
        )
        .map_err(sql_error!())?;
        if deleted > 0 {
            advance_external_call_id_fence_tx(&tx, plan.cutoff).map_err(sql_error!())?;
        }
        commit_transaction(tx, &self.write_faulted)?;
        plan.trees.clear();
        Ok((deleted, plan.more))
    }

    fn prune_writes(&mut self, batch: WriteRetentionBatch) -> Result<i64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let deleted = prune_writes_tx(&tx, batch)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(deleted)
    }

    /// Delete one bounded batch of exited child rows older than the separate
    /// process cutoff, oldest change first, using the schema's partial index.
    /// Plugin and harness rows stay as owned-exit and restart-custody evidence;
    /// live rows and generations holding capacity never match.
    /// Deletion is silent and never replays a process.
    fn prune_exited_processes(&mut self, cutoff: i64, limit: i64) -> Result<(i64, i64, bool)> {
        let (after_time, after_row) = self
            .retention_processes_cursor
            .unwrap_or((i64::MIN, i64::MIN));
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        // Apply the limit before custody filtering so a retained reservation
        // cannot make this pass scan an arbitrarily long prefix.
        let candidates = {
            let mut statement = tx
                .prepare(PROCESS_RETENTION_CANDIDATES)
                .map_err(sql_error!())?;
            statement
                .query_map(params![cutoff, after_time, after_row, limit], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                })
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?
        };
        let examined = candidates.len() as i64;
        let rowids: Vec<i64> = candidates
            .iter()
            .filter_map(|&(id, _, eligible)| eligible.then_some(id))
            .collect();
        let deleted = if rowids.is_empty() {
            0
        } else {
            processes::delete_expired_process_rows(&tx, &rowids)?
        };
        commit_transaction(tx, &self.write_faulted)?;
        let more = examined == limit;
        self.retention_processes_cursor = candidates
            .last()
            .filter(|_| more)
            .map(|&(rowid, time, _)| (time, rowid));
        Ok((deleted as i64, examined, more))
    }
}

fn read_passive_checkpoint(connection: &Connection) -> Result<(i64, i64, bool)> {
    let (busy, frames, checkpointed): (i64, i64, i64) = connection
        .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(sql_error!())?;
    Ok((
        frames.max(0),
        checkpointed.max(0),
        busy != 0 || checkpointed < frames,
    ))
}

const PROCESS_RETENTION_CANDIDATES: &str = "
    SELECT rowid, updated_at, NOT EXISTS (
        SELECT 1 FROM agents
        WHERE id = CAST(substr(processes.owner, 8, instr(processes.owner, '#') - 8) AS INTEGER)
          AND processes.owner = 'agent:a' || id || '#' || capacity_generation
    ) AS eligible
    FROM processes INDEXED BY processes_exited_child_updated
    WHERE state = 'exited' AND role = 'child' AND updated_at < ?1
      AND (updated_at, rowid) > (?2, ?3) ORDER BY updated_at, rowid LIMIT ?4";

fn prunable_tree(members: &[SubtreeMember], cutoff: i64) -> bool {
    members.iter().any(|m| !m.first_owner_message_ref)
        && !members.iter().any(|m| {
            m.workspace_ref
                || m.is_open()
                || m.turn_state.is_some()
                || m.goal_ref
                || m.config_ref
                || m.created_at > cutoff
        })
}

impl SubtreeMember {
    fn is_open(&self) -> bool {
        matches!(self.state.as_str(), "accepted" | "queued" | "dispatched")
    }
}

pub(crate) fn coverage_pruned_through(connection: &Connection) -> Result<i64> {
    connection
        .query_row(
            "SELECT pruned_through FROM rule_history_coverage WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "rule history coverage is absent",
            )
        })
}

/// The reader walks from a root. The writer only looks up expected IDs.
fn command_tree_query(tree: &str) -> String {
    let task_authority_arg = core::api::PROJECT_MANAGER_TASK_AUTHORITY_ARG;
    format!(
        "WITH RECURSIVE tree(id,depth) AS ({tree})
         SELECT c.id, tree.depth, c.state, c.created_at,
                (
                    SELECT state FROM turns t
                    WHERE t.agent = c.target AND t.generation = c.generation
                      AND t.turn_id = c.turn_id AND t.state IN ('running')
                ),
                (EXISTS(SELECT 1 FROM workspaces w WHERE w.start_command_id = c.id)
                  OR (json_type(c.args, '$.{task_authority_arg}')='true'
                      AND EXISTS(SELECT 1 FROM projects a
                                 WHERE a.id=json_extract(c.args, '$.registered_project')
                                   AND a.start_command=c.id))
                  OR EXISTS(SELECT 1 FROM workspaces w WHERE json_extract(w.outcome,'$.resume_previous.start_command_id')=c.id)
                  OR EXISTS(SELECT 1 FROM projects p WHERE p.launch_command = c.id)
                  OR EXISTS(SELECT 1 FROM git_integration_custody j WHERE j.command_id = c.id)),

                EXISTS(
                    SELECT 1 FROM goals g
                    WHERE g.agent = c.target AND g.mode = 'eliot'
                      AND g.generation = c.generation
                      AND json_extract(g.state, '$.status') IN ('active', 'paused')
                      AND json_extract(g.state, '$.last_continuation_command_id') = c.id
                ),
                EXISTS(SELECT 1 FROM agent_config a WHERE a.command_id = c.id),
                EXISTS(SELECT 1 FROM agents a WHERE a.first_owner_command = c.id),
                c.parent_command,
                CASE WHEN c.turn_id IS NOT NULL THEN json_array(c.target,c.generation,c.turn_id) END
         FROM tree JOIN commands c ON c.id=tree.id"
    )
}

fn subtree_member(row: &rusqlite::Row<'_>) -> rusqlite::Result<SubtreeMember> {
    Ok(SubtreeMember {
        id: row.get(0)?,
        depth: row.get(1)?,
        state: row.get(2)?,
        created_at: row.get(3)?,
        turn_state: row.get(4)?,
        workspace_ref: row.get(5)?,

        goal_ref: row.get(6)?,
        config_ref: row.get(7)?,
        first_owner_message_ref: row.get(8)?,
        parent: row.get(9)?,
        turn: row.get(10)?,
    })
}

fn subtree_members(db: &Connection, root: &str) -> Result<Vec<SubtreeMember>> {
    // A row has one parent, so no cycle is reachable from a root.
    if crate::load_command_row(db, root)?.is_none_or(|row| row.parent_command.is_some()) {
        return Ok(Vec::new());
    }
    db.prepare_cached(&command_tree_query(
        "SELECT ?1,0
         UNION ALL
         SELECT c.id,t.depth+1 FROM tree t JOIN commands c ON c.parent_command=t.id",
    ))
    .map_err(sql_error!())?
    .query_map([root], subtree_member)
    .map_err(sql_error!())?
    .collect::<rusqlite::Result<_>>()
    .map_err(sql_error!())
}

fn tree_unchanged(db: &Connection, expected: &[SubtreeMember]) -> Result<bool> {
    // A new fan-out could fill a recursive CTE's queue before its first
    // child is returned. Instead check every expected parent link and count
    // at most one extra edge across the whole batch.
    let mut lookup = db
        .prepare_cached(&command_tree_query("SELECT ?1,?2"))
        .map_err(sql_error!())?;
    let mut children = db
        .prepare_cached("SELECT 1 FROM commands WHERE parent_command=?1")
        .map_err(sql_error!())?;
    let mut edges = 0;
    for member in expected {
        let current = lookup
            .query_row(params![member.id, member.depth], subtree_member)
            .optional()
            .map_err(sql_error!())?;
        if current.as_ref() != Some(member) {
            return Ok(false);
        }
        let mut rows = children.query([&member.id]).map_err(sql_error!())?;
        while rows.next().map_err(sql_error!())?.is_some() {
            edges += 1;
            if edges >= expected.len() {
                return Ok(false);
            }
        }
    }
    Ok(edges + 1 == expected.len())
}

fn database_file(db: &Connection) -> Result<String> {
    db.query_row("PRAGMA database_list", [], |row| row.get(2))
        .map_err(sql_error!())
}

/// The shared leaf-first physical command cleanup for retention and explicit Agent deletion.
pub(super) fn delete_commands_tx<'a>(
    tx: &Transaction<'_>,
    ids: impl IntoIterator<Item = &'a str>,
) -> rusqlite::Result<i64> {
    let mut delete = prepare_command_deleter(tx)?;
    let mut deleted = 0;
    for id in ids {
        deleted += delete.delete(id)? as i64;
    }
    Ok(deleted)
}

fn prune_writes_tx(tx: &Transaction<'_>, batch: WriteRetentionBatch) -> Result<i64> {
    // Filter pins before the page limit. Unresolved goal rounds still need
    // their write receipts for the retry fence. Every consumed cleanup plan
    // keeps its apply receipt while the plan row exists, so write retention
    // can never prune the receipt before the ledger reclaims the plan: a
    // consumed plan with a pruned receipt would otherwise become permanently
    // ineligible for reclamation, wedging the ledger. Once the ledger
    // reclaims a settled plan, its receipt becomes eligible for pruning and
    // exact retries read back as retained (plan present) or history-gap
    // (receipt pruned after reclaim).
    let cutoff = batch.cutoff;
    let deleted = delete_expired_writes(tx, batch)? as i64;
    if deleted > 0 {
        advance_external_call_id_fence_tx(tx, cutoff).map_err(sql_error!())?;
    }
    Ok(deleted)
}

const WRITE_AGE: &str = "created_at <= :write_cutoff";
const WRITE_INCLUDED: &str = "effect_id IS NOT NULL";

/// Each effect owner exposes the IDs it still needs.
/// An unfinished outer receipt also protects its nested operation.
pub(super) fn prune_write_select() -> String {
    write_candidates(false)
}

pub(super) fn write_candidates(recheck: bool) -> String {
    let keys = if recheck {
        "id IN (SELECT value FROM json_each(:candidates)) AND"
    } else {
        ""
    };
    format!(
        "SELECT id FROM writes WHERE {keys} {WRITE_AGE} AND {WRITE_INCLUDED}
           AND settled_at <= :write_cutoff
           AND NOT EXISTS (
               SELECT 1 FROM commands c WHERE c.id=writes.effect_id
                 AND c.state IN ('accepted','queued','dispatched')
               UNION ALL SELECT 1 FROM writes w WHERE w.id=writes.effect_id AND w.method IN ('launch.enqueue','command.submit.launch') AND json_type(w.result,'$.queued')='object'
               UNION ALL SELECT 1 FROM owner_decision_batches WHERE id=writes.id
               UNION ALL SELECT 1 FROM trigger_checkpoints WHERE pending_id=writes.effect_id
               UNION ALL SELECT 1 FROM writes w WHERE w.settled_at IS NULL AND w.effect_id=writes.effect_id
               UNION ALL SELECT 1 FROM task_admissions a WHERE a.id=writes.effect_id
                 AND EXISTS (
                     SELECT 1 FROM tasks t WHERE t.id=a.task_id AND (
                         t.pending_edit_id=a.id OR EXISTS (
                             SELECT 1 FROM json_each(t.pending) p
                             WHERE p.type='object' AND json_extract(p.value,'$.id')=a.id
                         )
                     )
                 )
           )
         ORDER BY created_at, id LIMIT :write_limit"
    )
}

#[cfg(test)]
#[test]
fn released_event_below_snapshot_floor_still_prepares_writer_work() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let mut writer = Store::open(&path).unwrap();
    let event = writer
        .commit_observe_event(
            None,
            None,
            "agent.restart_resume_blocked",
            serde_json::json!({}),
            10,
        )
        .unwrap();
    // Seed a released control event below the existing floor, as can happen
    // after a prior command pin is dropped.
    writer
        .connection
        .execute(
            "UPDATE events SET kind='command.interrupt_acknowledged',source='daemon' WHERE seq=?1",
            [event.seq],
        )
        .unwrap();
    writer
        .connection
        .execute(
            "UPDATE rule_history_coverage SET pruned_through=?1 WHERE singleton=1",
            [event.seq],
        )
        .unwrap();
    writer
        .commit_observe_event(
            None,
            None,
            "agent.restart_resume_blocked",
            serde_json::json!({}),
            4_001,
        )
        .unwrap();
    let readers = ProjectionReaders::new(path);
    let (floor, batches) = readers
        .read(|reader| reader.retention_batches(1, None, 5_000, 16))
        .unwrap();
    assert_eq!(floor, event.seq);
    let event_batch = batches
        .into_iter()
        .find(|batch| matches!(batch.0, RetentionOperation::Events { .. }))
        .expect("released-only event must reach the writer");
    let applied = event_batch.apply(&mut writer).unwrap();
    assert_eq!(applied.events_deleted, 1);
    assert_eq!(applied.pruned_through, floor);
    let (_, batches) = readers
        .read(|reader| reader.retention_batches(1, None, 5_000, 16))
        .unwrap();
    assert!(
        batches
            .into_iter()
            .all(|batch| !matches!(batch.0, RetentionOperation::Events { .. }))
    );
    let (_, batches) = readers
        .read(|reader| reader.retention_batches(1, None, 5_001, 16))
        .unwrap();
    let expired = batches
        .into_iter()
        .find(|batch| matches!(batch.0, RetentionOperation::Events { .. }))
        .expect("the first row expires at the exact cutoff");
    assert_eq!(expired.apply(&mut writer).unwrap().events_deleted, 1);
    drop(readers);
    drop(writer);
    temp.close().unwrap();
}

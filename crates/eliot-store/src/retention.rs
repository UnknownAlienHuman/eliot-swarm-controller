//! Bounded physical retention: expired event-prefix pruning, leaf-first
//! command/child-set cleanup, exited child process pruning, and mail pruning
//! through the one Store writer.
//!
//! Owning contract: docs/spec/core.md#retention. Deletion is silent (no events
//! are emitted) and never replays an effect: event pruning stays below every
//! pending trigger and before Agent-local source pins, advancing
//! `rule_history_coverage.pruned_through` in
//! the same transaction, while command/write pruning keeps open work, the
//! retry window, and every row a live projection still references. Mail
//! pruning keeps ordinary unread mail; it also removes only expired legacy
//! advisory rows for terminal Agents.

use super::*;
use eliot_core::ErrorCode;
use std::sync::{Mutex, Weak};

mod preview;

pub(super) fn advance_rule_history_for_deleted_agents_tx(
    tx: &Transaction<'_>,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE rule_history_coverage SET pruned_through=MAX(pruned_through,COALESCE((SELECT MAX(seq) FROM events WHERE agent IN (SELECT id FROM deleted_agents)),0)) WHERE singleton=1",[])
}

const MS_PER_SECOND: i64 = 1_000;
const MS_PER_DAY: i64 = 24 * 60 * 60 * MS_PER_SECOND;
const EXTERNAL_CALL_RETENTION_MS: i64 = EXTERNAL_CALL_RETRY_WINDOW_MS + RETRY_CLOCK_SKEW_MS + 1;
// A delivery's lookup may include both admission and readback clock skew.
const DELIVERY_RETENTION_MS: i64 = EXTERNAL_CALL_RETENTION_MS + RETRY_CLOCK_SKEW_MS;
/// Event retention amortizes commit overhead over one bounded sequence range.
const RETENTION_EVENT_BATCH_ENTRIES: i64 = 32;
// Task readers use these immutable decision facts even after the general
// Event replay floor advances past them. Manager mutation Events bind
// delegated receipts to their originating identities for readback.
const PRUNABLE_EVENT_KIND: &str = "kind NOT IN (
    'task.stop','task.stop_confirmed','task.stop_unknown',
    'task.integration_stop_after_merge','task.integration_stop_applied',
    'task.verdict_recorded','task.verdict_gate','task.review_accepted','task.review_rejected',
    'task.plan_replayed',
    'task.gate_opened','task.gate_auto_approved','task.gate_approved','task.gate_rejected',
    'task.gate_superseded','task.budget_gate_opened','task.budget_gate_approved',
    'task.dependency_proposed','task.dependency_edit_rejected',
    'task.workspace_cleanup_wait','task.workspace_cleanup_approved','task.workspace_cleanup_rejected',
    'remote.mutation','task.manager_mutation'
)";
const PINNED_INTERRUPT_ACK: &str = "kind='command.interrupt_acknowledged' AND EXISTS (
    SELECT 1 FROM commands WHERE id=json_extract(events.data,'$.command_id')
      AND state IN ('dispatched','unknown')
)";
const TRIGGER_EVENT_PIN: &str = "SELECT MIN(pending_event_seq) - 1 FROM trigger_checkpoints";
/// Process, command and write retention delete at most this many rows
/// of each kind per Store-lock acquisition. The daemon releases it between calls.
const RETENTION_BATCH_ENTRIES: i64 = 128;
/// Incremental auto-vacuum work is page-bounded for fairness with writers.
const INCREMENTAL_VACUUM_PAGES: i64 = 4;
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
    pub artifact_tombstones_deleted: i64,
    pub cleanup_plans_deleted: i64,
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
            + self.artifact_tombstones_deleted
            + self.cleanup_plans_deleted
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
        self.artifact_tombstones_deleted += batch.artifact_tombstones_deleted;
        self.cleanup_plans_deleted += batch.cleanup_plans_deleted;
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
    CleanupPlans,
    ArtifactTombstones,
    Writes,
}

enum RetentionOperation<'a> {
    Events {
        cutoff: i64,
        end: Option<i64>,
        released: String,
    },
    CleanupMetadata(cleanup::CleanupPrune),
    Commands(&'a mut CommandRetention),
    Writes(WriteRetentionBatch),
    Mail {
        delivery_cutoff: i64,
        mail_cutoff: Option<i64>,
        acknowledged: String,
        orphan_wakes: String,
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
        mail_days: Option<i64>,
        now: i64,
        limit: i64,
    ) -> Result<(i64, Vec<RetentionBatch<'static>>)> {
        use RetentionOperation::*;
        let limit = limit.clamp(1, RETENTION_BATCH_ENTRIES);
        let event_limit = limit.min(RETENTION_EVENT_BATCH_ENTRIES);
        let _snapshot = self.begin_projection()?;
        let cutoffs = retention_cutoffs(
            Some(events_seconds),
            processes_seconds,
            None,
            mail_days,
            now,
        )?;
        let cutoff = cutoffs.events.expect("event window supplied");
        let conn = &self.connection;
        let floor = coverage_pruned_through(conn)?;
        let prunable = prunable_event_predicate(&prunable_event_kind());
        let expired = released_event_predicate(&prunable);
        let released = db!(conn.query_row(
            &format!("SELECT json_group_array(seq) FROM (
                SELECT seq FROM events INDEXED BY events_kind WHERE {expired}
                ORDER BY seq LIMIT {event_limit})"),
            rusqlite::named_params! { ":release_end": released_event_end(conn, floor)?, ":release_cutoff": cutoff },
            |row| row.get(0),
        ));
        // Even a protected fresh row blocks the contiguous prefix. Later
        // timestamps can be older; released IDs below the floor are separate.
        let end: Option<i64> = db!(conn.query_row(
            &format!(
                "SELECT CASE WHEN (SELECT ts FROM events WHERE seq>?1 ORDER BY seq LIMIT 1)<=?3
                 THEN (SELECT MAX(seq) FROM (SELECT seq FROM events WHERE seq>?1 AND {prunable}
                       ORDER BY seq LIMIT ?2)) END"
            ),
            params![floor, event_limit, cutoff],
            |row| row.get(0),
        ));
        // The writer rechecks only the frozen prefix bound and release IDs.
        // With neither, it cannot delete or advance coverage.
        let event_batch = (end.is_some() || released != "[]").then_some(Events {
            cutoff,
            end,
            released,
        });
        let acknowledged = db!(conn.query_row(
            &format!(
                "SELECT json_group_array(delivery_id) FROM ({})",
                coordination::prune_acknowledged_mail_select()
            ),
            params![cutoffs.deliveries, limit],
            |row| row.get(0),
        ));
        // Most wakes can still have live mail. LIMIT after NOT EXISTS alone
        // would let the writer walk the whole wake table looking for one.
        let orphan_wakes = db!(conn.query_row(
            &format!(
                "SELECT json_group_array(rowid) FROM ({} LIMIT ?1)",
                coordination::orphan_attention_wake_select("messages")
            ),
            [limit],
            |row| row.get(0),
        ));
        let batches = [
            event_batch,
            Some(Mail {
                delivery_cutoff: cutoffs.deliveries,
                mail_cutoff: cutoffs.mail,
                acknowledged,
                orphan_wakes,
            }),
            Some(
                cutoffs
                    .processes
                    .map_or(ProcessesDisabled, |cutoff| Processes { cutoff }),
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
            CleanupPlans => cleanup::CleanupPrune::prepare_plans(conn, now, limit)?
                .map(RetentionOperation::CleanupMetadata),
            ArtifactTombstones => cleanup::CleanupPrune::prepare_tombstones(conn)?
                .map(RetentionOperation::CleanupMetadata),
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
    /// The maintenance owner schedules one bounded reclaim per invocation.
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
                RetentionOperation::Events {
                    cutoff,
                    end,
                    released,
                } => {
                    (report.events_deleted, report.pruned_through) = store.prune_events(
                        cutoff,
                        end,
                        &released,
                        limit.min(RETENTION_EVENT_BATCH_ENTRIES),
                    )?;
                }
                RetentionOperation::CleanupMetadata(batch) => {
                    (
                        report.cleanup_plans_deleted,
                        report.artifact_tombstones_deleted,
                    ) = store.prune_cleanup_metadata(batch, limit)?;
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
                    mail_cutoff,
                    acknowledged,
                    orphan_wakes,
                } => {
                    report.mail_deleted = store.prune_mail(
                        delivery_cutoff,
                        mail_cutoff,
                        &acknowledged,
                        &orphan_wakes,
                        limit,
                    )?;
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
    watch: Arc<Mutex<CommandWatch>>,
    writer: CommandWatches,
    writer_version: i64,
    database: String,
}

#[derive(Clone, Hash, Eq, PartialEq)]
enum WatchKey {
    Command(String),
    Turn(String),
}

type Keys = HashSet<WatchKey>;
pub(crate) type CommandWatches = Arc<Mutex<Vec<Weak<Mutex<CommandWatch>>>>>;

#[derive(Default)]
pub(crate) struct CommandWatch {
    // Before discovery publishes membership the writer records touched keys.
    // Afterwards it needs just one lookup, even for a very deep tree.
    touched: Keys,
    members: Option<Arc<Keys>>,
    stale: bool,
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
            // Release the previous tree's keys outside the notification lock.
            let previous = std::mem::take(&mut *self.watch.lock().unwrap());
            drop(previous);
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

    fn watch_tree(&self, members: &[SubtreeMember]) {
        let mut keys = Keys::with_capacity(members.len());
        for member in members {
            keys.insert(WatchKey::Command(member.id.clone()));
            if let Some(turn) = &member.turn {
                keys.insert(WatchKey::Turn(turn.clone()));
            }
        }
        let keys = Arc::new(keys);
        let touched = {
            let mut watch = self.watch.lock().unwrap();
            watch.members = Some(Arc::clone(&keys));
            std::mem::take(&mut watch.touched)
        };
        // Intersect off the writer, without holding the notification lock.
        if !keys.is_disjoint(&touched) {
            self.watch.lock().unwrap().stale = true;
        }
    }
}

/// Observe the same command and turn keys as command_tree_query on the sole
/// Store writer. TEMP triggers need no migration or recovery. Rollback may
/// conservatively defer a tree, but cannot make a stale plan look current.
fn install_command_watches(db: &Connection) -> Result<CommandWatches> {
    let watches = CommandWatches::default();
    let active = Arc::clone(&watches);
    db.create_scalar_function(
        "retention_touch",
        2,
        rusqlite::functions::FunctionFlags::default(),
        move |args| {
            let mut active = active.lock().unwrap();
            if active.is_empty() {
                return Ok(0);
            }
            let Some(id) = args.get::<Option<String>>(0)? else {
                return Ok(0);
            };
            let key = if args.get::<bool>(1)? {
                WatchKey::Turn(id)
            } else {
                WatchKey::Command(id)
            };
            active.retain(|weak| {
                let Some(watch) = weak.upgrade() else {
                    return false;
                };
                let mut watch = watch.lock().unwrap();
                if let Some(members) = &watch.members {
                    if members.contains(&key) {
                        watch.stale = true;
                    }
                } else {
                    watch.touched.insert(key.clone());
                }
                true
            });
            Ok(0)
        },
    )
    .map_err(sql_error!())?;

    // New references can add a pin. Removing one cannot make deletion unsafe.
    // Changing a command's parent also adds a member to the receiving tree.
    let mut sql = String::new();
    for (table, columns, key) in [
        (
            "commands",
            "id,parent_command,target,generation,turn_id,verb,args,state,outcome,created_at",
            "NEW.id",
        ),
        (
            "turns",
            "agent,generation,turn_id,state",
            "json_array(NEW.agent,NEW.generation,NEW.turn_id)",
        ),
        ("workspaces", "start_command_id", "NEW.start_command_id"),
        (
            "project_assignments",
            "project,start_command",
            "NEW.start_command",
        ),
        ("project_transfers", "launch_command", "NEW.launch_command"),
        (
            "switch_checkout_owners",
            "switch_command",
            "NEW.switch_command",
        ),
        (
            "git_integration_custody",
            "command_id,cleaned",
            "NEW.command_id",
        ),
        ("provider_holds", "probe_command", "NEW.probe_command"),
        (
            "goals",
            "agent,mode,generation,state",
            "CASE WHEN NEW.mode='eliot' AND json_valid(NEW.state)
             THEN CAST(json_extract(NEW.state,'$.last_continuation_command_id') AS TEXT) END",
        ),
        ("agent_config", "command_id", "NEW.command_id"),
        ("agents", "first_owner_command", "NEW.first_owner_command"),
    ] {
        let parent = if table == "commands" {
            "SELECT retention_touch(NEW.parent_command,0);"
        } else {
            ""
        };
        let turn = i32::from(table == "turns");
        let body = format!("BEGIN SELECT retention_touch({key},{turn}); {parent} END;");
        sql.push_str(&format!(
            "CREATE TEMP TRIGGER retention_{table}_insert AFTER INSERT ON main.{table} {body}
             CREATE TEMP TRIGGER retention_{table}_update AFTER UPDATE OF {columns} ON main.{table} {body}"
        ));
    }
    let tx = db.unchecked_transaction().map_err(sql_error!())?;
    tx.execute_batch(&sql).map_err(sql_error!())?;
    tx.commit().map_err(sql_error!())?;
    Ok(watches)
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
    probe_ref: bool,
    goal_ref: bool,
    config_ref: bool,
    first_owner_message_ref: bool,
}

struct RetentionCutoffs {
    events: Option<i64>,
    processes: Option<i64>,
    commands: Option<i64>,
    mail: Option<i64>,
    deliveries: i64,
    writes: i64,
}

fn retention_cutoffs(
    events_seconds: Option<i64>,
    processes_seconds: Option<i64>,
    commands_days: Option<i64>,
    mail_days: Option<i64>,
    now: i64,
) -> Result<RetentionCutoffs> {
    if events_seconds
        .into_iter()
        .chain(processes_seconds)
        .any(|seconds| seconds <= 0)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "event and process retention windows must be positive seconds",
        ));
    }
    let seconds_cutoff = |seconds: i64| now.saturating_sub(seconds.saturating_mul(MS_PER_SECOND));
    let commands_cutoff = commands_days
        .map(|days| command_cutoff(days, now))
        .transpose()?;
    let mail_cutoff = match mail_days {
        Some(days) => {
            if days <= 0 {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "retention windows must be positive days",
                ));
            }
            // Mail rows must outlive the retry window plus twice the
            // allowed clock skew no matter how short the configured
            // window is. Two skews chain here: an admitted write-id ULID
            // may run one skew ahead of its row's commit-clock stamps,
            // and the absent-delivery rule itself allows the retry window
            // plus one more skew before it reads `history_gap`. Past this
            // floor a pruned delivery admitted through `mail.send` lands
            // on the gap side of that rule on its own mailbox's read
            // paths, never `not_found`.
            let retry_floor = RETRY_WINDOW_MS + 2 * RETRY_CLOCK_SKEW_MS + 1;
            Some(now.saturating_sub(days.saturating_mul(MS_PER_DAY).max(retry_floor)))
        }
        None => None,
    };
    Ok(RetentionCutoffs {
        events: events_seconds.map(seconds_cutoff),
        processes: processes_seconds.map(seconds_cutoff),
        commands: commands_cutoff,
        mail: mail_cutoff,
        deliveries: now.saturating_sub(DELIVERY_RETENTION_MS),
        writes: now.saturating_sub(EXTERNAL_CALL_RETENTION_MS),
    })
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

    fn prune_events(
        &mut self,
        cutoff: i64,
        end: Option<i64>,
        candidates: &str,
        limit: i64,
    ) -> Result<(i64, i64)> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let pruned_through = coverage_pruned_through(&tx)?;
        let prunable = prunable_event_predicate(&prunable_event_kind());
        let released =
            prune_released_events_tx(&tx, pruned_through, cutoff, &prunable, candidates)?;
        // A formerly pinned row can become eligible after discovery. Cap the
        // live prefix again and never extend past the prepared upper bound.
        let batch_end: Option<i64> = db!(tx.query_row(
            &format!(
                "SELECT MAX(seq) FROM (SELECT seq FROM events
                WHERE seq>?1 AND seq<=?2 AND {prunable} ORDER BY seq LIMIT ?3)"
            ),
            params![pruned_through, end, limit],
            |row| row.get(0),
        ));
        let Some(batch_end) = batch_end else {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok((released, pruned_through));
        };
        let end = event_prune_end(&tx, pruned_through, batch_end, cutoff)?.end;
        if end <= pruned_through {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok((released, pruned_through));
        }
        let filter = format!("seq > ?1 AND seq <= ?2 AND {prunable}");
        let last_deleted: Option<i64> = tx
            .query_row(
                &format!("SELECT MAX(seq) FROM events WHERE {filter}"),
                params![pruned_through, end],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let Some(last_deleted) = last_deleted else {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok((released, pruned_through));
        };
        db!(crate::event_coverage::record_event_pruning_tx(
            &tx,
            &filter,
            params![pruned_through, last_deleted],
        ));
        let deleted = db!(delete_events_where_tx(
            &tx,
            &filter,
            params![pruned_through, last_deleted],
        ));
        // The allocator row in sqlite_sequence is deliberately untouched: event
        // ids are never reused and high-water survives prefix deletion.
        let advanced = db!(tx.execute(
            "UPDATE rule_history_coverage SET pruned_through = ?1 WHERE singleton = 1",
            [last_deleted],
        ));
        if advanced != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "rule history coverage disappeared",
            ));
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok((released + deleted as i64, last_deleted))
    }

    /// Register before the first reader snapshot so admission cannot slip
    /// between discovering a member and starting to observe its protections.
    pub fn begin_command_retention(&mut self, days: i64, now: i64) -> Result<CommandRetention> {
        self.ensure_writer_healthy()?;
        let cutoff = command_cutoff(days, now)?;
        if self.command_watches.is_none() {
            self.command_watches = Some(install_command_watches(&self.connection)?);
        }
        let writer = self.command_watches.as_ref().unwrap();
        let watch = Arc::default();
        {
            let mut active = writer.lock().unwrap();
            active.retain(|weak| weak.strong_count() > 0);
            active.push(Arc::downgrade(&watch));
        }
        Ok(CommandRetention {
            cutoff,
            next: None,
            more: true,
            trees: Vec::new(),
            pending: Vec::new(),
            skip_pending: false,
            watch,
            writer: Arc::clone(writer),
            writer_version: projection_version(&self.connection)?,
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
                    plan.watch_tree(&members);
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
        if !self
            .command_watches
            .as_ref()
            .is_some_and(|w| Arc::ptr_eq(w, &plan.writer))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "retention plan belongs to another writer",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut doomed: Vec<&SubtreeMember> = Vec::new();
        for (index, expected) in plan.trees.iter().enumerate() {
            if index + 1 == plan.trees.len() && !plan.pending.is_empty() {
                // Only an out-of-band writer can change the writer connection's
                // own data_version. Normal Store commits use the scoped watch.
                let version = projection_version(&tx)?;
                if version != plan.writer_version || plan.watch.lock().unwrap().stale {
                    plan.writer_version = version;
                    plan.skip_pending = true;
                    continue;
                }
            } else if !tree_unchanged(&tx, expected)? {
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
        // Our own detachment of pinned rows is part of this plan.
        plan.watch.lock().unwrap().stale = false;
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
    /// live/unknown rows and generations holding capacity never match.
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
                .prepare(&process_retention_candidates(true))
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

    /// Delete one bounded batch of terminal Delivery rows by their ack time,
    /// then apply the configured legacy mail window to unread advisory rows.
    /// Ordinary unread mail and pending owner-wait deliveries remain retained.
    fn prune_mail(
        &mut self,
        delivery_cutoff: i64,
        legacy_mail_cutoff: Option<i64>,
        acknowledged: &str,
        orphan_wakes: &str,
        limit: i64,
    ) -> Result<i64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let deleted = if acknowledged == "[]" {
            0
        } else {
            db!(coordination::delete_acknowledged_messages(
                &tx,
                delivery_cutoff,
                acknowledged
            ))
        };
        let advisory_limit = (limit as usize).saturating_sub(deleted);
        let mut advisory_cursor = self.retention_attention_advisory_cursor;
        let mut advisory_deleted = 0;
        if let Some(cutoff) = legacy_mail_cutoff.filter(|_| advisory_limit > 0) {
            let (after_time, after_id) = advisory_cursor.unwrap_or((i64::MIN, i64::MIN));
            let candidates: Vec<(i64, i64, bool)> = {
                let mut statement = tx
                    .prepare(&legacy_advisory_retention_candidates(true))
                    .map_err(sql_error!())?;
                statement
                    .query_map(
                        params![cutoff, after_time, after_id, advisory_limit as i64],
                        |row| Ok((row.get(1)?, row.get(0)?, row.get(2)?)),
                    )
                    .map_err(sql_error!())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let candidate_ids: Vec<i64> = candidates
                .iter()
                .filter_map(|&(_, id, eligible)| eligible.then_some(id))
                .collect();
            if !candidate_ids.is_empty() {
                advisory_deleted =
                    coordination::delete_legacy_advisory_messages(&tx, &candidate_ids)?;
            }
            advisory_cursor = candidates
                .last()
                .filter(|_| candidates.len() == advisory_limit)
                .map(|&(time, id, _)| (time, id));
        }
        // Recheck older orphans too. Mail arriving since discovery keeps the wake.
        db!(coordination::prune_orphan_attention_wakes_tx(
            &tx,
            orphan_wakes
        ));
        commit_transaction(tx, &self.write_faulted)?;
        self.retention_attention_advisory_cursor = advisory_cursor;
        Ok((deleted + advisory_deleted) as i64)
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

const PROCESS_AGE: &str = "updated_at < ?1";
const EXITED_CHILD: &str = "state = 'exited' AND role = 'child'";
const PROCESS_WITHOUT_RESERVATION: &str = "NOT EXISTS (
    SELECT 1 FROM agents
    WHERE id = CAST(substr(processes.owner, 8, instr(processes.owner, '#') - 8) AS INTEGER)
      AND processes.owner = 'agent:a' || id || '#' || capacity_generation
)";
const ADVISORY_TERMINAL_RECIPIENT: &str = "EXISTS (
    SELECT 1 FROM agents a WHERE a.id = messages.recipient AND a.state IN ('stopped','failed','lost')
)";
const MAIL_UNREAD: &str = "read_at IS NULL";
const UNREAD_AGE: &str = "admitted_at <= ?1";

/// Bound the cursor scan before custody checks. The preview reads the same
/// classified candidates without the per-pass bound.
fn process_retention_candidates(bounded: bool) -> String {
    let window = if bounded {
        "AND (updated_at, rowid) > (?2, ?3) ORDER BY updated_at, rowid LIMIT ?4"
    } else {
        ""
    };
    format!(
        "SELECT rowid, updated_at, {PROCESS_WITHOUT_RESERVATION} AS eligible
        FROM processes INDEXED BY processes_exited_child_updated
        WHERE {EXITED_CHILD} AND {PROCESS_AGE} {window}"
    )
}

fn legacy_advisory_retention_candidates(bounded: bool) -> String {
    let window = if bounded {
        "AND (admitted_at, id) > (?2, ?3) ORDER BY admitted_at, id LIMIT ?4"
    } else {
        ""
    };
    format!(
        "SELECT id, admitted_at, {ADVISORY_TERMINAL_RECIPIENT} AS eligible, delivery_id
        FROM messages INDEXED BY messages_prune_legacy_advisory_unread
        WHERE {MAIL_UNREAD} AND {LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE}
          AND {UNREAD_AGE} {window}"
    )
}

fn prunable_tree(members: &[SubtreeMember], cutoff: i64) -> bool {
    command_set_protection(members, cutoff).is_none()
        && members.iter().any(|m| !m.first_owner_message_ref)
}

fn command_set_protection(members: &[SubtreeMember], cutoff: i64) -> Option<&'static str> {
    if members
        .iter()
        .any(|m| m.state == "unknown" || m.turn_state.as_deref() == Some("unknown"))
    {
        Some("unknown_outcome")
    } else if members.iter().any(|m| m.workspace_ref || m.probe_ref) {
        Some("custody")
    } else if members
        .iter()
        .any(|m| m.is_open() || m.turn_state.is_some() || m.goal_ref || m.config_ref)
    {
        Some("live_projection")
    } else if members.iter().any(|m| m.created_at > cutoff) {
        Some("recent_set_member")
    } else {
        None
    }
}

impl SubtreeMember {
    fn is_open(&self) -> bool {
        matches!(
            self.state.as_str(),
            "accepted" | "queued" | "dispatched" | "unknown"
        )
    }
}

struct EventPruneBoundary {
    end: i64,
    blocker: Option<&'static str>,
}

fn prunable_event_kind() -> String {
    format!(
        "{PRUNABLE_EVENT_KIND} AND NOT (kind='task.done_submitted' AND EXISTS (
            SELECT 1 FROM tasks t WHERE t.id=json_extract(events.data,'$.task_id')
              AND t.done_seq=events.seq AND t.status NOT IN ('done','cancelled')
              AND json_extract(t.result,'$.kind')='change'
        )) AND NOT (kind='task.blocked_submitted' AND EXISTS (
            SELECT 1 FROM tasks t WHERE t.id=json_extract(events.data,'$.task_id') AND t.status IN ('claimed','running')
              AND t.current_attempt_id=json_extract(events.data,'$.scope.attempt_id') AND t.rev=json_extract(events.data,'$.scope.rev')
        ))"
    )
}

fn prunable_event_predicate(kind: &str) -> String {
    format!("{kind} AND NOT ({PINNED_INTERRUPT_ACK})")
}

fn released_event_predicate(prunable: &str) -> String {
    format!(
        "kind IN ('command.interrupt_acknowledged','task.done_submitted','task.blocked_submitted')
         AND source='daemon' AND native_id IS NULL
         AND seq<=:release_end AND ts<=:release_cutoff
         AND {prunable}"
    )
}

fn released_event_end(db: &Connection, pruned_through: i64) -> Result<i64> {
    let trigger: Option<i64> = db!(db.query_row(TRIGGER_EVENT_PIN, [], |row| row.get(0)));
    Ok(trigger.unwrap_or(pruned_through).min(pruned_through))
}

fn prune_released_events_tx(
    tx: &Transaction<'_>,
    pruned_through: i64,
    cutoff: i64,
    prunable: &str,
    candidates: &str,
) -> Result<i64> {
    if pruned_through == 0 || candidates == "[]" {
        return Ok(0);
    }
    let release_end = released_event_end(tx, pruned_through)?;
    let expired = released_event_predicate(prunable);
    let filter = format!("seq IN (SELECT value FROM json_each(:candidates)) AND {expired}");
    let bindings = rusqlite::named_params! {
        ":release_end": release_end, ":release_cutoff": cutoff, ":candidates": candidates
    };
    db!(crate::event_coverage::record_event_pruning_tx(
        tx, &filter, bindings,
    ));
    let deleted = db!(delete_events_where_tx(tx, &filter, bindings));
    Ok(deleted as i64)
}

/// Expired contiguous prefix below every live cursor. The blocker explains
/// the first row that prevents advancing the exclusive replay floor.
fn event_prune_end(
    tx: &Connection,
    pruned_through: i64,
    batch_end: i64,
    cutoff: i64,
) -> Result<EventPruneBoundary> {
    // A live Git cursor protects unconsumed native file hints from its own
    // Agent generation. A source without a cursor holds no pin.
    let git: Option<i64> = tx
        .query_row(
            "SELECT MIN(e.seq) - 1 FROM events e
                 CROSS JOIN source_state s
                    ON s.agent = e.agent AND s.generation = e.generation AND s.source = 'git'
                 CROSS JOIN agents a ON a.id = e.agent AND a.generation = e.generation
                 WHERE s.state = 'open'
                   AND s.cursor IS NOT NULL AND e.seq > CAST(s.cursor AS INTEGER)
                   AND e.seq > ?1 AND e.seq <= ?2
                   AND e.family = 'tool' AND e.kind = 'tool.completed'
                   AND e.native_id IS NOT NULL AND e.source NOT IN ('git', 'os', 'daemon')
                   AND json_extract(e.data, '$.tool') = 'fileChange'
                   AND json_extract(e.data, '$.status') = 'completed'
                   AND (json_array_length(e.data, '$.changed_paths') > 0
                        OR json_extract(e.data, '$.changed_paths_truncated') = 1
                        OR json_extract(e.data, '$.redacted') = 1)",
            params![pruned_through, batch_end],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let mut end = batch_end;
    let mut blocker = None;
    if let Some(pin) = git.filter(|pin| *pin < end) {
        end = pin;
        blocker = Some("source");
    }
    {
        let trigger_pin: Option<i64> = db!(tx.query_row(TRIGGER_EVENT_PIN, [], |row| row.get(0)));
        if let Some(pin) = trigger_pin.filter(|pin| *pin < end) {
            end = pin;
            blocker = Some("trigger");
        }
    }
    if end <= pruned_through {
        return Ok(EventPruneBoundary {
            end: pruned_through,
            blocker,
        });
    }
    let ceiling = end;
    // The prefix must be contiguous: stop before the first unexpired row.
    let first_fresh: Option<i64> = tx
        .query_row(
            "SELECT MIN(seq) FROM events WHERE seq > ?1 AND seq <= ?2 AND ts > ?3",
            params![pruned_through, ceiling, cutoff],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if let Some(fresh) = first_fresh {
        end = fresh - 1;
        blocker = Some("contiguous_prefix");
    }
    // Only the latest batch of a source can be re-delivered idempotently: a
    // new batch replaces only its last-batch acknowledgement, so for an open
    // source pin only events at or after its latest batch start. Older native
    // events of an open source may go, and one old native event of a
    // long-lived source never blocks pruning. Native-bound events of closed
    // sources may go. A NULL batch start (no batch committed yet) pins from
    // the source's first native event instead of pinning nothing: the
    // comparison alone would silently disable the pin for that source.
    let first_pinned: Option<i64> = tx
        .query_row(
            "SELECT MIN(e.seq) FROM events e
             WHERE e.seq > ?1 AND e.seq <= ?2 AND e.native_id IS NOT NULL
               AND EXISTS (
                   SELECT 1 FROM source_state s
                   WHERE s.agent = e.agent AND s.generation = e.generation
                     AND s.source = e.source AND s.state = 'open'
                     AND (s.last_batch_first_seq IS NULL
                          OR e.seq >= s.last_batch_first_seq)
               )",
            params![pruned_through, ceiling],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if let Some(pinned) = first_pinned.filter(|pinned| *pinned - 1 < end) {
        end = pinned - 1;
        blocker = Some("source");
    }
    {
        // A pause can park the Attempt while its accepted result still awaits verification.
        let sql = format!(
            "SELECT MIN(e.seq) {}
             AND (t.held_reason='blocked:owner_stop' OR
                  NOT (a.status='stopped' OR (a.status='lost' AND a.native_work='confirmed_absent')))
             AND e.seq>?1 AND e.seq<=?2",
            super::tasks::PENDING_TASK_DONE
        );
        let first_done: Option<i64> =
            db!(tx.query_row(&sql, params![pruned_through, end], |row| row.get(0)));
        if let Some(pinned) = first_done {
            end = pinned - 1;
            blocker = Some("task_done_submission");
        }
    }
    // `source.gap` events carry no native_id, so the native pin never covers
    // them — yet the Git coverage check re-reads the retained gap event by
    // `gap_seq` while its boundary is still live. Keep every event at or
    // after the oldest live gap of an open current-generation source: the
    // check reads the gap only while `gap_from` still equals the source
    // cursor (a NULL cursor reads as zero), so a superseded gap pins nothing
    // and can never stall pruning. Stale generations keep their open git rows
    // (generation transitions never close them), but like the Git cursor
    // floor above, only the readable current generation pins. Closed sources
    // pin nothing either: `record_git_observation` refuses them before the
    // coverage check, and gap re-acknowledgement returns the stored seq
    // without reading the event row.
    let first_gap: Option<i64> = tx
        .query_row(
            "SELECT MIN(s.gap_seq) FROM source_state s INDEXED BY source_state_open_gap_seq
             JOIN agents a ON a.id = s.agent
             WHERE s.state = 'open' AND s.gap_seq IS NOT NULL
               AND s.gap_from IS NOT NULL AND s.gap_from = COALESCE(s.cursor, '0')
               AND s.generation = a.generation
               AND s.gap_seq > ?1 AND s.gap_seq <= ?2",
            params![pruned_through, ceiling],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if let Some(gap) = first_gap.filter(|gap| *gap - 1 < end) {
        end = gap - 1;
        blocker = Some("source");
    }
    Ok(EventPruneBoundary {
        end: end.max(pruned_through),
        blocker,
    })
}

/// Current `rule_history_coverage.pruned_through` for reports when the events
/// side is disabled.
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
                      AND t.turn_id = c.turn_id AND t.state IN ('running', 'unknown')
                ),
                (EXISTS(SELECT 1 FROM workspaces w WHERE w.start_command_id = c.id)
                  OR (json_type(c.args, '$.{task_authority_arg}')='true'
                      AND EXISTS(SELECT 1 FROM project_assignments a
                                 WHERE a.project=json_extract(c.args, '$.registered_project')
                                   AND a.start_command=c.id))
                  OR (c.verb = 'worktree.remove' AND c.state = 'failed'
                      AND (json_extract(c.outcome,'$.native_git_write_dispatched') = 1
                        OR (json_extract(c.outcome,'$.native_git_write_dispatched') IS NULL
                            AND COALESCE(json_extract(c.outcome,'$.result.code'),
                                         json_extract(c.outcome,'$.code'))
                                IN ('platform_io','store_io','source_integrity'))))
                  OR EXISTS(SELECT 1 FROM project_transfers p WHERE p.launch_command = c.id)
                  OR EXISTS(SELECT 1 FROM switch_checkout_owners f
                            WHERE f.switch_command = c.id OR f.switch_command = c.parent_command)
                  OR EXISTS(SELECT 1 FROM git_integration_custody j
                            WHERE j.command_id = c.id AND j.cleaned = 0)),
                EXISTS(SELECT 1 FROM provider_holds h WHERE h.probe_command = c.id),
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
        probe_ref: row.get(6)?,
        goal_ref: row.get(7)?,
        config_ref: row.get(8)?,
        first_owner_message_ref: row.get(9)?,
        parent: row.get(10)?,
        turn: row.get(11)?,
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

fn projection_version(writer: &Connection) -> Result<i64> {
    writer
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .map_err(sql_error!())
}

/// The shared leaf-first physical command cleanup for retention and explicit Agent deletion.
pub(super) fn delete_commands_tx<'a>(
    tx: &Transaction<'_>,
    ids: impl IntoIterator<Item = &'a str>,
) -> rusqlite::Result<i64> {
    let mut clear = coordination::MailNoticeCommandCleanup::prepare(tx)?;
    let mut clear_messages = coordination::MessageCommandPresentationCleanup::prepare(tx)?;
    let mut delete = prepare_command_deleter(tx)?;
    let mut deleted = 0;
    for id in ids {
        clear.clear(id)?;
        clear_messages.clear(id)?;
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

// The original writer stored JSON null before applying. A missing intent
// cannot supply a checkout for this receipt or turn it into a known failure.
pub(super) const UNKNOWN_RESTORE: &str = "method = 'checkpoint.restore' AND CASE
    WHEN NOT json_valid(result) THEN 1
    ELSE json_type(result) = 'null' OR json_extract(result, '$.Err.code') IS 'unknown' END";

pub(super) fn restore_needs_refs(db: &Connection) -> Result<bool> {
    // The old receipt stores only a digest of the request.
    // Restoring into another checkout was legal. Preserve candidate refs
    // without retaining the deleted Agent or blocking unrelated worktrees.
    db.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM checkpoint_restore_intents)
            OR EXISTS(SELECT 1 FROM writes WHERE principal='owner' AND {UNKNOWN_RESTORE})"
        ),
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

/// Each effect owner exposes the IDs it still needs. A delivery group uses
/// the admission prefix of every recipient's delivery, including trigger mail.
/// An unfinished outer receipt also protects its nested operation.
pub(super) fn prune_write_select(plans: &str) -> String {
    write_candidates(plans, false)
}

pub(super) fn write_candidates(plans: &str, recheck: bool) -> String {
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
                 AND c.state IN ('accepted','queued','dispatched','unknown')
               UNION ALL SELECT 1 FROM launch_intents WHERE id=writes.effect_id
               UNION ALL SELECT 1 FROM owner_decision_batches WHERE id=writes.id
               UNION ALL SELECT 1 FROM trigger_checkpoints WHERE pending_id=writes.effect_id
               UNION ALL SELECT 1 FROM checkpoint_restore_intents WHERE id=writes.effect_id
               -- Split arms stay sargable: the prefix arm seeks the
               -- messages_unread_effect expression index and the exact arm
               -- seeks the delivery_id index. The OR form scanned the whole
               -- unread index once per writes row.
               UNION ALL SELECT 1 FROM messages WHERE read_at IS NULL
                 AND substr(delivery_id,1,instr(delivery_id,'/')-1)=writes.effect_id
               UNION ALL SELECT 1 FROM messages WHERE read_at IS NULL
                 AND delivery_id=writes.effect_id
               UNION ALL SELECT 1 FROM {plans} p WHERE p.apply_id=writes.effect_id
               UNION ALL SELECT 1 FROM writes w WHERE w.settled_at IS NULL AND w.effect_id=writes.effect_id
               UNION ALL SELECT 1 FROM task_admissions a WHERE a.id=writes.effect_id
                 AND (a.control_record IS NOT NULL OR EXISTS (
                     SELECT 1 FROM tasks t WHERE t.id=a.task_id AND (
                         t.pending_edit_id=a.id OR EXISTS (
                             SELECT 1 FROM json_each(t.pending) p
                             WHERE p.type='object' AND json_extract(p.value,'$.id')=a.id
                         )
                     )
                 ))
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
    // At cutoff 4_000 the first fresh row blocks even the older one behind it.
    for ts in [4_001, 4_000] {
        writer
            .commit_observe_event(
                None,
                None,
                "agent.restart_resume_blocked",
                serde_json::json!({}),
                ts,
            )
            .unwrap();
    }
    let readers = ProjectionReaders::new(path);
    let (floor, batches) = readers
        .read(|reader| reader.retention_batches(1, None, None, 5_000, 16))
        .unwrap();
    assert_eq!(floor, event.seq);
    let event_batch = batches
        .into_iter()
        .find(|batch| {
            matches!(&batch.0,
                RetentionOperation::Events { end: None, released, .. } if released != "[]"
            )
        })
        .expect("released-only event must reach the writer");
    let applied = event_batch.apply(&mut writer).unwrap();
    assert_eq!(applied.events_deleted, 1);
    assert_eq!(applied.pruned_through, floor);
    let (_, batches) = readers
        .read(|reader| reader.retention_batches(1, None, None, 5_000, 16))
        .unwrap();
    assert!(
        batches
            .into_iter()
            .all(|batch| !matches!(batch.0, RetentionOperation::Events { .. }))
    );
    let (_, batches) = readers
        .read(|reader| reader.retention_batches(1, None, None, 5_001, 16))
        .unwrap();
    let prefix = batches
        .into_iter()
        .find(|batch| matches!(batch.0, RetentionOperation::Events { .. }))
        .expect("the first row expires at the exact cutoff");
    assert_eq!(prefix.apply(&mut writer).unwrap().events_deleted, 2);
    drop(readers);
    drop(writer);
    temp.close().unwrap();
}

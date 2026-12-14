//! Bounded physical retention: expired event-prefix pruning, atomic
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
const RETENTION_EVENT_BATCH_ENTRIES: i64 = 512;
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
const INCREMENTAL_VACUUM_PAGES: i64 = 32;
/// Traversal backstop for parent/child sets. Parent links are bound once at
/// admission, so sets are acyclic; reaching this fails the pass loudly rather
/// than looping.
const MAX_SET_DEPTH: i64 = 1_000;
/// Members collected per command set. A set larger than this is kept, not an
/// error: fan-out is legitimate, while the depth bound above trips only on
/// corruption. Total deleted commands stay within the retention batch limit.
const MAX_SET_MEMBERS: usize = RETENTION_BATCH_ENTRIES as usize;
/// Prunable roots deleted per pass. The candidate sweep skips kept roots in
/// place and stops here, so kept sets never starve the pass.
const MAX_PRUNE_ROOTS: usize = 50;
/// Expired root candidates, oldest first: the first page and the keyed
/// continuation past the last examined `(created_at, id)`. Both ride the
/// `commands_prune_roots` partial index and stop at the batch bound, so no
/// pass scans or materializes the whole expired history to find the next
/// roots. The continuation uses a single row-value lower bound plus the
/// cutoff upper bound so SQLite seeks the index instead of rewinding it.
const PRUNE_COMMAND_CANDIDATES_FIRST: &str =
    "SELECT id, created_at FROM commands INDEXED BY commands_prune_roots
             WHERE parent_command IS NULL AND created_at <= ? ORDER BY created_at, id LIMIT ?";
const PRUNE_COMMAND_CANDIDATES_AFTER: &str =
    "SELECT id, created_at FROM commands INDEXED BY commands_prune_roots
             WHERE parent_command IS NULL AND created_at <= ?
               AND (created_at, id) > (?2, ?3)
             ORDER BY created_at, id LIMIT ?4";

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
    pub digests_deleted: i64,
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
            + self.digests_deleted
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
        self.digests_deleted += batch.digests_deleted;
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

/// Advisory results from one committed snapshot. Only the writer advances
/// the cursor, and only current rows can authorize deletion.
pub struct CommandRetention {
    cutoff: i64,
    start: Option<(i64, String)>,
    next: Option<(i64, String)>,
    roots: Vec<(String, std::collections::HashSet<String>)>,
}

struct SubtreeMember {
    id: String,
    depth: i64,
    state: String,
    created_at: i64,
    turn_state: Option<String>,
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

    /// Delete one bounded batch of expired history. Event pruning removes an
    /// expired contiguous prefix below every live cursor and revisits released
    /// interrupt ACKs already below the replay floor. Exited child rows
    /// use their own shorter cutoff and remain protected while live or while
    /// their generation holds capacity. Command pruning removes whole closed
    /// child-sets leaf-first; mail pruning preserves ordinary unread rows and
    /// removes only expired legacy advisory rows for terminal Agents. Event
    /// identities, projections, source recovery state, timers, and the event
    /// allocator are preserved.
    pub fn prune_retention(
        &mut self,
        events_seconds: Option<i64>,
        processes_seconds: Option<i64>,
        commands: Option<CommandRetention>,
        mail_days: Option<i64>,
        now: i64,
    ) -> Result<RetentionReport> {
        self.ensure_writer_healthy()?;
        let result =
            self.prune_retention_inner(events_seconds, processes_seconds, commands, mail_days, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn prune_retention_inner(
        &mut self,
        events_seconds: Option<i64>,
        processes_seconds: Option<i64>,
        commands: Option<CommandRetention>,
        mail_days: Option<i64>,
        now: i64,
    ) -> Result<RetentionReport> {
        let cutoffs = retention_cutoffs(events_seconds, processes_seconds, None, mail_days, now)?;
        let (events_deleted, pruned_through) = match cutoffs.events {
            Some(cutoff) => self.prune_events(cutoff)?,
            None => (0, coverage_pruned_through(&self.connection)?),
        };
        let (cleanup_plans_deleted, artifact_tombstones_deleted) =
            self.prune_cleanup_metadata(now)?;
        let scan_commands = commands.is_some();
        let commands_deleted = match commands {
            Some(plan) => self.prune_commands(plan)?,
            None => 0,
        };
        let writes_deleted = self.prune_writes(cutoffs.writes)?;
        let mail_deleted = self.prune_mail(cutoffs.deliveries, cutoffs.mail)?;
        let digests_deleted = self.prune_delivered_digests(cutoffs.deliveries)?;
        // Exited child rows have an independent, shorter age window.
        let (processes_deleted, processes_examined, process_scan_more) = match cutoffs.processes {
            Some(cutoff) => self.prune_exited_processes(cutoff)?,
            None => {
                self.retention_processes_cursor = None;
                (0, 0, false)
            }
        };
        let (pages_reclaimed, space) = self.reclaim_retention_space()?;
        Ok(RetentionReport {
            events_deleted,
            pruned_through,
            commands_deleted,
            command_scan_more: scan_commands && self.retention_commands_cursor.is_some(),
            writes_deleted,
            mail_deleted,
            digests_deleted,
            artifact_tombstones_deleted,
            cleanup_plans_deleted,
            processes_deleted,
            processes_examined,
            process_scan_more,
            pages_reclaimed,
            freelist_pages: space.freelist_pages,
            auto_vacuum_mode: space.auto_vacuum_mode,
            ..RetentionReport::default()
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

    fn prune_events(&mut self, cutoff: i64) -> Result<(i64, i64)> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let pruned_through: i64 = tx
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
            })?;
        let prunable = prunable_event_predicate(&prunable_event_kind(&tx)?);
        let released = prune_released_events_tx(&tx, pruned_through, cutoff, &prunable)?;
        // Bound the sequence range before applying the age and source pins.
        // A large expired prefix must not be scanned again on every batch.
        let batch_end: Option<i64> = tx
            .query_row(
                &format!(
                    "SELECT MAX(seq) FROM (
                         SELECT seq FROM events WHERE seq > ?1 AND {prunable}
                         ORDER BY seq LIMIT ?2
                     )"
                ),
                params![pruned_through, RETENTION_EVENT_BATCH_ENTRIES],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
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

    pub fn command_retention_cursor(&self) -> Option<(i64, String)> {
        self.retention_commands_cursor.clone()
    }

    /// Scan on a projection reader, resuming at the writer's last examined
    /// root. Protected and oversized trees never enter the writer's batch.
    pub fn discover_command_retention(
        &self,
        start: Option<(i64, String)>,
        days: i64,
        now: i64,
    ) -> Result<CommandRetention> {
        const CANDIDATE_BATCH: i64 = 64;
        const MAX_CANDIDATES_EXAMINED: i64 = 256;
        let cutoff = command_cutoff(days, now)?;
        let mut roots = Vec::new();
        let mut member_count = 0;
        let mut examined: i64 = 0;
        let mut cursor = start.clone();
        'sweep: loop {
            let (sql, mut candidate_params): (&str, Vec<rusqlite::types::Value>) = match &cursor {
                None => (
                    PRUNE_COMMAND_CANDIDATES_FIRST,
                    vec![rusqlite::types::Value::from(cutoff)],
                ),
                Some((created_at, id)) => (
                    PRUNE_COMMAND_CANDIDATES_AFTER,
                    vec![
                        rusqlite::types::Value::from(cutoff),
                        rusqlite::types::Value::from(*created_at),
                        rusqlite::types::Value::from(id.clone()),
                    ],
                ),
            };
            candidate_params.push(rusqlite::types::Value::from(CANDIDATE_BATCH));
            let mut statement = self.connection.prepare(sql).map_err(sql_error!())?;
            let batch: Vec<(String, i64)> = statement
                .query_map(rusqlite::params_from_iter(candidate_params.iter()), |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<_>>()
                .map_err(sql_error!())?;
            for (root, root_created) in &batch {
                if roots.len() >= MAX_PRUNE_ROOTS || examined >= MAX_CANDIDATES_EXAMINED {
                    break 'sweep;
                }
                examined += 1;
                // Advance the persistent cursor past every examined root so
                // a budget stop resumes at the first unexamined root instead
                // of skipping the rest of this batch on the next pass.
                let previous_cursor = cursor.replace((*root_created, root.clone()));
                let Some(members) =
                    prunable_command_set(&self.connection, root, cutoff, MAX_SET_MEMBERS)?
                else {
                    continue;
                };
                if members.len() + member_count > MAX_SET_MEMBERS {
                    // This eligible set fits a fresh batch. Revisit it first.
                    cursor = previous_cursor;
                    break 'sweep;
                }
                member_count += members.len();
                roots.push((root.clone(), members.into_iter().map(|m| m.id).collect()));
                if member_count >= MAX_SET_MEMBERS {
                    break 'sweep;
                }
            }
            if batch.len() < CANDIDATE_BATCH as usize {
                cursor = None;
                break;
            }
        }
        Ok(CommandRetention {
            cutoff,
            start,
            next: cursor,
            roots,
        })
    }

    fn prune_commands(&mut self, plan: CommandRetention) -> Result<i64> {
        // Periodic maintenance and maintenance.run can overlap. A losing
        // scan must neither rewind the cursor nor skip another scan's work.
        if self.retention_commands_cursor != plan.start {
            return Ok(0);
        }
        if plan.roots.is_empty() {
            self.retention_commands_cursor = plan.next;
            return Ok(0);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut doomed = Vec::new();
        for (root, expected) in plan.roots {
            let still_root: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE id = ?1 AND parent_command IS NULL)",
                [&root],
                |row| row.get(0)
            ));
            if !still_root {
                continue;
            }
            // Bound even a growing tree by its share of the original batch.
            // Recompute depth, first-message references and every keep signal.
            if let Some(members) = prunable_command_set(&tx, &root, plan.cutoff, expected.len())?
                && members.len() == expected.len()
                && members.iter().all(|m| expected.contains(&m.id))
            {
                doomed.extend(members);
            }
        }
        doomed.sort_by_key(|member| std::cmp::Reverse(member.depth));
        // Preserve the input rows and retire the expansion before deleting its other members.
        detach_first_message_commands(
            &tx,
            doomed
                .iter()
                .filter(|member| member.first_owner_message_ref)
                .map(|member| member.id.as_str()),
        )
        .map_err(sql_error!())?;
        let deleted = delete_commands_tx(
            &tx,
            doomed
                .iter()
                .filter(|member| !member.first_owner_message_ref)
                .map(|member| member.id.as_str()),
        )
        .map_err(sql_error!())?;
        if deleted > 0 {
            advance_external_call_id_fence_tx(&tx, plan.cutoff).map_err(sql_error!())?;
        }
        commit_transaction(tx, &self.write_faulted)?;
        self.retention_commands_cursor = plan.next;
        Ok(deleted)
    }

    fn prune_writes(&mut self, cutoff: i64) -> Result<i64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let deleted = prune_writes_tx(&tx, cutoff)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(deleted)
    }

    /// Delete one bounded batch of delivered digests whose delivery is older
    /// than the commands cutoff, oldest delivery first. Pending rows
    /// (`delivered_at IS NULL`) never match, however old: an undelivered
    /// digest is still live coordination. Deletion is silent and never
    /// replays an effect: the digest mail row is untouched, and a later
    /// re-registration of a pruned id reads `id_expired` through the
    /// write-id age rule instead of a new row.
    fn prune_delivered_digests(&mut self, delivery_cutoff: i64) -> Result<i64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let deleted = db!(digests::prune_delivered_digests_tx(&tx, delivery_cutoff));
        commit_transaction(tx, &self.write_faulted)?;
        Ok(deleted as i64)
    }

    /// Delete one bounded batch of exited child rows older than the separate
    /// process cutoff, oldest change first, using the schema's partial index.
    /// Plugin and harness rows stay as owned-exit and restart-custody evidence;
    /// live/unknown rows and generations holding capacity never match.
    /// Deletion is silent and never replays a process.
    fn prune_exited_processes(&mut self, cutoff: i64) -> Result<(i64, i64, bool)> {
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
                .query_map(
                    params![cutoff, after_time, after_row, RETENTION_BATCH_ENTRIES],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, bool>(2)?,
                        ))
                    },
                )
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
        let more = examined == RETENTION_BATCH_ENTRIES;
        self.retention_processes_cursor = candidates
            .last()
            .filter(|_| more)
            .map(|&(rowid, time, _)| (time, rowid));
        Ok((deleted as i64, examined, more))
    }

    /// Delete one bounded batch of terminal Delivery rows by their ack time,
    /// then apply the configured legacy mail window to unread advisory rows.
    /// Ordinary unread mail and pending owner-wait deliveries remain retained.
    fn prune_mail(&mut self, delivery_cutoff: i64, legacy_mail_cutoff: Option<i64>) -> Result<i64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let deleted = db!(coordination::delete_acknowledged_messages(
            &tx,
            delivery_cutoff,
            MAX_PAGE_ENTRIES as i64
        ));
        let advisory_limit = MAX_PAGE_ENTRIES.saturating_sub(deleted);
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
        // A spent attention wake lives only as long as mail on its thread:
        // once every message on the thread is gone, the bound can go. A new
        // mail on the same thread (same incident re-mailed) then wakes again.
        db!(coordination::prune_orphan_attention_wakes_tx(&tx));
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

fn prunable_command_set(
    connection: &Connection,
    root: &str,
    cutoff: i64,
    limit: usize,
) -> Result<Option<Vec<SubtreeMember>>> {
    Ok(
        bounded_command_set(connection, root, true, limit)?.filter(|members| {
            command_set_protection(members, cutoff).is_none()
                && members.iter().any(|member| !member.first_owner_message_ref)
        }),
    )
}

fn bounded_command_set(
    connection: &Connection,
    root: &str,
    has_first_owner_message: bool,
    limit: usize,
) -> Result<Option<Vec<SubtreeMember>>> {
    match subtree_members_tx(connection, root, has_first_owner_message, limit) {
        Ok((members, false)) => Ok(Some(members)),
        Ok((_, true)) => Ok(None),
        // Preserve a set past the traversal bound without failing the pass.
        Err(error) if error.code == ErrorCode::SourceIntegrity => Ok(None),
        Err(error) => Err(error),
    }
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

fn prunable_event_kind(db: &Connection) -> Result<String> {
    // Older read-only Stores lack done_seq. Keep unprojected executor facts.
    if !has_retention_table(db, "check_runs")? {
        return Ok(PRUNABLE_EVENT_KIND.to_owned());
    }
    Ok(format!(
        "{PRUNABLE_EVENT_KIND} AND NOT (kind='task.done_submitted' AND EXISTS (
            SELECT 1 FROM tasks t WHERE t.id=json_extract(events.data,'$.task_id')
              AND t.done_seq=events.seq AND t.status NOT IN ('done','cancelled')
              AND json_extract(t.result,'$.kind')='change'
        )) AND NOT (kind='task.blocked_submitted' AND EXISTS (
            SELECT 1 FROM tasks t WHERE t.id=json_extract(events.data,'$.task_id') AND t.status IN ('claimed','running')
              AND t.current_attempt_id=json_extract(events.data,'$.scope.attempt_id') AND t.rev=json_extract(events.data,'$.scope.rev')
        ))"
    ))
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
    let trigger: Option<i64> = if has_retention_table(db, "trigger_checkpoints")? {
        db!(db.query_row(TRIGGER_EVENT_PIN, [], |row| row.get(0)))
    } else {
        None
    };
    Ok(trigger.unwrap_or(pruned_through).min(pruned_through))
}

fn prune_released_events_tx(
    tx: &Transaction<'_>,
    pruned_through: i64,
    cutoff: i64,
    prunable: &str,
) -> Result<i64> {
    if pruned_through == 0 {
        return Ok(0);
    }
    let release_end = released_event_end(tx, pruned_through)?;
    let expired = released_event_predicate(prunable);
    let filter = format!(
        "seq IN (SELECT seq FROM events INDEXED BY events_kind
                 WHERE {expired} ORDER BY seq LIMIT {RETENTION_BATCH_ENTRIES})"
    );
    let bindings =
        rusqlite::named_params! { ":release_end": release_end, ":release_cutoff": cutoff };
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
    if has_retention_table(tx, "trigger_checkpoints")? {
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
    // Older read-only Stores may not have a Task done cursor yet.
    let has_task_checks: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='check_runs' AND type='table')",
        [],
        |row| row.get(0),
    ));
    if has_task_checks {
        // A pause can park the Attempt while its accepted result still awaits verification.
        let sql = format!(
            "SELECT MIN(e.seq) {}
             AND NOT (a.status='stopped' OR (a.status='lost' AND a.native_work='confirmed_absent'))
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

/// Every member of one command set with its keep signals. The caller deletes
/// the set only when no member asks to be kept. Collection stops past
/// `MAX_SET_MEMBERS` rows and reports truncation so the caller keeps the set:
/// an oversize set is never partly pruned. Ids are collected breadth-first in
/// Rust with a per-parent `LIMIT` bounded by the remaining budget, so an
/// oversize tree never materializes a recursive result into an automatic
/// index before the outer `LIMIT` applies; the detail fetch below then runs
/// over at most `MAX_SET_MEMBERS + 1` ids.
fn subtree_members_tx(
    connection: &Connection,
    root: &str,
    has_first_owner_message: bool,
    limit: usize,
) -> Result<(Vec<SubtreeMember>, bool)> {
    use std::collections::{HashMap, HashSet, VecDeque};
    let cap = limit + 1;
    let mut visited: HashSet<String> = HashSet::new();
    let mut depth_of: HashMap<String, i64> = HashMap::new();
    let mut frontier: VecDeque<String> = VecDeque::new();
    visited.insert(root.to_owned());
    depth_of.insert(root.to_owned(), 0);
    frontier.push_back(root.to_owned());
    let mut truncated = false;
    let mut statement = connection
        .prepare_cached("SELECT id FROM commands WHERE parent_command = ?1 LIMIT ?2")
        .map_err(sql_error!())?;
    while let Some(parent) = frontier.pop_front() {
        let depth = depth_of[&parent];
        if depth >= MAX_SET_DEPTH {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "command set exceeds its traversal bound",
            ));
        }
        let remaining = cap.saturating_sub(visited.len());
        if remaining == 0 {
            truncated = true;
            break;
        }
        // One bounded child page per parent: an oversize fan-out reports
        // truncation without fetching the whole child list.
        let rows = statement
            .query_map(params![parent, (remaining as i64) + 1], |row| {
                row.get::<_, String>(0)
            })
            .map_err(sql_error!())?;
        let mut children = Vec::new();
        for row in rows {
            children.push(row.map_err(sql_error!())?);
        }
        if children.len() > remaining {
            truncated = true;
            break;
        }
        for child in children {
            if visited.insert(child.clone()) {
                depth_of.insert(child.clone(), depth + 1);
                frontier.push_back(child);
            }
        }
        if visited.len() > cap {
            truncated = true;
            break;
        }
    }
    if truncated || visited.len() > limit {
        return Ok((Vec::new(), true));
    }
    let depth_of_snapshot = depth_of;
    let ids: Vec<String> = visited.into_iter().collect();
    if ids.is_empty() {
        return Ok((Vec::new(), false));
    }
    let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let first_message = if has_first_owner_message {
        "EXISTS(SELECT 1 FROM agents a WHERE a.first_owner_command = c.id)"
    } else {
        "0"
    };
    let task_authority_arg = core::api::PROJECT_MANAGER_TASK_AUTHORITY_ARG;
    let sql = format!(
        "SELECT c.id, 0, c.state, c.created_at,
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
                {first_message}
         FROM commands c WHERE c.id IN ({placeholders})"
    );
    let mut statement = connection.prepare(&sql).map_err(sql_error!())?;
    let rows = statement
        .query_map(rusqlite::params_from_iter(ids.iter()), |row| {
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
            })
        })
        .map_err(sql_error!())?;
    let mut members = Vec::new();
    for row in rows {
        members.push(row.map_err(sql_error!())?);
    }
    // BFS depths are exact for a parent-linked tree; reuse them for the
    // leaf-first delete ordering below.
    for member in &mut members {
        member.depth = depth_of_snapshot.get(&member.id).copied().unwrap_or(0);
    }
    if members.iter().any(|member| member.depth >= MAX_SET_DEPTH) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "command set exceeds its traversal bound",
        ));
    }
    Ok((members, false))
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

fn prune_writes_tx(tx: &Transaction<'_>, cutoff: i64) -> Result<i64> {
    // Filter pins before the page limit. Unresolved goal rounds still need
    // their write receipts for the retry fence. Every consumed cleanup plan
    // keeps its apply receipt while the plan row exists, so write retention
    // can never prune the receipt before the ledger reclaims the plan: a
    // consumed plan with a pruned receipt would otherwise become permanently
    // ineligible for reclamation, wedging the ledger. Once the ledger
    // reclaims a settled plan, its receipt becomes eligible for pruning and
    // exact retries read back as retained (plan present) or history-gap
    // (receipt pruned after reclaim).
    let deleted = delete_expired_writes(
        tx,
        WriteRetentionBatch {
            cutoff,
            limit: RETENTION_BATCH_ENTRIES,
        },
    )? as i64;
    if deleted > 0 {
        advance_external_call_id_fence_tx(tx, cutoff).map_err(sql_error!())?;
    }
    Ok(deleted)
}

const WRITE_AGE: &str = "created_at <= :write_cutoff";
const WRITE_INCLUDED: &str = "method NOT LIKE 'inference.%' AND method <> 'var.set.pending'";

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

fn has_retention_table(connection: &Connection, table: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1 AND type='table')",
            [table],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn prune_write_select(db: &Connection, plans: &str) -> Result<String> {
    let trigger_pin = if has_retention_table(db, "trigger_checkpoints")? {
        "AND NOT EXISTS (SELECT 1 FROM trigger_checkpoints t WHERE t.pending_id = writes.id)"
    } else {
        ""
    };
    // A retained restore intent still owns its original receipt, even though
    // fresh checkpoint restore requests are no longer admitted.
    let restore_pin = if has_retention_table(db, "checkpoint_restore_intents")? {
        "AND NOT EXISTS (SELECT 1 FROM checkpoint_restore_intents r WHERE r.id = writes.id)"
    } else {
        ""
    };
    // An owner.decide write is the only link from the caller's decision
    // to the generated action ID. Keep it while that action is unresolved.
    let task_pin = if has_retention_table(db, "task_admissions")? {
        "OR EXISTS (
            SELECT 1 FROM task_admissions a
            WHERE a.id=json_extract(writes.result,'$.Action.id')
              AND (a.control_record IS NOT NULL OR EXISTS (
                  SELECT 1 FROM tasks t WHERE t.id=a.task_id AND (
                      t.pending_edit_id=a.id OR EXISTS (
                          SELECT 1 FROM json_each(t.pending) p
                          WHERE p.type='object' AND json_extract(p.value,'$.id')=a.id
                      )
                  )
              ))
        )"
    } else {
        ""
    };
    Ok(format!(
        "SELECT id FROM writes WHERE {WRITE_AGE}
               AND {WRITE_INCLUDED}
               AND NOT ({UNKNOWN_RESTORE})
               AND NOT EXISTS (SELECT 1 FROM launch_intents q WHERE q.id = writes.id)
               {trigger_pin}
               {restore_pin}
               AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.id = writes.id
                               AND c.state IN ('accepted','queued','dispatched','unknown'))
               AND NOT (method='owner.decide.bulk' AND json_extract(result,'$.pending') IS 1)
               AND NOT (method='owner.decide' AND (
                   EXISTS (SELECT 1 FROM commands c WHERE c.id=json_extract(writes.result,'$.Action.id')
                           AND c.state IN ('accepted','queued','dispatched','unknown'))
                   {task_pin}
               ))
               AND NOT (method = 'mail.send' AND EXISTS (
                   SELECT 1 FROM messages m WHERE m.read_at IS NULL
                   AND m.delivery_id IN (writes.id, CASE WHEN writes.principal='trigger'
                       THEN json_extract(writes.result,'$.deliveries[0].delivery_id') END)
               ))
               AND NOT (method = 'goal.round'
                        AND json_extract(result, '$.outcome') IS 'Running')
               AND NOT (method = 'agent.delete'
                        AND json_extract(result,'$.__eliot_agent_delete.state') IS 'pending')
               AND NOT (method = 'cleanup.apply' AND (
                   EXISTS(SELECT 1 FROM {plans} p WHERE p.apply_id=writes.id)
                   OR id IN (
                       SELECT json_extract(result,'$.__eliot_agent_delete.binding.cleanup.request.id')
                       FROM writes WHERE method='agent.delete'
                         AND json_extract(result,'$.__eliot_agent_delete.state')='pending'
                         AND json_type(result,'$.__eliot_agent_delete.binding.cleanup.request.id')='text'
                   )
               ))
               AND NOT (method = 'cleanup.apply_all' AND (
                   json_extract(result, '$.state') IS 'running'
                   OR COALESCE(json_extract(result, '$.finished_at'), created_at) > :write_cutoff
               ))
             ORDER BY created_at, id LIMIT :write_limit"
    ))
}

#[cfg(test)]
mod legacy_restore_receipt_tests {
    use super::*;

    #[test]
    fn prune_keeps_inherited_restore_receipts_and_deletes_only_unpinned_writes() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE writes(
                 id TEXT PRIMARY KEY NOT NULL,
                 principal TEXT,
                 method TEXT NOT NULL,
                 result TEXT,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE launch_intents(id TEXT);
             CREATE TABLE trigger_checkpoints(pending_id TEXT);
             CREATE TABLE commands(id TEXT, state TEXT);
             CREATE TABLE messages(delivery_id TEXT, read_at INTEGER);
             CREATE TABLE cleanup_plans(apply_id TEXT);
             CREATE TABLE checkpoint_restore_intents(
                 id TEXT PRIMARY KEY NOT NULL REFERENCES writes(id),
                 workspace TEXT NOT NULL UNIQUE,
                 common_dir TEXT NOT NULL,
                 writer_boot TEXT,
                 applying INTEGER NOT NULL DEFAULT 0,
                 writer_identity TEXT
             );
             INSERT INTO writes(id,method,result,created_at) VALUES
                ('restore-pending','checkpoint.restore',NULL,0),
                ('restore-finished','checkpoint.restore','{}',0),
                ('ordinary','example','{}',0);
             INSERT INTO checkpoint_restore_intents(id,workspace,common_dir,applying)
             VALUES ('restore-pending','workspace-a','git-a',0),
                    ('restore-finished','workspace-b','git-b',1);",
        )
        .unwrap();

        let preview = |db: &Connection| {
            let sql = prune_write_select(db, "cleanup_plans").unwrap();
            db.prepare(&sql)
                .unwrap()
                .query_map(
                    rusqlite::named_params! {":write_cutoff": 1, ":write_limit": 10},
                    |row| row.get::<_, String>(0),
                )
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(preview(&db), ["ordinary"]);
        let tx = db.transaction().unwrap();
        assert_eq!(
            delete_expired_writes(
                &tx,
                WriteRetentionBatch {
                    cutoff: 1,
                    limit: 10,
                },
            )
            .unwrap(),
            1
        );
        tx.commit().unwrap();
        assert!(preview(&db).is_empty());
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM checkpoint_restore_intents r
                 JOIN writes w ON r.id=w.id",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            2
        );

        // Even without the legacy table a pending receipt stays unscoped Unknown.
        db.execute_batch("DROP TABLE checkpoint_restore_intents;")
            .unwrap();
        assert_eq!(preview(&db), ["restore-finished"]);
    }
}

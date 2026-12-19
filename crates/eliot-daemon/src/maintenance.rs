//! Bounded retention passes, Store space maintenance and size readback.

use crate::logging;
use eliot_core as core;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_store::{ProjectionReaders, RetentionReport, Store};
use serde::Deserialize;
use std::{path::Path, sync::Arc, time::Duration};

pub(crate) const DEFAULT_EVENT_RETENTION_DAYS: i64 = 30;
const SECONDS_PER_DAY: i64 = 24 * 60 * 60;
const DEFAULT_RETENTION_INTERVAL_SECONDS: i64 = 5 * 60;
const MAX_RETENTION_INTERVAL_SECONDS: i64 = 24 * 60 * 60;

/// Physical retention policy and SQLite space maintenance.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct RetentionConfig {
    #[serde(default)]
    pub(crate) events_days: Option<i64>,
    #[serde(default)]
    pub(crate) events_seconds: Option<i64>,
    #[serde(default)]
    pub(crate) processes_seconds: Option<i64>,
    #[serde(default)]
    pub(crate) interval_seconds: Option<i64>,
    #[serde(default)]
    pub(crate) compact_on_start: bool,
    #[serde(default)]
    pub(crate) commands_days: Option<i64>,
    #[serde(default)]
    pub(crate) mail_days: Option<i64>,
}

impl RetentionConfig {
    pub(crate) fn configured_event_retention_seconds(&self) -> Option<i64> {
        self.events_seconds.or_else(|| {
            self.events_days
                .map(|days| days.saturating_mul(SECONDS_PER_DAY))
        })
    }

    pub(crate) fn events_retention_seconds(&self) -> i64 {
        self.configured_event_retention_seconds()
            .unwrap_or(DEFAULT_EVENT_RETENTION_DAYS * SECONDS_PER_DAY)
    }

    pub(crate) fn maintenance_interval_seconds(&self) -> u64 {
        self.interval_seconds
            .unwrap_or(DEFAULT_RETENTION_INTERVAL_SECONDS) as u64
    }

    pub(crate) fn validate(self) -> core::Result<Self> {
        if self.events_days.is_some() && self.events_seconds.is_some() {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: set only one of daemon.retention.events_days and events_seconds",
            ));
        }
        if self.events_days.is_some_and(|days| days <= 0) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.events_days must be a positive integer",
            ));
        }
        if self.events_seconds.is_some_and(|seconds| seconds <= 0) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.events_seconds must be a positive integer",
            ));
        }
        if self.processes_seconds.is_some_and(|seconds| seconds <= 0) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.processes_seconds must be a positive integer",
            ));
        }
        if self
            .interval_seconds
            .is_some_and(|seconds| seconds <= 0 || seconds > MAX_RETENTION_INTERVAL_SECONDS)
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.interval_seconds must be within 1..=86400",
            ));
        }
        if self.commands_days.is_some_and(|days| days <= 0) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.commands_days must be a positive integer",
            ));
        }
        if self.mail_days.is_some_and(|days| days <= 0) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.retention.mail_days must be a positive integer",
            ));
        }
        Ok(self)
    }
}

/// One retention epoch loops bounded passes until a pass deletes nothing
/// or a budget runs out.
pub(crate) const RETENTION_TICK_ROW_BUDGET: i64 = 10_000;
pub(crate) const RETENTION_TICK_TIME_BUDGET: Duration = Duration::from_secs(30);

pub(crate) fn maintenance_join_error(task: &str, error: &tokio::task::JoinError) -> Error {
    let (code, reason) = if error.is_cancelled() {
        (ErrorCode::TaskCancelled, "was cancelled")
    } else {
        (ErrorCode::TaskPanicked, "panicked")
    };
    Error::new(code, format!("{task} task {reason}"))
}

/// Main+WAL store file sizes for status and retention visibility. Missing
/// files read as zero bytes; sizes are informational and never gate reads.
pub(crate) fn store_file_sizes(data_root: &Path) -> (u64, u64) {
    let db_path = data_root.join("eliot.db");
    let db_bytes = std::fs::metadata(&db_path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let wal_bytes = std::fs::metadata(db_path.with_extension("db-wal"))
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    (db_bytes, wal_bytes)
}

/// Run one bounded epoch using the freshly loaded retention settings for
/// `maintenance.run`. A larger backlog continues on the configured tick.
pub(crate) async fn run_now(
    store: &crate::rpc_latency::StoreLock,
    readers: &Arc<ProjectionReaders>,
    data_root: &Path,
    retention: &RetentionConfig,
    policy: &Arc<SecretPolicy>,
    now: i64,
) -> Result<RetentionReport> {
    let mut epochs = 0;
    let report = run_epochs(
        store,
        readers,
        data_root,
        retention,
        policy,
        now,
        move || {
            epochs += 1;
            epochs > 1
        },
    )
    .await?;
    crate::work_truth_repo::collect_garbage(data_root).await?;
    Ok(report)
}

/// Run bounded retention epochs until an epoch drains or a budget runs out:
/// the shared body of the periodic tick and the owner-triggered pass. Totals
/// sum every epoch; `pruned_through` is the last epoch's watermark.
/// `stop_requested` is checked at the top of every epoch; the tick wires it
/// to daemon shutdown, the RPC path stops after its first epoch.
pub(crate) async fn run_epochs(
    store: &crate::rpc_latency::StoreLock,
    readers: &Arc<ProjectionReaders>,
    data_root: &Path,
    retention: &RetentionConfig,
    policy: &Arc<SecretPolicy>,
    now: i64,
    mut stop_requested: impl FnMut() -> bool,
) -> Result<RetentionReport> {
    let mut total = RetentionReport::default();
    let mut reclaimed = false;
    let mut cursor = match retention.commands_days {
        Some(days) => Some(store.begin_command_retention(days, now).await?),
        None => None,
    };
    loop {
        // Shutdown is checked at the top of every epoch, so a signal
        // arriving during the inter-epoch yield below still stops the
        // wake before another deletion epoch runs.
        if stop_requested() {
            return Ok(total);
        }
        let epoch_start = std::time::Instant::now();
        let epoch = async {
            let mut report = run_once(store, readers, retention, &mut cursor, policy, now).await?;
            if !reclaimed {
                // Reclaim advances a physical freelist, not the logical
                // retention scan. It must not rerun that scan or itself.
                let (space, _, _) = store.apply_timed(eliot_store::RetentionBatch::reclaim_space()).await;
                let space = space?;
                report.pages_reclaimed = space.pages_reclaimed;
                report.freelist_pages = space.freelist_pages;
                report.auto_vacuum_mode = space.auto_vacuum_mode;
                reclaimed = true;
            } else {
                report.freelist_pages = total.freelist_pages;
                report.auto_vacuum_mode = total.auto_vacuum_mode;
            }
            Ok::<_, Error>(report)
        }
        .await;
        let mut report = match epoch {
            Ok(report) => report,
            Err(error) => {
                logging::record(
                    policy,
                    "daemon.retention_failed",
                    &[
                        ("producer", "daemon.retention"),
                        ("method", "retention.run"),
                    ],
                    Some(&error),
                );
                return Err(error);
            }
        };
        let rows = report.rows_deleted();
        let path = data_root.join("eliot.db");
        let queued_at = std::time::Instant::now();
        let result = tokio::task::spawn_blocking(move || {
            let started_at = std::time::Instant::now();
            Store::checkpoint_retention(&path).map(|stats| (stats, started_at.elapsed()))
        })
        .await;
        match result {
            Ok(Ok(((frames, checkpointed, busy), duration))) => {
                report.wal_frames = frames;
                report.checkpointed_frames = checkpointed;
                report.checkpoint_busy = busy;
                logging::record_debug(
                    policy,
                    "daemon.wal_checkpoint",
                    &[("method", "retention.checkpoint")],
                    &[
                        ("frames", frames as u64),
                        ("checkpointed", checkpointed as u64),
                        ("busy", u64::from(busy)),
                        ("duration_us", duration.as_micros() as u64),
                        ("elapsed_us", queued_at.elapsed().as_micros() as u64),
                    ],
                );
            }
            Ok(Err(error)) => {
                logging::record(
                    policy,
                    "daemon.retention_checkpoint_failed",
                    &[
                        ("producer", "daemon.retention"),
                        ("method", "retention.checkpoint"),
                    ],
                    Some(&error),
                );
            }
            Err(error) => {
                let error = maintenance_join_error("retention checkpoint", &error);
                logging::record(
                    policy,
                    "daemon.retention_checkpoint_failed",
                    &[
                        ("producer", "daemon.retention"),
                        ("method", "retention.checkpoint.join"),
                    ],
                    Some(&error),
                );
            }
        }
        total.accumulate(report);
        if rows > 0 || report.pages_reclaimed > 0 || report.checkpoint_busy {
            logging::record_counts(
                policy,
                "daemon.retention_pruned",
                logging::Counts {
                    events: report.events_deleted.max(0) as u64,
                    pruned_through: report.pruned_through.max(0) as u64,
                    commands: report.commands_deleted.max(0) as u64,
                    writes: report.writes_deleted.max(0) as u64,
                    mail: report.mail_deleted.max(0) as u64,
                    processes: report.processes_deleted.max(0) as u64,
                    pages_reclaimed: report.pages_reclaimed.max(0) as u64,
                    freelist_pages: report.freelist_pages.max(0) as u64,
                    auto_vacuum_mode: report.auto_vacuum_mode.max(0) as u64,
                    wal_frames: report.wal_frames.max(0) as u64,
                    checkpointed_frames: report.checkpointed_frames.max(0) as u64,
                    checkpoint_busy: if report.checkpoint_busy { 1 } else { 0 },
                },
                None,
            );
        }
        let exhausted = report.work_count() - report.pages_reclaimed >= RETENTION_TICK_ROW_BUDGET
            || epoch_start.elapsed() >= RETENTION_TICK_TIME_BUDGET;
        if !exhausted
            || (rows == 0
                && !report.process_scan_more
                && !report.command_scan_more)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    Ok(total)
}

/// Run one retention epoch now: bounded passes under the tick row and
/// time budgets.
async fn run_once(
    store: &crate::rpc_latency::StoreLock,
    readers: &Arc<ProjectionReaders>,
    retention: &RetentionConfig,
    cursor: &mut Option<eliot_store::CommandRetention>,
    policy: &SecretPolicy,
    now: i64,
) -> Result<RetentionReport> {
    use std::time::Instant;

    let start = Instant::now();
    let mut total = RetentionReport::default();
    let mut limit = 16_i64;
    loop {
        if let Some(mut plan) = cursor.take() {
            let readers = Arc::clone(readers);
            *cursor = Some(
                tokio::task::spawn_blocking(move || {
                    plan.discover(&readers, limit)?;
                    Ok::<_, Error>(plan)
                })
                .await
                .map_err(|error| maintenance_join_error("command retention", &error))??,
            );
        }
        let events = retention.events_retention_seconds();
        let processes = retention.processes_seconds;
        let mail = retention.mail_days;
        let batches = crate::common::read_snapshot(readers, move |reader| {
            reader.retention_batches(events, processes, mail, now, limit)
        })
        .await?;
        let mut pass = RetentionReport::default();
        let commands = cursor.as_mut().map(eliot_store::CommandRetention::batch);
        for batch in commands.into_iter().chain(batches) {
            let (partial, wait, hold) = store.apply_timed(batch).await;
            logging::record_debug(
                policy,
                "store.retention_pass",
                &[],
                &[
                    ("lock_wait_us", wait.as_micros() as u64),
                    ("lock_hold_us", hold.as_micros() as u64),
                ],
            );
            accumulate_retention_pass(&mut pass, partial?);
            // Back off before reaching the 10 ms slow-writer threshold.
            // Never interrupt a COMMIT or split a command tree to meet it.
            if hold >= Duration::from_millis(5) {
                limit = (limit / 2).max(1);
                tokio::task::yield_now().await;
            }
        }
        total.accumulate(pass);
        if !pass.command_scan_more {
            *cursor = None;
        }
        if pass.rows_deleted() == 0
            && !pass.process_scan_more
            && !pass.command_scan_more
        {
            break;
        }
        if total.work_count() >= RETENTION_TICK_ROW_BUDGET
            || start.elapsed() >= RETENTION_TICK_TIME_BUDGET
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    Ok(total)
}

/// Merge one operation into the current pass without losing a watermark or a
/// continuation signal contributed by an earlier operation in that pass.
/// Epoch totals continue to use `RetentionReport::accumulate` unchanged.
fn accumulate_retention_pass(total: &mut RetentionReport, batch: RetentionReport) {
    let pruned_through = total.pruned_through.max(batch.pruned_through);
    let command_scan_more = total.command_scan_more || batch.command_scan_more;
    let process_scan_more = total.process_scan_more || batch.process_scan_more;
    total.accumulate(batch);
    total.pruned_through = pruned_through;
    total.command_scan_more = command_scan_more;
    total.process_scan_more = process_scan_more;
}

#[cfg(test)]
#[tokio::test]
async fn retention_bounds_reclaim_without_stopping_logical_batches() {
    crate::register_test_harness_metadata();
    let root = std::env::temp_dir().join(format!("swarm-retention-bound-{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("eliot.db");
    let mut writer = Store::open(&path).unwrap();
    writer.compact_to_incremental().unwrap();
    // More than one logical pass and far more than four pages of live events.
    for _ in 0..64 {
        writer.commit_observe_event(
            None, None, "agent.restart_resume_blocked",
            serde_json::json!({"fixture": "x".repeat(16 * 1024)}), 10,
        ).unwrap();
    }
    let store = crate::rpc_latency::StoreLock::new(writer, ProjectionReaders::new(path));
    let policy = Arc::new(SecretPolicy::default());
    let retention = RetentionConfig { events_seconds: Some(1), ..Default::default() };
    let logical = run_epochs(
        &store, store.readers(), &root, &retention, &policy, 100_000, || false,
    ).await.unwrap();
    assert_eq!(logical.events_deleted, 64);
    assert!(logical.freelist_pages > 4, "{logical:?}");
    assert!((1..=4).contains(&logical.pages_reclaimed), "{logical:?}");
    let idle = run_epochs(
        &store, store.readers(), &root, &retention, &policy, 100_000, || false,
    ).await.unwrap();
    assert_eq!(idle.rows_deleted(), 0);
    assert!((1..=4).contains(&idle.pages_reclaimed), "{idle:?}");
    assert!(idle.freelist_pages > 0, "{idle:?}");
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

//! Bounded retention passes, Store space maintenance and size readback.

use crate::logging;
use eliot_core as core;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_store::{ProjectionReaders, RetentionBatch, RetentionFamily, RetentionReport, Store};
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

/// Bound an explicitly requested maintenance pass. The scheduled sweep
/// processes due batches without restarting exhausted families.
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

// Temporary stand counters. One small lock per operation boundary, never
// held across SQL, await or logging. These are wall times, not CPU or I/O.
#[derive(Clone, Copy)]
enum Sample {
    Sweep,
    Plans,
    Tombstones,
    Writes,
    CommandDiscovery,
    HistoryDiscovery,
    HistoryApply,
    Reclaim,
}

const STAGE_GROUPS: [&str; 8] = [
    "sweep", "plans", "tombstones", "writes", "command_discovery",
    "history_discovery", "history_apply", "reclaim",
];

#[derive(Clone, Copy, serde::Serialize)]
struct StageCount {
    started: u64,
    completed: u64,
    apply_started: u64,
    apply_completed: u64,
    errors: u64,
    empty_discoveries: u64,
    zero_delete_applies: u64,
    deleted: u64,
    elapsed_us: u64,
    apply_elapsed_us: u64,
    writer_wait_us: u64,
    writer_hold_us: u64,
    slow_holds: u64,
    full_sweeps: u64,
}

impl StageCount {
    const ZERO: Self = Self {
        started: 0, completed: 0, apply_started: 0, apply_completed: 0,
        errors: 0, empty_discoveries: 0,
        zero_delete_applies: 0, deleted: 0, elapsed_us: 0,
        apply_elapsed_us: 0, writer_wait_us: 0,
        writer_hold_us: 0, slow_holds: 0, full_sweeps: 0,
    };
}

static STAGE: std::sync::Mutex<[StageCount; STAGE_GROUPS.len()]> =
    std::sync::Mutex::new([StageCount::ZERO; STAGE_GROUPS.len()]);
static STAGE_CLOCK: std::sync::LazyLock<std::time::Instant> =
    std::sync::LazyLock::new(std::time::Instant::now);

fn sample_update(group: Sample, apply: impl FnOnce(&mut StageCount)) {
    let mut counters = STAGE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    apply(&mut counters[group as usize]);
}

fn sample_start(group: Sample) -> std::time::Instant {
    let _ = *STAGE_CLOCK;
    sample_update(group, |row| row.started += 1);
    std::time::Instant::now()
}

fn sample_done(group: Sample, start: std::time::Instant, ok: bool, empty: bool) {
    let elapsed = start.elapsed();
    sample_update(group, |row| {
        row.completed += 1;
        row.errors += u64::from(!ok);
        row.empty_discoveries += u64::from(empty);
        row.elapsed_us += elapsed.as_micros() as u64;
    });
}

fn apply_start(group: Sample) -> std::time::Instant {
    let _ = *STAGE_CLOCK;
    sample_update(group, |row| row.apply_started += 1);
    std::time::Instant::now()
}

fn record_apply(
    group: Sample,
    start: std::time::Instant,
    report: &Result<RetentionReport>,
    wait: Duration,
    hold: Duration,
) {
    let elapsed = start.elapsed();
    sample_update(group, |row| {
        row.apply_completed += 1;
        row.errors += u64::from(report.is_err());
        row.apply_elapsed_us += elapsed.as_micros() as u64;
        row.writer_wait_us += wait.as_micros() as u64;
        row.writer_hold_us += hold.as_micros() as u64;
        row.slow_holds += u64::from(hold >= Duration::from_millis(5));
        if let Ok(report) = report {
            let deleted = report.rows_deleted().max(0) as u64;
            row.zero_delete_applies += u64::from(deleted == 0);
            row.deleted += deleted;
        }
    });
}

pub(crate) fn stage_snapshot(policy: &SecretPolicy) {
    let (mono_us, counts) = {
        let counts = STAGE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        (STAGE_CLOCK.elapsed().as_micros() as u64, *counts)
    };
    let groups: std::collections::BTreeMap<_, _> = STAGE_GROUPS.into_iter().zip(counts).collect();
    logging::record_retention_stage(policy, serde_json::json!({
        "pid": std::process::id(), "mono_us": mono_us, "groups": groups,
        "git_queries": eliot_store::stage_git_query_snapshot(),
    }));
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
    let report = run_sweep(
        store, readers, data_root, retention, policy, now, true, || false,
    )
    .await?;
    crate::work_truth_repo::collect_garbage(data_root).await?;
    Ok(report)
}

/// Drain the existing Store owners without reopening an exhausted family.
/// Age is frozen once per wake. Scheduled work yields between transactions;
/// only an owner's explicit maintenance request uses the one-pass budget.
#[allow(clippy::too_many_arguments, reason = "The explicit maintenance bound and shutdown have different semantics.")]
pub(crate) async fn run_sweep(
    store: &crate::rpc_latency::StoreLock,
    readers: &Arc<ProjectionReaders>,
    data_root: &Path,
    retention: &RetentionConfig,
    policy: &Arc<SecretPolicy>,
    now: i64,
    manual: bool,
    mut stop_requested: impl FnMut() -> bool,
) -> Result<RetentionReport> {
    let sweep_start = sample_start(Sample::Sweep);
    let mut incomplete = true;
    let result = async {
        let mut total = RetentionReport::default();
        if stop_requested() {
            return Ok(total);
        }
        let start = std::time::Instant::now();
        let manual_limit_reached = |report: &RetentionReport| {
            manual && (report.work_count() >= RETENTION_TICK_ROW_BUDGET
                || start.elapsed() >= RETENTION_TICK_TIME_BUDGET)
        };
        let mut history = true;
        let mut history_limit = 16;
        let mut plans = RetentionDrain::new(RetentionFamily::CleanupPlans);
        let mut tombstones = RetentionDrain::new(RetentionFamily::ArtifactTombstones);
        let mut writes = RetentionDrain::new(RetentionFamily::Writes);
        let mut cursor = match retention.commands_days {
            Some(days) => Some(store.begin_command_retention(days, now).await?),
            None => None,
        };
        let mut first_visit = true;
        let remaining = loop {
            if stop_requested() {
                return Ok(total);
            }
            // Always give manual maintenance its first ordinary-history pass.
            // Once closing, do not start another producer batch.
            if first_visit || !manual_limit_reached(&total) {
                plans.step(store, readers, policy, now, &mut total).await?;
                if stop_requested() {
                    return Ok(total);
                }
                if history {
                    let pass = run_history_pass(
                        store, readers, retention, &mut cursor, policy, now, &mut history_limit,
                    )
                    .await?;
                    history = pass.rows_deleted() > 0 || pass.command_scan_more || pass.process_scan_more;
                    total.pruned_through = total.pruned_through.max(pass.pruned_through);
                    total.command_scan_more = pass.command_scan_more;
                    total.process_scan_more = pass.process_scan_more;
                    total.events_deleted += pass.events_deleted;
                    total.commands_deleted += pass.commands_deleted;
                    total.mail_deleted += pass.mail_deleted;
                    total.processes_deleted += pass.processes_deleted;
                    total.processes_examined += pass.processes_examined;
                }
            }
            first_visit = false;
            let closing = manual_limit_reached(&total);
            if stop_requested() {
                return Ok(total);
            }
            // Retiring a plan releases only its plan/item protections. Visit
            // tombstones after that drain, not on every productive plan page.
            // On a bounded owner request, give downstream families one
            // opportunity before returning even if the releaser has more.
            if !plans.pending || closing {
                tombstones.step(store, readers, policy, now, &mut total).await?;
            }
            if stop_requested() {
                return Ok(total);
            }
            // Plan, command, and mail retirement can release receipt pins.
            // The receipt owner visits its due rows after these producers.
            if !(plans.pending || history) || closing {
                writes.step(store, readers, policy, now, &mut total).await?;
            }
            let pending = plans.pending || history || tombstones.pending || writes.pending;
            if !pending || closing {
                break pending;
            }
            tokio::task::yield_now().await;
        };
        if stop_requested() {
            return Ok(total);
        }
        incomplete = remaining;
        let sample = apply_start(Sample::Reclaim);
        let (space, wait, hold) = store.apply_timed(RetentionBatch::reclaim_space()).await;
        record_apply(Sample::Reclaim, sample, &space, wait, hold);
        let space = space?;
        total.pages_reclaimed = space.pages_reclaimed;
        total.freelist_pages = space.freelist_pages;
        total.auto_vacuum_mode = space.auto_vacuum_mode;
        Ok(finish_sweep(data_root, policy, total).await)
    }
    .await;
    let elapsed = sweep_start.elapsed();
    sample_update(Sample::Sweep, |row| {
        row.completed += 1;
        row.errors += u64::from(result.is_err());
        row.elapsed_us += elapsed.as_micros() as u64;
        row.full_sweeps += u64::from(result.is_ok() && !incomplete);
    });
    match &result {
        Ok(report) => record_sweep(policy, report, incomplete),
        Err(error) => logging::record(
            policy,
            "daemon.retention_failed",
            &[
                ("producer", "daemon.retention"),
                ("method", "retention.run"),
            ],
            Some(error),
        ),
    }
    result
}

async fn finish_sweep(
    data_root: &Path,
    policy: &SecretPolicy,
    mut report: RetentionReport,
) -> RetentionReport {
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
    report
}

fn record_sweep(policy: &SecretPolicy, report: &RetentionReport, incomplete: bool) {
    if report.rows_deleted() > 0 || report.pages_reclaimed > 0 || report.checkpoint_busy {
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
                cleanup_plans_deleted: report.cleanup_plans_deleted.max(0) as u64,
                artifact_tombstones_deleted: report.artifact_tombstones_deleted.max(0) as u64,
                sweep_incomplete: u64::from(incomplete),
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
}

struct RetentionDrain {
    family: RetentionFamily,
    pending: bool,
    limit: i64,
}

impl RetentionDrain {
    fn new(family: RetentionFamily) -> Self {
        Self { family, pending: true, limit: 16 }
    }

    async fn step(
        &mut self,
        store: &crate::rpc_latency::StoreLock,
        readers: &Arc<ProjectionReaders>,
        policy: &SecretPolicy,
        now: i64,
        total: &mut RetentionReport,
    ) -> Result<()> {
        if !self.pending {
            return Ok(());
        }
        let (family, limit) = (self.family, self.limit);
        let group = match family {
            RetentionFamily::CleanupPlans => Sample::Plans,
            RetentionFamily::ArtifactTombstones => Sample::Tombstones,
            RetentionFamily::Writes => Sample::Writes,
        };
        let sample = sample_start(group);
        let batch = crate::common::read_snapshot(readers, move |reader| {
            reader.retention_family_batch(family, now, limit)
        })
        .await;
        sample_done(group, sample, batch.is_ok(), matches!(&batch, Ok(None)));
        let Some(batch) = batch? else {
            self.pending = false;
            return Ok(());
        };
        let report = apply_retention_batch(store, policy, batch, &mut self.limit, group).await?;
        // Another sweep can invalidate all prepared keys. Later keys
        // remain durable and are reconsidered on the next wake.
        self.pending = report.rows_deleted() > 0;
        total.cleanup_plans_deleted += report.cleanup_plans_deleted;
        total.artifact_tombstones_deleted += report.artifact_tombstones_deleted;
        total.writes_deleted += report.writes_deleted;
        Ok(())
    }
}

#[track_caller]
fn apply_retention_batch<'a>(
    store: &'a crate::rpc_latency::StoreLock,
    policy: &'a SecretPolicy,
    batch: RetentionBatch<'a>,
    limit: &'a mut i64,
    group: Sample,
) -> impl Future<Output = Result<RetentionReport>> + 'a {
    let sample = apply_start(group);
    let result = store.apply_timed(batch);
    async move {
        let (report, wait, hold) = result.await;
        record_apply(group, sample, &report, wait, hold);
        logging::record_debug(
            policy,
            "store.retention_pass",
            &[],
            &[
                ("lock_wait_us", wait.as_micros() as u64),
                ("lock_hold_us", hold.as_micros() as u64),
            ],
        );
        // Preserve the existing writer quantum; never hold across discovery
        // or shrink another family's batch because this lease was slow.
        if hold >= Duration::from_millis(5) {
            *limit = (*limit / 2).max(1);
            tokio::task::yield_now().await;
        }
        report
    }
}

async fn run_history_pass(
    store: &crate::rpc_latency::StoreLock,
    readers: &Arc<ProjectionReaders>,
    retention: &RetentionConfig,
    cursor: &mut Option<eliot_store::CommandRetention>,
    policy: &SecretPolicy,
    now: i64,
    limit: &mut i64,
) -> Result<RetentionReport> {
    let batch_limit = *limit;
    if let Some(mut plan) = cursor.take() {
        let readers = Arc::clone(readers);
        let sample = sample_start(Sample::CommandDiscovery);
        let discovered = tokio::task::spawn_blocking(move || {
            plan.discover(&readers, batch_limit)?;
            Ok::<_, Error>(plan)
        })
        .await
        .map_err(|error| maintenance_join_error("command retention", &error))
        .and_then(|result| result);
        sample_done(Sample::CommandDiscovery, sample, discovered.is_ok(), false);
        *cursor = Some(discovered?);
    }
    let events = retention.events_retention_seconds();
    let processes = retention.processes_seconds;
    let mail = retention.mail_days;
    let sample = sample_start(Sample::HistoryDiscovery);
    let discovered = crate::common::read_snapshot(readers, move |reader| {
        reader.retention_batches(events, processes, mail, now, batch_limit)
    })
    .await;
    sample_done(
        Sample::HistoryDiscovery,
        sample,
        discovered.is_ok(),
        discovered.as_ref().is_ok_and(|(_, batches)| batches.is_empty()),
    );
    let (pruned_through, batches) = discovered?;
    let mut pass = RetentionReport { pruned_through, ..Default::default() };
    let commands = cursor.as_mut().map(eliot_store::CommandRetention::batch);
    for batch in commands.into_iter().chain(batches) {
        let report = apply_retention_batch(store, policy, batch, limit, Sample::HistoryApply).await?;
        accumulate_retention_pass(&mut pass, report);
    }
    if !pass.command_scan_more {
        *cursor = None;
    }
    Ok(pass)
}

/// Merge one operation into the current pass without losing a watermark or a
/// continuation signal contributed by an earlier operation in that pass.
/// The sweep keeps completed families separate.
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
    let logical = run_sweep(
        &store, store.readers(), &root, &retention, &policy, 100_000, false, || false,
    ).await.unwrap();
    assert_eq!(logical.events_deleted, 64);
    assert!(logical.freelist_pages > 4, "{logical:?}");
    assert!((1..=4).contains(&logical.pages_reclaimed), "{logical:?}");
    let holds = || {
        crate::rpc_latency::RpcLatencies::default()
            .report(&store)
            .store_writer_holds
            .into_iter()
            .map(|hold| (hold.site, hold.hold_us.count))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let counts = || *STAGE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let before_idle = holds();
    let idle_stage_before = counts();
    let idle = run_sweep(
        &store, store.readers(), &root, &retention, &policy, 100_000, false, || false,
    ).await.unwrap();
    assert_eq!(idle.rows_deleted(), 0);
    assert!((1..=4).contains(&idle.pages_reclaimed), "{idle:?}");
    assert!(idle.freelist_pages > 0, "{idle:?}");
    let idle_holds = holds();
    assert_eq!(idle.pruned_through, logical.pruned_through);
    assert!(idle.pruned_through > 0);
    // An empty sweep acquires Mail, ProcessesDisabled, and Reclaim only.
    let idle_acquisitions: u64 = idle_holds.iter()
        .map(|(site, count)| count - before_idle.get(site).unwrap_or(&0))
        .sum();
    assert_eq!(idle_acquisitions, 3, "{idle_holds:?}");
    let idle_stage = counts();
    let i = Sample::Plans as usize;
    assert_eq!(idle_stage[i].empty_discoveries - idle_stage_before[i].empty_discoveries, 1);
    assert_eq!(idle_stage[i].apply_started, idle_stage_before[i].apply_started);
    let i = Sample::HistoryApply as usize;
    let j = Sample::Reclaim as usize;
    assert_eq!(
        idle_stage[i].apply_completed - idle_stage_before[i].apply_completed
            + idle_stage[j].apply_completed - idle_stage_before[j].apply_completed,
        idle_acquisitions,
    );
    let i = Sample::Sweep as usize;
    assert_eq!(idle_stage[i].full_sweeps - idle_stage_before[i].full_sweeps, 1);

    // Exercise the real Store owner and writer from an idle history with
    // several cleanup pages. More plan pages must not multiply history work.
    let empty_plan = |plan_id: String| eliot_core::api::CleanupPlan {
            plan_id,
            created_at: 10,
            items: Vec::new(),
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: Vec::new(),
            truncated: false,
            continuation: None,
    };
    for _ in 0..13 {
        let plan = empty_plan(ulid::Ulid::generate().to_string());
        store.admission().await.retain_cleanup_plan("owner", &plan).unwrap();
    }
    let before_drain = holds();
    let drain_stage_before = counts();
    let drained = run_sweep(
        &store, store.readers(), &root, &retention, &policy, 100_000_000, false, || false,
    ).await.unwrap();
    assert_eq!(drained.cleanup_plans_deleted, 13);
    let drain_stage = counts();
    let i = Sample::Plans as usize;
    assert_eq!(drain_stage[i].deleted - drain_stage_before[i].deleted, 13);
    assert!(drain_stage[i].apply_completed > drain_stage_before[i].apply_completed);
    assert_eq!(drained.rows_deleted(), 13);
    let after = holds();
    for (site, idle_count) in &idle_holds {
        assert_eq!(
            after[site] - before_drain[site],
            idle_count - before_idle.get(site).unwrap_or(&0),
            "{site}",
        );
    }
    let cleanup_holds: u64 = after.iter()
        .filter(|(site, _)| !idle_holds.contains_key(*site))
        .map(|(site, count)| count - before_drain.get(site).unwrap_or(&0))
        .sum();
    assert!(cleanup_holds > 1, "{after:?}");

    // The first several settled plan pages protect only recent receipts. The
    // last page frees the first expired receipt; a premature empty probe
    // must not make this same bounded owner request miss it.
    for n in (0_u128..13).rev() {
        let plan = empty_plan(ulid::Ulid::from_parts(10, n).to_string());
        let applied_at = if n == 12 { 10 } else { 1_000_000_000 };
        let request = eliot_core::api::CleanupApplyRequest {
            id: ulid::Ulid::from_parts(applied_at, n + 20).to_string(),
            plan_id: plan.plan_id.clone(),
            delete_remote: false,
            artifacts: None,
        };
        let mut writer = store.admission().await;
        writer.retain_cleanup_plan("owner", &plan).unwrap();
        writer.begin_cleanup_apply("owner", &request, applied_at as i64, false).unwrap();
    }
    let manual = run_sweep(
        &store, store.readers(), &root, &retention, &policy, 1_000_000_005, true, || false,
    ).await.unwrap();
    assert_eq!(manual.cleanup_plans_deleted, 13);
    assert_eq!(manual.writes_deleted, 1);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

//! Periodic physical-retention maintenance. Each configured wake reloads
//! daemon retention settings and runs bounded epochs through the one Store
//! writer, releasing its mutex between small batches. Pruning is silent and
//! never replays an effect; row and space-reclaim outcomes are logged.

use crate::{common::now_ms, config, daemon::workers::WorkerReporter, logging};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_store::{RetentionReport, Store};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

/// One retention epoch loops bounded passes until a pass deletes nothing
/// or a budget runs out.
pub(crate) const RETENTION_TICK_ROW_BUDGET: i64 = 10_000;
pub(crate) const RETENTION_TICK_TIME_BUDGET: Duration = Duration::from_secs(30);

/// Known provider resets and due probes are serviced within one second.
pub(crate) const PROVIDER_HOLD_INTERVAL: Duration = Duration::from_secs(1);
/// A held or lost session waits at most this long for its successor.
const AUTOMATIC_HANDOFF_INTERVAL: Duration = Duration::from_secs(5);
/// Cadence of the power poll that re-asserts the request while work is in
/// flight and releases it once the Store reads idle.
const POWER_HOLD_INTERVAL: Duration = Duration::from_secs(5);

fn maintenance_join_error(task: &str, error: &tokio::task::JoinError) -> Error {
    let (code, reason) = if error.is_cancelled() {
        (ErrorCode::TaskCancelled, "was cancelled")
    } else {
        (ErrorCode::TaskPanicked, "panicked")
    };
    Error::new(code, format!("{task} task {reason}"))
}

pub(crate) async fn run(
    store: crate::rpc_latency::StoreHandle,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    router: crate::router::Router,
    shutdown: watch::Receiver<bool>,
    reporter: WorkerReporter,
) -> Result<()> {
    router.recover_ended_provider_probes(&shutdown).await?;
    reporter.running("maintenance");
    let reactions_enabled = initial.attention.provider_refusal.enabled;
    tokio::try_join!(
        run_retention(
            store.clone(),
            data_root,
            Arc::clone(&policy),
            initial,
            shutdown.clone()
        ),
        run_power_hold(store.clone(), Arc::clone(&policy), shutdown.clone()),
        run_provider_maintenance(
            store,
            router.clone(),
            Arc::clone(&policy),
            shutdown.clone(),
            reactions_enabled
        ),
        run_harness_check_maintenance(router.clone(), Arc::clone(&policy), shutdown.clone()),
        run_historical_turn_reconciliation(router.clone(), Arc::clone(&policy), shutdown.clone()),
        run_cleanup_inventory_discovery(router.clone(), Arc::clone(&policy), shutdown.clone()),
        run_missing_worktree_reconciliation(router, policy, shutdown),
    )?;
    Ok(())
}

async fn run_cleanup_inventory_discovery(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut cursor = eliot_core::api::PlanContinuation::default();
    while !*shutdown.borrow() {
        let delay = match router.refresh_cleanup_inventory_slice(&mut cursor).await {
            Ok(false) => Duration::from_secs(2),
            Ok(true) => {
                cursor = eliot_core::api::PlanContinuation::default();
                Duration::from_secs(300)
            }
            Err(error) => {
                logging::record(
                    &policy,
                    "daemon.cleanup_inventory_refresh_failed",
                    &[],
                    Some(&error),
                );
                Duration::from_secs(30)
            }
        };
        tokio::select! {
            _ = tokio::time::sleep_until(tokio::time::Instant::now() + delay) => {}
            _ = shutdown.changed() => break,
        }
    }
    Ok(())
}

/// Give each bounded readback page its own worker rather than making it
/// delay command or workspace reconciliation.
async fn run_historical_turn_reconciliation(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut after = None;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        match router
            .reconcile_historical_turn_evidence(after.as_ref())
            .await
        {
            Ok(next) => after = next,
            Err(error) => logging::record(
                &policy,
                "daemon.turn_history_reconciliation_failed",
                &[],
                Some(&error),
            ),
        }
        let delay = if after.is_some() {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(300)
        };
        tokio::select! {
            _ = tokio::time::sleep_until(tokio::time::Instant::now() + delay) => {}
            _ = shutdown.changed() => return Ok(()),
        }
    }
}

/// Maintain post-update checks and retry cleanup before admitting new work.
/// Inventory discovers executable changes at startup and at most hourly.
async fn run_harness_check_maintenance(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut ticker =
        tokio::time::interval(Duration::from_secs(eliot_core::HARNESS_CHECK_TICK_SECS));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut check_tasks = tokio::task::JoinSet::new();
    let mut cleanup_scan = crate::router::HarnessCheckCleanupScan::default();
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let available = eliot_core::HARNESS_CHECK_BATCH_LIMIT
                    .saturating_sub(check_tasks.len());
                let inventory = crate::adhoc::CheckInventory::refresh(&policy).await;
                match router.maintain_harness_checks(available, &inventory, &mut cleanup_scan).await {
                    Ok((started, orphans)) => {
                        for agent_id in orphans {
                            let orphan_router = router.clone();
                            let orphan_shutdown = shutdown.clone();
                            check_tasks.spawn(async move {
                                orphan_router
                                    .retry_harness_check_cleanup(&agent_id, orphan_shutdown)
                                    .await
                            });
                        }
                        for work in started {
                            let drive_router = router.clone();
                            let drive_shutdown = shutdown.clone();
                            check_tasks.spawn(async move {
                                drive_router.drive_harness_check(work, drive_shutdown).await
                            });
                        }
                    }
                    Err(error) => {
                        logging::record(
                            &policy,
                            "daemon.harness_check_maintenance_failed",
                            &[
                                ("producer", "daemon.harness_check_maintenance"),
                                ("method", "harness.check.maintenance"),
                            ],
                            Some(&error),
                        );
                    }
                }
                continue;
            }
            joined = check_tasks.join_next(), if !check_tasks.is_empty() => {
                match joined {
                    Some(Ok(Err(error))) => {
                        logging::record(
                            &policy,
                            "daemon.harness_check_failed",
                            &[
                                ("producer", "daemon.harness_check"),
                                ("method", "harness.check.drive"),
                            ],
                            Some(&error),
                        );
                    }
                    Some(Err(error)) => {
                        let error = maintenance_join_error("harness check", &error);
                        logging::record(
                            &policy,
                            "daemon.harness_check_task_failed",
                            &[
                                ("producer", "daemon.harness_check"),
                                ("method", "harness.check.drive.join"),
                            ],
                            Some(&error),
                        );
                    }
                    _ => {}
                }
                continue;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    while let Some(joined) = check_tasks.join_next().await {
                        if let Ok(Err(error)) = joined {
                            logging::record(&policy, "daemon.harness_check_failed", &[], Some(&error));
                        }
                    }
                    return Ok(());
                }
                continue;
            }
        }
    }
}

/// Keep Windows out of idle sleep while any Agent turn or Task attempt is in
/// flight; a sleeping host freezes native harnesses and their provider streams.
/// Turn starts assert the request synchronously; this poll re-asserts it while
/// work is in flight, which also restores it after a user-initiated sleep, and
/// releases it once the Store reads idle. Other platforms have no daemon
/// power request.
async fn run_power_hold(
    store: crate::rpc_latency::StoreHandle,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    #[cfg(windows)]
    {
        use crate::platform::windows::{refresh_turn_power, turn_power_asserts};
        let mut ticker = tokio::time::interval(POWER_HOLD_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut failing = false;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let seen = turn_power_asserts();
                    let active = store.lock().await.has_active_work();
                    match active.and_then(|active| refresh_turn_power(active, seen)) {
                        Ok(()) => failing = false,
                        Err(error) if !failing => {
                            failing = true;
                            logging::record(&policy, "daemon.power_request_failed", &[], Some(&error));
                        }
                        Err(_) => {}
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                }
            }
        }
    }
    #[cfg(not(windows))]
    {
        let _ = (store, policy, POWER_HOLD_INTERVAL);
        while shutdown.changed().await.is_ok() && !*shutdown.borrow() {}
        Ok(())
    }
}

async fn run_missing_worktree_reconciliation(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut ticker = tokio::time::interval(Duration::from_secs(15));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut after = None;
    let mut in_flight = None;
    let mut evidence_after: Option<String> = None;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                match router.reconcile_retained_command_evidence(evidence_after.as_deref()).await {
                    Ok(next) => evidence_after = next,
                    Err(error) => logging::record(
                        &policy, "daemon.command_evidence_reconciliation_failed", &[], Some(&error),
                    ),
                }
                if let Err(error) = router.reconcile_missing_worktrees(&mut after, &mut in_flight).await {
                    logging::record(&policy, "daemon.missing_worktree_reconciliation_failed", &[], Some(&error));
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
        }
    }
}

async fn run_provider_maintenance(
    store: crate::rpc_latency::StoreHandle,
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
    reactions_enabled: bool,
) -> Result<()> {
    let mut provider_ticker = tokio::time::interval(PROVIDER_HOLD_INTERVAL);
    provider_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut provider_probe_tasks = tokio::task::JoinSet::new();
    let mut handoff_ticker = tokio::time::interval(AUTOMATIC_HANDOFF_INTERVAL);
    handoff_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut held_after_id = 0;
    let mut lost_after_id = 0;
    loop {
        tokio::select! {
            _ = handoff_ticker.tick() => {
                if let Err(error) = router.run_automatic_handoffs(&mut held_after_id, &mut lost_after_id).await {
                    logging::record(&policy, "daemon.automatic_handoffs_failed", &[], Some(&error));
                }
                continue;
            }
            _ = provider_ticker.tick() => {
                let (recovered, writer_faulted) = {
                    let mut store = store.lock().await;
                    let recovered = matches!(store.recover_writer(now_ms()), Ok(true));
                    (recovered, store.is_write_faulted())
                };
                if writer_faulted {
                    continue;
                }
                if recovered {
                    logging::record(&policy, "store.writer_recovered", &[], None);
                    router.signal_launch_arbitration();
                }
                if let Err(error) = router.expire_next_input_contexts().await {
                    logging::record(&policy, "daemon.context_expiry_failed", &[], Some(&error));
                }
                let available = eliot_store::PROVIDER_PROBE_BATCH_LIMIT
                    .saturating_sub(provider_probe_tasks.len());
                let available = if reactions_enabled { available } else { 0 };
                match router.maintain_provider_holds(available).await {
                    Ok(work) => {
                        for work in work {
                            let probe_router = router.clone();
                            let probe_shutdown = shutdown.clone();
                            provider_probe_tasks.spawn(async move {
                                probe_router.finish_provider_probe(work, probe_shutdown).await
                            });
                        }
                    }
                    Err(error) => {
                        logging::record(
                            &policy,
                            "daemon.provider_hold_maintenance_failed",
                            &[
                                ("producer", "daemon.provider_maintenance"),
                                ("method", "provider.hold.maintenance"),
                            ],
                            Some(&error),
                        );
                    }
                }
                if reactions_enabled
                    && let Err(error) = router.notify_provider_attention().await
                {
                    logging::record(&policy, "daemon.provider_notice_failed", &[], Some(&error));
                }
                continue;
            }
            joined = provider_probe_tasks.join_next(), if !provider_probe_tasks.is_empty() => {
                match joined {
                    Some(Ok(Err(error))) => {
                        logging::record(
                            &policy,
                            "daemon.provider_probe_cleanup_failed",
                            &[
                                ("producer", "daemon.provider_probe"),
                                ("method", "provider.probe.cleanup"),
                            ],
                            Some(&error),
                        );
                    }
                    Some(Err(error)) => {
                        let error = maintenance_join_error("provider probe cleanup", &error);
                        logging::record(
                            &policy,
                            "daemon.provider_probe_cleanup_task_failed",
                            &[
                                ("producer", "daemon.provider_probe"),
                                ("method", "provider.probe.cleanup.join"),
                            ],
                            Some(&error),
                        );
                    }
                    _ => {}
                }
                continue;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    while let Some(joined) = provider_probe_tasks.join_next().await {
                        if let Ok(Err(error)) = joined {
                            logging::record(&policy, "daemon.provider_probe_cleanup_failed", &[], Some(&error));
                        }
                    }
                    return Ok(());
                }
                continue;
            }
        }
    }
}

async fn run_retention(
    store: crate::rpc_latency::StoreHandle,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut config = initial;
    let mut interval_seconds = config.retention.maintenance_interval_seconds();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_seconds));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Tokio's first tick is immediate: do one bounded startup pass, then keep
    // the configured cadence for subsequent passes.
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
        }
        if *shutdown.borrow() {
            return Ok(());
        }
        match config::load_daemon_config(&data_root) {
            Ok(reloaded) => {
                let next_interval_seconds = reloaded.retention.maintenance_interval_seconds();
                config = reloaded;
                if next_interval_seconds != interval_seconds {
                    let mut next_ticker =
                        tokio::time::interval(Duration::from_secs(next_interval_seconds));
                    next_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    next_ticker.tick().await;
                    ticker = next_ticker;
                    interval_seconds = next_interval_seconds;
                }
            }
            Err(error) => {
                logging::record(
                    &policy,
                    "daemon.retention_config_rejected",
                    &[],
                    Some(&error),
                );
            }
        }
        // Retention catch-up: while an epoch spends a budget, run another
        // instead of leaving eligible backlog until the next configured wake.
        // Epoch failures are already logged inside; the next wake retries.
        run_epochs(
            &store,
            &data_root,
            &config.retention,
            &policy,
            now_ms(),
            || shutdown.has_changed().is_err() || *shutdown.borrow(),
        )
        .await
        .ok();
        if let Err(error) = crate::work_truth_repo::collect_garbage(&data_root).await {
            logging::record(&policy, "daemon.work_truth_gc_failed", &[], Some(&error));
        }
    }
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

/// Owner-triggered pass (`maintenance.run`): reload the daemon retention
/// settings, then run one bounded epoch, so the call returns inside the
/// client deadline; a larger backlog continues on the configured tick. A
/// rejected reload fails the call so the owner fixes the config instead of
/// pruning under stale windows.
pub(crate) async fn run_now(
    store: &crate::rpc_latency::StoreLock,
    data_root: &Path,
    policy: &Arc<SecretPolicy>,
    now: i64,
) -> Result<RetentionReport> {
    let config = config::load_daemon_config(data_root)?;
    let mut epochs = 0;
    let report = run_epochs(
        store,
        data_root,
        &config.retention,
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
async fn run_epochs(
    store: &crate::rpc_latency::StoreLock,
    data_root: &Path,
    retention: &config::RetentionConfig,
    policy: &Arc<SecretPolicy>,
    now: i64,
    mut stop_requested: impl FnMut() -> bool,
) -> Result<RetentionReport> {
    let mut total = RetentionReport::default();
    loop {
        // Shutdown is checked at the top of every epoch, so a signal
        // arriving during the inter-epoch yield below still stops the
        // wake before another deletion epoch runs.
        if stop_requested() {
            return Ok(total);
        }
        let epoch_start = std::time::Instant::now();
        let mut report = match run_once(store, retention, policy, now).await {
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
                    digests: report.digests_deleted.max(0) as u64,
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
        let exhausted = report.work_count() >= RETENTION_TICK_ROW_BUDGET
            || epoch_start.elapsed() >= RETENTION_TICK_TIME_BUDGET;
        if !exhausted || (rows == 0 && report.pages_reclaimed == 0 && !report.process_scan_more) {
            break;
        }
        tokio::task::yield_now().await;
    }
    Ok(total)
}

/// Run one retention epoch now: bounded passes under the tick row and
/// time budgets.
pub(crate) async fn run_once(
    store: &crate::rpc_latency::StoreLock,
    retention: &config::RetentionConfig,
    policy: &SecretPolicy,
    now: i64,
) -> Result<RetentionReport> {
    use std::time::Instant;

    let start = Instant::now();
    let mut total = RetentionReport::default();
    loop {
        let queued = Instant::now();
        let mut guard = store.lock().await;
        let acquired = Instant::now();
        let pass = guard.prune_retention(
            Some(retention.events_retention_seconds()),
            retention.processes_seconds,
            retention.commands_days,
            retention.mail_days,
            now,
        );
        let held = acquired.elapsed();
        drop(guard);
        logging::record_debug(
            policy,
            "store.retention_pass",
            &[],
            &[
                ("lock_wait_us", (acquired - queued).as_micros() as u64),
                ("lock_hold_us", held.as_micros() as u64),
            ],
        );
        let pass = pass?;
        total.accumulate(pass);
        if pass.rows_deleted() == 0 && pass.pages_reclaimed == 0 && !pass.process_scan_more {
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

//! Supervised periodic maintenance workers and their shutdown loops.

use crate::rpc_latency::StoreChecks as _;
use crate::{
    common::now_ms,
    config, logging,
    maintenance::{maintenance_join_error, run_sweep},
};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

type PendingCatalogues = Arc<tokio::sync::Mutex<Vec<eliot_store::ModelCatalogueArtifact>>>;

/// Cadence for scanning provider resets and due probes.
const PROVIDER_HOLD_INTERVAL: Duration = Duration::from_secs(1);
/// Cadence for discovering automatic handoffs.
const AUTOMATIC_HANDOFF_INTERVAL: Duration = Duration::from_secs(5);
/// Cadence of the power poll that re-asserts the request while work is in
/// flight and releases it once the Store reads idle.
const POWER_HOLD_INTERVAL: Duration = Duration::from_secs(5);
/// Probe Git's auto-GC thresholds independently of the Store retention tick.
const WORK_TRUTH_GC_INTERVAL: Duration = Duration::from_secs(300);

pub(super) async fn run(
    store: crate::rpc_latency::StoreHandle,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    router: crate::router::Router,
    shutdown: watch::Receiver<bool>,
    catalogues: PendingCatalogues,
) -> Result<()> {
    let reactions_enabled = initial.attention.provider_refusal.enabled;
    #[cfg(windows)]
    let legacy_scratch = run_legacy_scratch_import(
        store.clone(),
        data_root.clone(),
        policy.clone(),
        shutdown.clone(),
        Duration::from_secs(initial.retention.maintenance_interval_seconds()),
    );
    #[cfg(not(windows))]
    let legacy_scratch = std::future::ready(Ok(()));
    tokio::try_join!(
        legacy_scratch,
        run_retention(
            store.clone(),
            router.clone(),
            data_root.clone(),
            Arc::clone(&policy),
            initial,
            shutdown.clone(),
            catalogues
        ),
        run_power_hold(store.clone(), Arc::clone(&policy), shutdown.clone()),
        run_provider_maintenance(
            store,
            data_root,
            router.clone(),
            Arc::clone(&policy),
            shutdown.clone(),
            reactions_enabled
        ),
        run_harness_check_maintenance(router.clone(), Arc::clone(&policy), shutdown.clone()),
        run_historical_turn_reconciliation(router.clone(), Arc::clone(&policy), shutdown.clone()),
        run_cleanup_inventory_discovery(router, policy, shutdown),
    )?;
    Ok(())
}

/// Independent of automatic deletion policy and of catalogue retirement.
/// Drain the blocking pass on shutdown. Only failed scans need another pass.
#[cfg(windows)]
async fn run_legacy_scratch_import(
    store: crate::rpc_latency::StoreHandle,
    root: PathBuf,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
    retry: Duration,
) -> Result<()> {
    while !*shutdown.borrow() {
        let store = store.clone();
        let root = root.clone();
        let scan_policy = policy.clone();
        let stop = shutdown.clone();
        let result = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(
                crate::update_backup::import_legacy_runtime_scratch(
                    &root,
                    &store,
                    &scan_policy,
                    &stop,
                ),
            )
        })
        .await
        .map_err(|error| maintenance_join_error("legacy Runtime scratch scan", &error))
        .and_then(|result| result);
        let Err(error) = result else {
            break;
        };
        logging::record(
            &policy,
            "daemon.runtime_scratch_import_failed",
            &[],
            Some(&error),
        );
        tokio::select! {
            _ = tokio::time::sleep_until(tokio::time::Instant::now() + retry) => {}
            _ = shutdown.changed() => break,
        }
    }
    Ok(())
}

async fn run_cleanup_inventory_discovery(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut cursor = eliot_core::api::PlanContinuation::default();
    while !*shutdown.borrow() {
        let delay = match router
            .refresh_cleanup_inventory_slice(&mut cursor)
            .await
        {
            Ok(false) => {
                tokio::task::yield_now().await;
                continue;
            }
            Ok(true) => return Ok(()),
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

/// Run a full pass independently of command and workspace reconciliation.
async fn run_historical_turn_reconciliation(
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    while !*shutdown.borrow() {
        let result = tokio::select! {
            result = router.reconcile_historical_turn_evidence() => result,
            _ = shutdown.changed() => return Ok(()),
        };
        if let Err(error) = result {
            logging::record(
                &policy,
                "daemon.turn_history_reconciliation_failed",
                &[],
                Some(&error),
            );
        }
        tokio::select! {
            _ = tokio::time::sleep_until(tokio::time::Instant::now() + Duration::from_secs(300)) => {}
            _ = shutdown.changed() => return Ok(()),
        }
    }
    Ok(())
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
    // Only boot and the end of a drive can leave an interrupted claim.
    let mut recover_claims = true;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let available = eliot_core::HARNESS_CHECK_BATCH_LIMIT
                    .saturating_sub(check_tasks.len());
                let inventory = crate::adhoc::CheckInventory::refresh(&policy).await;
                match router.maintain_harness_checks(
                    available, &inventory, &mut cleanup_scan, &mut recover_claims,
                ).await {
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
                        // Maintenance can fail after claiming a check but before spawning its drive.
                        recover_claims = true;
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
                // Even a clean return can leave an unrecorded outcome.
                recover_claims = true;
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
                    let active = store.admission().await.has_active_work();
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

async fn run_provider_maintenance(
    store: crate::rpc_latency::StoreHandle,
    data_root: PathBuf,
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
    reactions_enabled: bool,
) -> Result<()> {
    let mut provider_ticker = tokio::time::interval(PROVIDER_HOLD_INTERVAL);
    provider_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut handoff_ticker = tokio::time::interval(AUTOMATIC_HANDOFF_INTERVAL);
    handoff_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Track preparation as well as dispatch. A slow quota read, route check
    // or probe cleanup can overlap later ticks without duplicating its work.
    let mut workers = tokio::task::JoinSet::new();
    let mut probes = std::collections::HashMap::<_, tokio::task::AbortHandle>::new();
    let mut handoffs = std::collections::HashMap::<i64, tokio::task::AbortHandle>::new();
    while !*shutdown.borrow() {
        tokio::select! {
            _ = handoff_ticker.tick() => {
                handoffs.retain(|_, task| !task.is_finished());
                match router.automatic_handoff_sources().await {
                    Ok(sources) => {
                        for source in sources {
                            handoffs.entry(source.agent).or_insert_with(|| {
                                let router = router.clone();
                                let shutdown = shutdown.clone();
                                let policy = Arc::clone(&policy);
                                workers.spawn(async move {
                                    if !*shutdown.borrow()
                                        && let Err(error) = router.admit_automatic_handoff(source).await
                                    {
                                        logging::record(&policy, "daemon.automatic_handoff_failed", &[], Some(&error));
                                    }
                                    Ok(())
                                })
                            });
                        }
                    }
                    Err(error) => logging::record(&policy, "daemon.automatic_handoffs_failed", &[], Some(&error)),
                }
            }
            _ = provider_ticker.tick() => {
                // Each writer lease publishes its final fault state before
                // release. A fault racing this check is picked up next tick.
                let (recovered, writer_faulted) = if store.last_write_faulted() {
                    let mut store = store.admission().await;
                    let recovered = matches!(store.recover_writer(now_ms()), Ok(true));
                    (recovered, store.is_write_faulted())
                } else {
                    (false, false)
                };
                if writer_faulted {
                    continue;
                }
                // A slow writer can finish during marker publication. Report
                // it here without making the watchdog depend on a Store write.
                if data_root.join(super::WRITER_STALL).exists() {
                    let mut admission = store.admission().await;
                    if let Err(error) = super::import_writer_stall(&data_root, &policy, |id, wait, at| {
                        admission.record_daemon_restart_failure(id, wait, at)
                    }) {
                        logging::record(&policy, "daemon.writer_stall_evidence_pending", &[], Some(&error));
                    }
                }
                router.resume_var_writes(recovered);
                if recovered {
                    logging::record(&policy, "store.writer_recovered", &[], None);
                    router.signal_launch_wake();
                    router.signal_task_policy();
                }
                if let Err(error) = router.expire_next_input_contexts().await {
                    logging::record(&policy, "daemon.context_expiry_failed", &[], Some(&error));
                }
                probes.retain(|_, task| !task.is_finished());
                match router.maintain_provider_holds(reactions_enabled).await {
                    Ok(due) => {
                        for (key, work) in due {
                            probes.entry(key.clone()).or_insert_with(|| {
                                let router = router.clone();
                                let shutdown = shutdown.clone();
                                workers.spawn(async move {
                                    router.run_provider_probe(key, work, reactions_enabled, shutdown).await
                                })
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
            }
            Some(joined) = workers.join_next(), if !workers.is_empty() => {
                record_maintenance_result(&policy, joined);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
    while let Some(joined) = workers.join_next().await {
        record_maintenance_result(&policy, joined);
    }
    Ok(())
}

fn record_maintenance_result(
    policy: &SecretPolicy,
    joined: std::result::Result<Result<()>, tokio::task::JoinError>,
) {
    if let Err(error) =
        joined.unwrap_or_else(|error| Err(maintenance_join_error("provider maintenance", &error)))
    {
        logging::record(
            policy,
            "daemon.provider_maintenance_task_failed",
            &[],
            Some(&error),
        );
    }
}

/// Reclaim stale update backups as supervised maintenance after daemon
/// readiness. Filesystem traversal, unlink and directory sync must not run on
/// the async runtime threads that serve status and work.
async fn run_stale_update_backup_sweep(
    data_root: PathBuf,
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
) -> Result<()> {
    let result = tokio::task::spawn_blocking(move || {
        crate::update_backup::discard_stale_update_backups(&data_root, |_| {
            router.try_update_sidecar_cleanup()
        })
    })
    .await;
    match result {
        Ok(Ok(sweep)) => {
            for discard in &sweep.discarded {
                let bytes = discard.bytes.to_string();
                logging::record(
                    &policy,
                    "daemon.stale_update_backup_discarded",
                    &[("update", discard.id.as_str()), ("bytes", bytes.as_str())],
                    None,
                );
            }
            for (id, reason) in &sweep.failed {
                logging::record(
                    &policy,
                    "daemon.stale_update_backup_retained",
                    &[("update", id.as_str()), ("reason", reason.as_str())],
                    None,
                );
            }
        }
        Ok(Err(error)) => logging::record(
            &policy,
            "daemon.stale_update_backup_sweep_failed",
            &[
                ("producer", "daemon.maintenance"),
                ("method", "update_backup.sweep"),
            ],
            Some(&error),
        ),
        Err(error) => {
            let error = maintenance_join_error("stale update backup sweep", &error);
            logging::record(
                &policy,
                "daemon.stale_update_backup_sweep_failed",
                &[
                    ("producer", "daemon.maintenance"),
                    ("method", "update_backup.sweep"),
                ],
                Some(&error),
            );
        }
    }
    Ok(())
}

fn catalogue_reader_exited(process: &eliot_core::ProcessIdentity) -> bool {
    if !matches!(crate::platform::exact_process_alive(process), Ok(false)) {
        return false;
    }
    // Windows readers run in kill-on-close Jobs. A Linux process group
    // can outlive both the daemon and the recorded leader on the same boot.
    #[cfg(target_os = "linux")]
    return crate::platform::unix::host_boot_id().is_ok_and(|boot| {
        boot != process.host_boot_id
            || matches!(
                crate::platform::unix::recorded_process_group_empty(process.pid),
                Ok(true)
            )
    });
    #[cfg(not(target_os = "linux"))]
    true
}

/// Inventory may observe a reader created after publication. Check its
/// binding when reporting and never add discoveries to the boot receipts.
async fn inventory_catalogues(
    plugins: &Path,
    store: &crate::rpc_latency::StoreHandle,
    shutdown: &watch::Receiver<bool>,
) -> Result<()> {
    use crate::platform::script_file::{Directory, cleanup};

    if fs::symlink_metadata(plugins).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
        return Ok(());
    }
    // Discovery must allow current readers to write and close on Windows.
    let scan = Directory::open_for_measurement(plugins)
        .ok()
        .and_then(|parent| {
            let entries = parent.entries().ok()?;
            Some((parent, entries))
        });
    let Some((parent, entries)) = scan else {
        store.admission().await.report_model_catalogue(
            &plugins.to_string_lossy(),
            "model_catalogue_scan_unavailable",
            None,
        )?;
        return Ok(());
    };
    for entry in entries.flatten() {
        if *shutdown.borrow() {
            break;
        }
        let Ok(meta) = parent.entry_metadata(&entry) else {
            continue;
        };
        if !meta.is_dir()
            || meta.file_type().is_symlink()
            || crate::platform::is_reparse_point(&meta)
        {
            continue;
        }
        let path = plugins
            .join(entry.file_name())
            .join(eliot_plugin::protocol::MODEL_READER_DIR);
        if fs::symlink_metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
            continue;
        }
        let identity = Directory::open_for_measurement(&path)
            .and_then(|dir| cleanup::catalogue_identity(&dir))
            .ok();
        let reason = if identity.is_some() {
            "model_catalogue_orphan"
        } else {
            "model_catalogue_scan_unavailable"
        };
        store.admission().await.report_model_catalogue(
            &path.to_string_lossy(),
            reason,
            identity.as_deref(),
        )?;
    }
    Ok(())
}

/// Runs on a blocking worker. Only the frozen receipt can authorize a
/// removal. The Store statement for the plan ends before recursive I/O.
async fn sweep_catalogues(
    data_root: PathBuf,
    inventory: bool,
    store: crate::rpc_latency::StoreHandle,
    catalogues: PendingCatalogues,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    use crate::platform::script_file::cleanup;
    use eliot_store::ModelCatalogueSettlement;

    let mut pending = catalogues.lock().await;
    let plugins = fs::canonicalize(data_root)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "model catalogue root unavailable"))?
        .join("plugins");
    for index in (0..pending.len()).rev() {
        if *shutdown.borrow() {
            return Ok(());
        }
        let row = &pending[index];
        let instance = Path::new(&row.path).parent();
        let settlement = if instance.and_then(Path::parent) != Some(plugins.as_path()) {
            store.admission().await.report_model_catalogue(
                &row.path,
                "model_catalogue_retained",
                None,
            )?;
            ModelCatalogueSettlement::Retained
        } else if !catalogue_reader_exited(&row.process) {
            if inventory {
                store.admission().await.report_model_catalogue(
                    &row.path,
                    "model_catalogue_retained",
                    None,
                )?;
            }
            continue;
        } else if store.admission().await.plan_model_catalogue_removal(row)? {
            let _ = cleanup::remove_model_catalogue_dir(row);
            store
                .admission()
                .await
                .settle_model_catalogue(row, cleanup::confirm_catalogue_absent)?
        } else {
            ModelCatalogueSettlement::Retained
        };
        if matches!(settlement, ModelCatalogueSettlement::Retry) {
            continue;
        }
        let reader = super::catalogue_reader_owner(row)
            .map(|owner| store.read(|s| s.active_scratch(&owner)))
            .transpose()?
            .flatten();
        if let Some(reader) = reader {
            if reader.artifact.state != "orphan" {
                if matches!(settlement, ModelCatalogueSettlement::Removed) {
                    let plan = store
                        .apply(crate::rpc_latency::PlanScratch(&reader))
                        .await?;
                    let outcome = super::remove_catalogue_instance(row, Some(&plan));
                    store.settle_scratch(&plan, outcome).await?;
                } else {
                    store
                        .settle_scratch(
                            &reader,
                            eliot_store::ScratchOutcome::Orphan(
                                "Reader catalogue ownership could not be verified.",
                            ),
                        )
                        .await?;
                }
            }
        } else if matches!(settlement, ModelCatalogueSettlement::Removed) {
            super::remove_catalogue_instance(row, None);
        }
        pending.swap_remove(index);
    }
    if inventory && !*shutdown.borrow() {
        inventory_catalogues(&plugins, &store, &shutdown).await?;
    }
    Ok(())
}

async fn run_retention(
    store: crate::rpc_latency::StoreHandle,
    router: crate::router::Router,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    mut shutdown: watch::Receiver<bool>,
    catalogues: PendingCatalogues,
) -> Result<()> {
    let mut config = initial;
    let mut interval_seconds = config.retention.maintenance_interval_seconds();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_seconds));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut git_gc = tokio::time::interval_at(
        tokio::time::Instant::now() + WORK_TRUTH_GC_INTERVAL,
        WORK_TRUTH_GC_INTERVAL,
    );
    git_gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut recovery = tokio::task::JoinSet::<Result<()>>::new();
    let mut catalogue_sweep = tokio::task::JoinSet::<Result<()>>::new();
    let mut inventory = true;
    let mut stale_backup_sweep = tokio::task::JoinSet::<Result<()>>::new();
    let mut boot = true;
    // Tokio's first tick is immediate: do one bounded startup pass, then keep
    // the configured cadence for subsequent passes.
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            Some(joined) = recovery.join_next(), if !recovery.is_empty() => {
                if let Err(error) = joined
                    .map_err(|error| maintenance_join_error("native custody recovery", &error))
                    .and_then(|result| result)
                {
                    logging::record(&policy, "daemon.custody_recovery_failed", &[], Some(&error));
                }
                continue;
            }
            Some(joined) = stale_backup_sweep.join_next(), if !stale_backup_sweep.is_empty() => {
                record_stale_update_backup_task(&policy, joined);
                continue;
            }
            Some(joined) = catalogue_sweep.join_next(), if !catalogue_sweep.is_empty() => {
                if record_catalogue_sweep(&policy, joined).is_ok() {
                    inventory = false;
                }
                continue;
            }
            _ = git_gc.tick() => {
                if *shutdown.borrow() {
                    break;
                }
                if let Err(error) = crate::work_truth_repo::collect_garbage(&data_root).await {
                    logging::record(&policy, "daemon.work_truth_gc_failed", &[], Some(&error));
                }
                continue;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
        }
        if *shutdown.borrow() {
            break;
        }
        // Reuse the existing maintenance cadence. A slow sweep stays off the
        // runtime threads and never overlaps the prior pass.
        if stale_backup_sweep.is_empty() {
            let data_root = data_root.clone();
            let router = router.clone();
            let policy = Arc::clone(&policy);
            stale_backup_sweep.spawn(async move {
                run_stale_update_backup_sweep(data_root, router, policy).await
            });
        }
        // Inventory once even with no receipts. A slow catalogue sweep must
        // neither overlap its retry nor delay unrelated custody recovery.
        if catalogue_sweep.is_empty() && (inventory || !catalogues.lock().await.is_empty()) {
            let root = data_root.clone();
            let store = store.clone();
            let catalogues = catalogues.clone();
            let shutdown = shutdown.clone();
            catalogue_sweep.spawn_blocking(move || {
                tokio::runtime::Handle::current().block_on(sweep_catalogues(
                    root, inventory, store, catalogues, shutdown,
                ))
            });
        }
        if recovery.is_empty() {
            let router = router.clone();
            let shutdown = shutdown.clone();
            // Boot runs its own pass after accepted command recovery.
            if !boot {
                let router = router.clone();
                recovery.spawn(async move {
                    router.recover_owner_batches().await;
                    Ok(())
                });
            }
            boot = false;
            recovery.spawn(async move {
                tokio::try_join!(
                    router.reconcile_native_sessions(&shutdown),
                    router.recover_ended_provider_probes(&shutdown),
                )?;
                Ok(())
            });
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
        // The sweep drains due work and keeps exhausted families asleep.
        // Failures and newly eligible keys are reconsidered on the next wake.
        run_sweep(
            &store,
            router.projection_readers(),
            &data_root,
            &config.retention,
            &policy,
            now_ms(),
            false,
            || shutdown.has_changed().is_err() || *shutdown.borrow(),
        )
        .await
        .ok();
        // Retention can change the process inventory without a process event.
        // Also re-arm failed reads and waits when no handle could be pinned.
        router.custody_wake().notify_one();
    }
    drain_stale_update_backup_tasks(&mut stale_backup_sweep, &policy).await;
    while let Some(joined) = catalogue_sweep.join_next().await {
        let _ = record_catalogue_sweep(&policy, joined);
    }
    Ok(())
}

fn record_catalogue_sweep(
    policy: &SecretPolicy,
    joined: std::result::Result<Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    joined
        .map_err(|error| maintenance_join_error("model catalogue sweep", &error))
        .and_then(|result| result)
        .inspect_err(|error| {
            logging::record(policy, "daemon.catalogue_sweep_failed", &[], Some(error))
        })
}

fn record_stale_update_backup_task(
    policy: &SecretPolicy,
    joined: std::result::Result<Result<()>, tokio::task::JoinError>,
) {
    if let Err(error) = joined
        .map_err(|error| maintenance_join_error("stale update backup sweep", &error))
        .and_then(|result| result)
    {
        logging::record(
            policy,
            "daemon.stale_update_backup_sweep_failed",
            &[],
            Some(&error),
        );
    }
}

async fn drain_stale_update_backup_tasks(
    tasks: &mut tokio::task::JoinSet<Result<()>>,
    policy: &SecretPolicy,
) {
    while let Some(joined) = tasks.join_next().await {
        record_stale_update_backup_task(policy, joined);
    }
}

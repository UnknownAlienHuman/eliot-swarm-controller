//! Supervised periodic maintenance workers and their shutdown loops.

use crate::{
    common::now_ms,
    config, logging,
    maintenance::{maintenance_join_error, run_sweep},
};
use eliot_core::{Result, SecretPolicy};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::watch;

/// Cadence for recovery and context expiry.
const RECOVERY_INTERVAL: Duration = Duration::from_secs(1);
/// Cadence for discovering automatic handoffs.
const AUTOMATIC_HANDOFF_INTERVAL: Duration = Duration::from_secs(5);
/// Cadence of the power poll that re-asserts the request while work is in
/// flight and releases it once the Store reads idle.
const POWER_HOLD_INTERVAL: Duration = Duration::from_secs(5);

pub(super) async fn run(
    store: crate::store_lock::StoreHandle,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    router: crate::router::Router,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    tokio::try_join!(
        run_retention(
            store.clone(),
            router.clone(),
            data_root.clone(),
            Arc::clone(&policy),
            initial,
            shutdown.clone(),
        ),
        run_power_hold(store.clone(), Arc::clone(&policy), shutdown.clone()),
        run_provider_maintenance(
            store,
            data_root,
            router.clone(),
            Arc::clone(&policy),
            shutdown.clone()
        ),
    )?;
    Ok(())
}

/// Keep Windows out of idle sleep while any Agent turn or Task attempt is in
/// flight; a sleeping host freezes native harnesses and their provider streams.
/// Turn starts assert the request synchronously; this poll re-asserts it while
/// work is in flight, which also restores it after a user-initiated sleep, and
/// releases it once the Store reads idle. Other platforms have no daemon
/// power request.
async fn run_power_hold(
    store: crate::store_lock::StoreHandle,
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
                    let active = store.read(|s| s.has_active_work());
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
    store: crate::store_lock::StoreHandle,
    data_root: PathBuf,
    router: crate::router::Router,
    policy: Arc<SecretPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut recovery_ticker = tokio::time::interval(RECOVERY_INTERVAL);
    recovery_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut handoff_ticker = tokio::time::interval(AUTOMATIC_HANDOFF_INTERVAL);
    handoff_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut workers = tokio::task::JoinSet::new();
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
            _ = recovery_ticker.tick() => {
                // Each writer lease publishes its final fault state before
                // release. A fault racing this check is picked up next tick.
                let (recovered, writer_faulted) = if store.last_write_faulted() {
                    let mut store = store.admission().await;
                    let recovered = matches!(store.write(|s, now| s.recover_writer(now)), Ok(true));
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
                        admission.write(|s, _| s.set_supervisor_wait(&format!("daemon-restart:{id}"),Some(wait),at))
                    }) {
                        logging::record(&policy, "daemon.writer_stall_evidence_pending", &[], Some(&error));
                    }
                }
                if recovered {
                    logging::record(&policy, "store.writer_recovered", &[], None);
                    router.custody_wake().notify_one();
                    router.signal_launch_wake();
                    router.signal_task_policy();
                }
                if let Err(error) = router.expire_next_input_contexts().await {
                    logging::record(&policy, "daemon.context_expiry_failed", &[], Some(&error));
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

async fn run_retention(
    store: crate::store_lock::StoreHandle,
    router: crate::router::Router,
    data_root: PathBuf,
    policy: Arc<SecretPolicy>,
    initial: config::DaemonConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut config = initial;
    let mut interval_seconds = config.retention.maintenance_interval_seconds();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_seconds));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut recovery = tokio::task::JoinSet::<Result<()>>::new();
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
        if recovery.is_empty() {
            // Boot runs its own pass after accepted command recovery.
            if !boot {
                let router = router.clone();
                recovery.spawn(async move {
                    router.recover_owner_batches().await;
                    Ok(())
                });
            }
            boot = false;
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
    Ok(())
}

//! Probe each generation left behind at boot independently. A retained
//! family waits for its OS exit or a change to its Store facts.

use crate::platform::RestartCustody::{self, Closed, Retained};
#[cfg(target_os = "linux")]
use crate::platform::unix::wait_restart_exit;
#[cfg(windows)]
use crate::platform::windows::wait_restart_exit;
use crate::{bus::Bus, logging, restart_capacity, router::Router, store_lock::StoreHandle};
use eliot_core::{Error, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use std::{collections::HashMap, sync::Arc};
use tokio::{
    sync::{broadcast, watch},
    task::JoinSet,
};

pub(super) struct Pass {
    generations: Vec<RetainedGeneration>,
    events: broadcast::Receiver<eliot_core::Event>,
}

pub(super) fn inventory(context: &Reconcile) -> Result<Pass> {
    let events = context.bus.subscribe();
    let mut generations = Vec::<RetainedGeneration>::new();
    loop {
        let after = generations.last().map(|g| g.agent.as_str());
        let page = context
            .store
            .read(|s| s.restart_retained_generations(after))?;
        if page.is_empty() {
            break;
        }
        context.router.register_boot_custody(&page);
        generations.extend(page);
    }
    Ok(Pass {
        generations,
        events,
    })
}

async fn commit_custody(
    context: &Reconcile,
    row: &RetainedGeneration,
    custody: RestartCustody,
) -> RestartCustody {
    let mut store = context.store.admission().await;
    match restart_capacity::commit(&mut store, row, custody) {
        Ok(events) => {
            context.bus.publish(&events);
            context.router.note_events(&events);
            custody
        }
        Err(error) => {
            context.log("daemon.restart_capacity_failed", row, &error);
            Retained {
                missing: "commit_failed",
            }
        }
    }
}

/// A failed probe or retirement keeps this generation reserved.
async fn reconcile(context: &Reconcile, generation: Arc<RetainedGeneration>) -> RestartCustody {
    let custody = restart_capacity::probe_custody(&context.store, Arc::clone(&generation))
        .await
        .unwrap_or_else(|error| {
            context.log("daemon.restart_custody_probe_failed", &generation, &error);
            Retained {
                missing: if error.code == eliot_core::ErrorCode::ProcessCustodyForeign {
                    "custody_namespace_foreign"
                } else {
                    "custody_probe_failed"
                },
            }
        });
    #[cfg(any(windows, target_os = "linux"))]
    if matches!(custody, Closed { .. })
        && let Err(error) = context.router.drain_retired_runtime(&generation).await
    {
        context.log("daemon.runtime_retirement_failed", &generation, &error);
        return Retained {
            missing: "runtime_source_drain_failed",
        };
    }
    custody
}

// The receiver coalesces hints even while a probe is running. Only this
// worker reads, probes and commits its generation, including the first pass.
async fn follow_generation(
    context: Reconcile,
    row: RetainedGeneration,
    mut wake: watch::Receiver<()>,
    first: tokio::sync::mpsc::Sender<()>,
) -> bool {
    let mut row = Arc::new(row);
    let mut first = Some(first);
    loop {
        let custody = reconcile(&context, row.clone()).await;
        // A dead family cannot signal another exit. Retry the release once;
        // a faulted writer wakes custody when it recovers.
        let custody = match commit_custody(&context, &row, custody).await {
            Retained {
                missing: "commit_failed",
            } if matches!(custody, Closed { .. }) && !context.store.last_write_faulted() => {
                commit_custody(&context, &row, custody).await
            }
            settled => settled,
        };
        let initial = first.is_some();
        if initial {
            context.router.settle_boot_custody(
                &row.agent,
                row.generation,
                matches!(custody, Closed { .. }),
            );
            first.take();
        }
        let Retained { missing } = custody else {
            // Boot already waits for the initial probe. Only a later
            // release needs to wake recovery again.
            return !initial;
        };
        #[cfg(any(windows, target_os = "linux"))]
        tokio::select! {
            _ = wake.changed() => {},
            result = wait_restart_exit(&row, missing) => {
                if let Err(error) = &result {
                    context.log("daemon.restart_exit_watch_failed", &row, error);
                }
                if !matches!(result, Ok(true)) {
                    let _ = wake.changed().await;
                }
            }
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = missing;
            let _ = wake.changed().await;
        }
        loop {
            match context
                .store
                .read(|s| s.restart_retained_generation(&row.agent, row.generation))
            {
                Ok(None) => return true,
                Ok(Some(fresh)) => {
                    row = Arc::new(fresh);
                    break;
                }
                Err(error) => {
                    context.log("daemon.restart_capacity_recheck_failed", &row, &error);
                    let _ = wake.changed().await;
                }
            }
        }
    }
}

pub(super) async fn follow(
    context: Reconcile,
    report: Pass,
    mut boot_done: tokio::sync::oneshot::Receiver<bool>,
    probes_done: tokio::sync::oneshot::Sender<()>,
) {
    use broadcast::error::RecvError;
    let Pass {
        generations,
        mut events,
    } = report;
    let mut workers = JoinSet::new();
    let mut wakes = HashMap::new();
    // Closing this channel signals that every worker finished its first probe.
    let (first, mut probes) = tokio::sync::mpsc::channel(1);
    for row in generations {
        let (wake, rx) = watch::channel(());
        let key = (row.agent.clone(), row.generation);
        wakes.insert(key.clone(), wake);
        let worker = follow_generation(context.clone(), row, rx, first.clone());
        workers.spawn(async move { (key, worker.await) });
    }
    drop(first);
    let mut probes_done = Some(probes_done);
    let mut boot_finished = false;
    let mut pending = false;
    let mut scan = JoinSet::<Result<Option<Error>>>::new();
    loop {
        if probes_done.is_none()
            && boot_finished
            && workers.is_empty()
            && !pending
            && scan.is_empty()
        {
            return;
        }
        tokio::select! {
            _ = probes.recv(), if probes_done.is_some() => {
                logging::record(&context.policy, "daemon.capacity_reconciled", &[], None);
                let _ = probes_done.take().unwrap().send(());
                continue;
            }
            result = &mut boot_done, if !boot_finished => {
                boot_finished = true;
                // A failed pass needs a wake, not an immediate rerun.
                if !pending {
                    pending = result.unwrap_or(true);
                    continue;
                }
            }
            Some(result) = workers.join_next(), if !workers.is_empty() => match result {
                Ok((key, released)) => {
                    wakes.remove(&key);
                    if !released { continue; }
                    pending = true;
                }
                Err(error) => context.failure("daemon.restart_capacity_failed",
                    &crate::maintenance::maintenance_join_error("restart reconciliation", &error)),
            },
            event = events.recv() => match event {
                Err(RecvError::Closed) => return,
                Err(RecvError::Lagged(_)) => {
                    for wake in wakes.values() { wake.send_replace(()); }
                    pending = true;
                }
                Ok(event) => {
                    let kind = event.kind.as_str();
                    if matches!(kind, "process.started" | "process.exited" | "process.unknown" |
                        "session.ended" | "agent.stopped" | "agent.lost" | "source.closed" | "capacity.released")
                        && let Some(key) = event.agent.zip(event.generation)
                        && let Some(wake) = wakes.get(&key) {
                            wake.send_replace(());
                        }
                    if !matches!(kind, "capacity.released" | "provider.hold_cleared" | "agent.restart_resume_blocked" |
                        "command.applied" | "command.failed" | "command.rejected" |
                        "command.interrupted" | "command.cancelled") { continue; }
                    pending |= !boot_finished || !scan.is_empty();
                }
            },
            () = context.router.custody_wake().notified() => {
                for wake in wakes.values() { wake.send_replace(()); }
                pending |= !boot_finished || !scan.is_empty();
            }
            Some(result) = scan.join_next(), if !scan.is_empty() => {
                let retry = match result.unwrap_or_else(|e| Err(crate::maintenance::maintenance_join_error("restart agent recovery", &e))) {
                    Ok(retry) => retry.is_some(),
                    Err(error) => {
                        context.failure("daemon.restart_agent_recovery_failed", &error);
                        true
                    }
                };
                // A release during the scan already supplied the wake.
                if !pending {
                    pending = retry;
                    continue;
                }
            }
        }
        if boot_finished && pending && scan.is_empty() {
            pending = false;
            let context = context.clone();
            scan.spawn(async move {
                context
                    .router
                    .recover_restart_agents(HashMap::new(), None)
                    .await
            });
        }
    }
}

#[derive(Clone)]
pub(super) struct Reconcile {
    pub(super) store: StoreHandle,
    pub(super) bus: Bus,
    pub(super) router: Router,
    pub(super) policy: Arc<SecretPolicy>,
}

impl Reconcile {
    fn failure(&self, event: &str, error: &Error) {
        logging::record(&self.policy, event, &[], Some(error));
    }

    fn log(&self, event: &str, generation: &RetainedGeneration, error: &Error) {
        let generation_text = generation.generation.to_string();
        logging::record(
            &self.policy,
            event,
            &[
                ("agent", generation.agent.as_str()),
                ("generation", generation_text.as_str()),
            ],
            Some(error),
        );
    }
}

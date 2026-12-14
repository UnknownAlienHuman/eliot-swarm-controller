//! Restart capacity recovery. A generation that a daemon replacement left
//! `lost` or `stopped` keeps its reservation until a later daemon verifies,
//! outside the Store lock, that its custody closed.
//!
//! Store pages bound each snapshot read. A generation can finish
//! as soon as its own probe and any required retirement have settled.

use crate::platform::RestartCustody::{self, Closed, Retained};
#[cfg(target_os = "linux")]
use crate::platform::unix::wait_restart_exit;
#[cfg(windows)]
use crate::platform::windows::wait_restart_exit;
use crate::{
    bus::Bus, config::OnRestart, logging, restart_capacity, router::Router,
    rpc_latency::StoreHandle,
};
use eliot_core::{Error, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use std::{collections::HashMap, sync::Arc};
use tokio::{sync::broadcast, task::JoinSet};

pub(super) struct Pass {
    generations: Vec<RetainedGeneration>,
    events: broadcast::Receiver<eliot_core::Event>,
    retained: HashMap<String, i64>,
    exits: JoinSet<()>,
}

/// Subscribe before reading the rows. Boot registers every generation
/// before admission opens, so a Resume cannot race its own exit proof.
pub(super) async fn inventory(context: &Reconcile, boot: bool) -> Result<Pass> {
    let events = context.bus.subscribe();
    let mut generations = Vec::<RetainedGeneration>::new();
    loop {
        let after = generations.last().map(|g| g.agent.as_str());
        let page = {
            let store = context.store.readers().snapshot()?;
            store.restart_retained_generations(after)?
        };
        if page.is_empty() {
            break;
        }
        if boot {
            context.router.register_boot_custody(&page);
        }
        generations.extend(page);
    }
    Ok(Pass {
        generations,
        events,
        retained: HashMap::new(),
        exits: JoinSet::new(),
    })
}

pub(super) async fn settle(context: &Reconcile, mut pass: Pass, first_pass: bool) -> Pass {
    let mut probes = JoinSet::new();
    let mut owners = HashMap::new();
    for generation in std::mem::take(&mut pass.generations) {
        let generation = Arc::new(generation);
        let task = probes.spawn(reconcile(context.clone(), generation.clone()));
        owners.insert(task.id(), generation);
    }
    while let Some(result) = probes.join_next_with_id().await {
        let (id, mut custody) = result.unwrap_or_else(|error| {
            let failure =
                crate::maintenance::maintenance_join_error("restart reconciliation", &error);
            context.failure("daemon.restart_capacity_failed", &failure);
            (
                error.id(),
                Retained {
                    missing: "probe_failed",
                },
            )
        });
        let owner = owners.remove(&id).expect("each probe has one generation");
        // Publish in writer order. A refused release (e.g. a still-open
        // source) needs the same wait as any other missing proof.
        {
            let mut store = context.store.admission().await;
            let mut commit = |proof| -> Result<()> {
                let events = restart_capacity::commit(&mut store, &owner, proof)?;
                context.bus.publish(&events);
                context.router.note_events(&events);
                Ok(())
            };
            if let Err(error) = commit(custody) {
                context.log("daemon.restart_capacity_failed", &owner, &error);
                if matches!(custody, Closed { .. }) {
                    custody = Retained {
                        missing: "commit_failed",
                    };
                    if !error.is_persistence_failure()
                        && let Err(error) = commit(custody)
                    {
                        context.log("daemon.restart_wait_failed", &owner, &error);
                    }
                }
            }
        }
        if first_pass {
            context.router.settle_boot_custody(
                &owner.agent,
                owner.generation,
                matches!(custody, Closed { .. }),
            );
        }
        if let Retained { missing } = custody {
            pass.retained.insert(owner.agent.clone(), owner.generation);
            // Every row shares the maintenance wake. An observable birth
            // additionally wakes this same pass immediately, regardless of cause.
            #[cfg(any(windows, target_os = "linux"))]
            {
                let context = context.clone();
                pass.exits.spawn(async move {
                    match wait_restart_exit(&owner, missing).await {
                        Ok(true) => context.router.custody_wake().notify_one(),
                        Ok(false) => {}
                        Err(error) => {
                            context.log("daemon.restart_exit_watch_failed", &owner, &error)
                        }
                    }
                });
            }
        }
    }
    if first_pass {
        logging::record(&context.policy, "daemon.capacity_reconciled", &[], None);
    }
    pass
}

/// A failed probe or retirement keeps this generation reserved.
async fn reconcile(context: Reconcile, generation: Arc<RetainedGeneration>) -> RestartCustody {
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

/// Exits and committed changes are hints only. Rebuild from the same Store
/// inventory and OS readback as boot, including after broadcast lag.
pub(super) async fn follow(context: Reconcile, mut report: Pass, mut resume: bool) {
    use broadcast::error::RecvError;
    while !report.retained.is_empty() || resume {
        tokio::select! {
            event = report.events.recv() => match event {
                Err(RecvError::Closed) => return,
                Err(RecvError::Lagged(_)) => resume = true,
                Ok(event) => {
                    let scoped = event.agent.as_ref().zip(event.generation)
                        .is_some_and(|(agent, generation)| report.retained.get(agent) == Some(&generation));
                    match event.kind.as_str() {
                        "capacity.released" if scoped || resume => resume = true,
                        "provider.hold_cleared" | "daemon.update_cancelled" if resume => {}
                        "process.started" | "process.exited" | "process.unknown"
                            | "session.ended" | "agent.stopped" | "source.closed" if scoped => {}
                        _ => continue,
                    }
                }
            },
            () = context.router.custody_wake().notified() => {}
        }
        // Preserve the receiver, outstanding watches and pending keys on a
        // failed page. The next shared sweep also fires without a live handle.
        let next = match inventory(&context, false).await {
            Ok(pass) => settle(&context, pass, false).await,
            Err(error) => {
                context.failure("daemon.restart_capacity_recheck_failed", &error);
                continue;
            }
        };
        resume |= report
            .retained
            .iter()
            .any(|(agent, generation)| next.retained.get(agent) != Some(generation));
        report = next;
        if resume {
            match context
                .router
                .recover_restart_agents(context.on_restart)
                .await
            {
                Ok(pending) => resume = pending.is_some(),
                Err(error) => context.failure("daemon.restart_agent_recovery_failed", &error),
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Reconcile {
    pub(super) store: StoreHandle,
    pub(super) bus: Bus,
    pub(super) router: Router,
    pub(super) policy: Arc<SecretPolicy>,
    pub(super) on_restart: OnRestart,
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

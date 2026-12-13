//! Restart capacity recovery. A generation that a daemon replacement left
//! `lost` or `stopped` keeps its reservation until a later daemon verifies,
//! outside the Store lock, that its custody closed.
//!
//! Store pages bound the read under the writer lock. A generation can finish
//! as soon as its own probe and any required retirement have settled.

use crate::{
    bus::Bus, config::OnRestart, logging, platform::RestartCustody, restart_capacity,
    router::Router, rpc_latency::StoreHandle,
};
use eliot_core::{Error, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use std::{collections::HashMap, sync::Arc, time::Duration};

const FAST_RECHECK: Duration = Duration::from_secs(2);
const FAST_RECHECK_WINDOW: Duration = Duration::from_secs(30);
const RETAINED_RECHECK: Duration = Duration::from_secs(60);

/// Outcome of one pass over the retained fleet.
#[derive(Debug, Default)]
pub(super) struct PassReport {
    processed: usize,
    /// Store read batches, independent of the number of probes in flight.
    batches: usize,
    max_batch: usize,
    pub(super) retained: usize,
}

pub(super) struct Pass {
    generations: Vec<RetainedGeneration>,
    report: PassReport,
}

/// Freeze generation identities before opening admission. A failed page
/// still fails startup, and no retirement has started when that happens.
pub(super) async fn inventory(context: &Reconcile, first_pass: bool) -> Result<Pass> {
    let mut generations = Vec::new();
    let mut report = PassReport::default();
    loop {
        let after = generations
            .last()
            .map(|g: &RetainedGeneration| g.agent.as_str());
        let page = {
            let store = context.store.lock().await;
            store.restart_retained_generations(after)?
        };
        if page.is_empty() {
            return Ok(Pass {
                generations,
                report,
            });
        }
        if first_pass {
            context.router.register_boot_custody(&page);
        }
        report.processed += page.len();
        report.batches += 1;
        report.max_batch = report.max_batch.max(page.len());
        generations.extend(page);
    }
}

pub(super) async fn settle(context: &Reconcile, pass: Pass, first_pass: bool) -> PassReport {
    let mut report = pass.report;
    let mut probes = tokio::task::JoinSet::new();
    let mut owners = HashMap::new();
    for generation in pass.generations {
        let context = context.clone();
        let key = (generation.agent.clone(), generation.generation);
        let task = probes.spawn(async move { reconcile(&context, generation, first_pass).await });
        if first_pass {
            owners.insert(task.id(), key);
        }
    }
    while let Some(result) = probes.join_next_with_id().await {
        let (id, closed) = match result {
            Ok(result) => result,
            Err(error) => {
                logging::record(
                    &context.policy,
                    "daemon.restart_capacity_failed",
                    &[],
                    Some(&crate::maintenance::maintenance_join_error(
                        "restart reconciliation",
                        &error,
                    )),
                );
                (error.id(), false)
            }
        };
        report.retained += usize::from(!closed);
        if let Some((agent, generation)) = owners.remove(&id) {
            context
                .router
                .settle_boot_custody(&agent, generation, closed);
        }
    }
    if first_pass {
        logging::record(&context.policy, "daemon.capacity_reconciled", &[], None);
        logging::record_debug(
            &context.policy,
            "daemon.capacity_reconciled",
            &[],
            &[
                ("processed", report.processed as u64),
                ("batches", report.batches as u64),
                ("max_batch", report.max_batch as u64),
                ("retained", report.retained as u64),
            ],
        );
    }
    report
}

/// A failed probe or retirement keeps this generation reserved.
async fn reconcile(context: &Reconcile, generation: RetainedGeneration, first_pass: bool) -> bool {
    let generation = Arc::new(generation);
    let custody = restart_capacity::probe_custody(&context.store, Arc::clone(&generation))
        .await
        .unwrap_or_else(|error| {
            context.log("daemon.restart_custody_probe_failed", &generation, &error);
            RestartCustody::Retained {
                missing: if error.code == eliot_core::ErrorCode::ProcessCustodyForeign {
                    "custody_namespace_foreign"
                } else {
                    "custody_probe_failed"
                },
            }
        });
    #[cfg(any(windows, target_os = "linux"))]
    match context
        .router
        .reap_refused_runtime(
            &generation,
            matches!(
                custody,
                RestartCustody::Closed {
                    orphan_possible: false,
                    ..
                }
            ),
            !first_pass,
        )
        .await
    {
        Ok(false) => {}
        Ok(true) => return false,
        Err(error) => {
            context.log("daemon.runtime_retirement_failed", &generation, &error);
            return false;
        }
    }
    let released = matches!(custody, RestartCustody::Closed { .. });
    // Publish in writer order even when probes finish out of scan order.
    let mut store = context.store.lock().await;
    match restart_capacity::commit(&mut store, &generation, custody, first_pass) {
        Ok(events) => {
            context.bus.publish(&events);
            context.router.note_events(&events);
            released
        }
        Err(error) => {
            drop(store);
            context.log("daemon.restart_capacity_failed", &generation, &error);
            false
        }
    }
}

/// Recheck until a full pass retains none. Retry failed page reads on the next tick.
pub(super) async fn recheck(context: Reconcile, mut retry_resume: bool) {
    let fast_until = tokio::time::Instant::now() + FAST_RECHECK_WINDOW;
    loop {
        let delay = if tokio::time::Instant::now() + FAST_RECHECK <= fast_until {
            FAST_RECHECK
        } else {
            RETAINED_RECHECK
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "This bounded wait is owned by the surrounding operation."
        )]
        tokio::time::sleep(delay).await;
        let reconciled = match inventory(&context, false).await {
            Ok(pass) => Ok(settle(&context, pass, false).await),
            Err(error) => Err(error),
        };
        retry_resume |= reconciled
            .as_ref()
            .map_or(true, |report| report.processed > report.retained);
        if retry_resume {
            let resumed = context
                .router
                .recover_restart_agents(context.on_restart)
                .await;
            retry_resume = resumed.as_ref().map_or(true, Option::is_some);
            if let Err(error) = resumed {
                logging::record(
                    &context.policy,
                    "daemon.restart_agent_recovery_failed",
                    &[],
                    Some(&error),
                );
            }
        }
        match reconciled {
            Ok(report) => {
                if report.retained == 0 && !retry_resume {
                    break;
                }
            }
            Err(error) => logging::record(
                &context.policy,
                "daemon.restart_capacity_recheck_failed",
                &[],
                Some(&error),
            ),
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

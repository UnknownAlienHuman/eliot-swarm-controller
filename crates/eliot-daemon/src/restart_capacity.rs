//! Restart capacity recovery. A generation that a daemon replacement left
//! `lost` or `stopped` keeps its reservation until a later daemon verifies,
//! outside the Store lock, that its custody closed.
//!
//! Neither startup nor rechecks ever hold the whole unresolved fleet: one
//! pass reads one Store page at a time with a cursor and reconciles each page
//! in bounded batches, so resident memory stays proportional to one batch.

use crate::{
    bus::Bus,
    common::now_ms,
    config::OnRestart,
    logging,
    platform::{RestartCustody, restart_custody},
    router::Router,
};
use eliot_core::{Error, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use std::{sync::Arc, time::Duration};

const FAST_RECHECK: Duration = Duration::from_secs(2);
const FAST_RECHECK_WINDOW: Duration = Duration::from_secs(30);
const RETAINED_RECHECK: Duration = Duration::from_secs(60);

/// Generations reconciled per batch. Below the Store page size so one page
/// fans out to several batches; the fleet is never materialized.
pub(crate) const RECONCILE_BATCH_SIZE: usize = 32;

/// Outcome of one bounded pass over the retained fleet.
#[derive(Debug, Default)]
pub(crate) struct PassReport {
    /// Retained generations observed across every page.
    pub processed: usize,
    /// Batches reconciled.
    pub batches: usize,
    /// Largest batch held at once; never exceeds [`RECONCILE_BATCH_SIZE`].
    pub max_batch: usize,
    /// Generations still unresolved at the end of the pass.
    pub retained: usize,
}

/// First startup pass: page through every retained generation with a cursor
/// and reconcile each page in bounded batches. Call before IPC bind, so that
/// no generation started by this daemon can be among them.
pub(crate) async fn reconcile_first_pass(context: &Reconcile) -> Result<PassReport> {
    reconcile_pass(context, true).await
}

async fn reconcile_pass(context: &Reconcile, first_pass: bool) -> Result<PassReport> {
    let mut report = PassReport::default();
    let mut after: Option<String> = None;
    loop {
        let page = {
            let store = context.store.lock().await;
            store.restart_retained_generations(after.as_deref())?
        };
        if page.is_empty() {
            break;
        }
        after = page.last().map(|generation| generation.agent.clone());
        report.processed += page.len();
        for batch in page.chunks(RECONCILE_BATCH_SIZE) {
            report.batches += 1;
            report.max_batch = report.max_batch.max(batch.len());
            report.retained += reconcile(context, batch.to_vec(), first_pass).await.len();
        }
    }
    Ok(report)
}

/// Release each generation in one bounded batch whose custody is verified
/// closed and return the rest. A failure for one generation keeps it retained
/// and is logged; it never stops startup or the other generations. The first
/// pass also records why each remaining reservation stays.
pub(crate) async fn reconcile(
    context: &Reconcile,
    pending: Vec<RetainedGeneration>,
    first_pass: bool,
) -> Vec<RetainedGeneration> {
    let mut remaining = Vec::new();
    for generation in pending {
        let custody = async {
            #[cfg(windows)]
            if let Some(namespace) = generation.custody_namespace.as_deref() {
                let store = context.store.lock().await;
                crate::platform::custody::require_local_namespace(&store, Some(namespace))?;
            }
            restart_custody(&generation)
        }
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
            Ok(true) => {
                remaining.push(generation);
                continue;
            }
            Err(error) => {
                context.log("daemon.runtime_retirement_failed", &generation, &error);
                remaining.push(generation);
                continue;
            }
        }
        let now = now_ms();
        let committed = match custody {
            RestartCustody::Closed {
                evidence,
                orphan_possible,
            } => context
                .store
                .lock()
                .await
                .release_restart_closed_generation(
                    &generation.agent,
                    generation.generation,
                    evidence,
                    orphan_possible,
                    now,
                ),
            RestartCustody::Retained { missing } if first_pass => {
                context.store.lock().await.record_restart_capacity_retained(
                    &generation.agent,
                    generation.generation,
                    missing,
                    now,
                )
            }
            RestartCustody::Retained { .. } => Ok(Vec::new()),
        };
        let released = matches!(custody, RestartCustody::Closed { .. });
        match committed {
            Ok(events) => {
                context.bus.publish(&events);
                context.router.note_events(&events);
                if !released {
                    remaining.push(generation);
                }
            }
            Err(error) => {
                context.log("daemon.restart_capacity_failed", &generation, &error);
                remaining.push(generation);
            }
        }
    }
    remaining
}

/// Recheck retained generations until a full bounded pass retains none; Unix
/// plugin groups do not die with the daemon and may exit after it restarts.
/// Each pass re-pages the Store with a cursor instead of holding the fleet,
/// so later passes also converge generations lost after startup. A failed
/// page read is logged and retried on the next tick; it never ends the loop.
pub(crate) async fn recheck(context: Reconcile, mut retry_resume: bool) {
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
        let reconciled = reconcile_pass(&context, false).await;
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

pub(crate) struct Reconcile {
    pub store: crate::rpc_latency::StoreHandle,
    pub bus: Bus,
    pub router: Router,
    pub policy: Arc<SecretPolicy>,
    pub on_restart: OnRestart,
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

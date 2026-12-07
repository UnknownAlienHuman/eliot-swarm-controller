//! Custody observations and Store settlement for retained restart capacity.

use crate::{
    common::now_ms,
    platform::{RestartCustody, restart_custody},
    rpc_latency::StoreHandle,
};
use eliot_core::{Event, Result};
use eliot_store::RetainedGeneration;

/// Verify any required local namespace before probing custody outside the Store lock.
pub(crate) async fn probe_custody(
    store: &StoreHandle,
    generation: &RetainedGeneration,
) -> Result<RestartCustody> {
    #[cfg(windows)]
    if let Some(namespace) = generation.custody_namespace.as_deref() {
        let store = store.lock().await;
        crate::platform::custody::require_local_namespace(&store, Some(namespace))?;
    }
    #[cfg(not(windows))]
    let _ = store;
    restart_custody(generation)
}

/// Release proven-closed capacity or record the reason for first-pass retention.
pub(crate) async fn commit(
    store: &StoreHandle,
    generation: &RetainedGeneration,
    custody: RestartCustody,
    first_pass: bool,
) -> Result<Vec<Event>> {
    let now = now_ms();
    match custody {
        RestartCustody::Closed {
            evidence,
            orphan_possible,
        } => store.lock().await.release_restart_closed_generation(
            &generation.agent,
            generation.generation,
            evidence,
            orphan_possible,
            now,
        ),
        RestartCustody::Retained { missing } if first_pass => {
            store.lock().await.record_restart_capacity_retained(
                &generation.agent,
                generation.generation,
                missing,
                now,
            )
        }
        RestartCustody::Retained { .. } => Ok(Vec::new()),
    }
}

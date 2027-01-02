//! Custody observations and Store settlement for retained restart capacity.

use crate::{
    common::now_ms,
    platform::{RestartCustody, restart_custody},
    store_lock::StoreHandle,
};
use eliot_core::{Event, Result};
use eliot_store::RetainedGeneration;
use std::sync::Arc;

/// Verify any required local namespace before probing custody outside the Store lock.
pub(crate) async fn probe_custody(
    store: &StoreHandle,
    generation: Arc<RetainedGeneration>,
) -> Result<RestartCustody> {
    #[cfg(not(any(windows, target_os = "linux")))]
    let _ = store;
    #[cfg(any(windows, target_os = "linux"))]
    if let Some(namespace) = generation.custody_namespace.as_deref() {
        let store = store.readers().snapshot()?;
        crate::platform::custody::require_local_namespace(&store, Some(namespace))?;
    }
    tokio::task::spawn_blocking(move || restart_custody(&generation))
        .await
        .map_err(|error| crate::maintenance::maintenance_join_error("restart custody", &error))?
}

/// Release proven-closed capacity or record a change in the missing proof.
pub(crate) fn commit(
    store: &mut crate::store_lock::StoreAdmission<'_>,
    generation: &RetainedGeneration,
    custody: RestartCustody,
) -> Result<Vec<Event>> {
    let now = now_ms();
    match custody {
        RestartCustody::Closed {
            evidence,
            orphan_possible,
        } => store.write(|s, _| {
            s.release_restart_closed_generation(
                &generation.agent,
                generation.generation,
                evidence,
                orphan_possible,
                now,
            )
        }),
        RestartCustody::Retained { missing } => store.write(|s, _| {
            s.record_restart_capacity_retained(
                &generation.agent,
                generation.generation,
                missing,
                now,
            )
        }),
    }
}

use super::aggregate::{CachedAggregate, PersistedCatalogue};
use super::models::{ModelRead, ModelsCacheKey};
use super::quota::{QuotaCacheKey, QuotaRead};
use crate::adhoc::DiscoveryFailure;
use eliot_core::api::{HARNESS_READ_TTL_MS, HarnessModelsResponse, HarnessQuotaResponse};
use eliot_core::{Error, ErrorCode, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

/// Maximum cached scopes per read kind.
pub(super) const MAX_CACHED_SCOPES: usize = 32;

/// Serve cached catalogue/quota entries for this long after the native read.
pub(crate) const CATALOG_TTL_MS: u64 = HARNESS_READ_TTL_MS;

pub(super) fn catalog_shutting_down() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "daemon is shutting down and rejects new discovery",
    )
}

pub(super) fn catalog_source_changed() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "model catalogue source changed during refresh",
    )
}

/// Bounded per-scope cache for catalogue and quota readback. Concurrent
/// model cache misses for the same verified source share one native read.
#[derive(Default)]
pub(crate) struct CatalogCache {
    pub(super) models: HashMap<ModelsCacheKey, HarnessModelsResponse>,
    pub(super) model_reads: HashMap<ModelsCacheKey, ModelRead>,
    discovery: HashMap<(String, CatalogDiscoverySource), DiscoveryGate>,
    pub(super) quotas: HashMap<QuotaCacheKey, HarnessQuotaResponse>,
    pub(super) quota_reads: HashMap<QuotaCacheKey, QuotaRead>,
    pub(super) aggregate: Option<Arc<CachedAggregate>>,
    pub(super) seed: Option<PersistedCatalogue>,
    pub(super) aggregate_failure: Option<DiscoveryFailure>,
    pub(super) aggregate_requested_at: Option<Instant>,
    pub(super) auth_revision: u64,
}

#[derive(Hash, PartialEq, Eq)]
pub(super) enum CatalogDiscoverySource {
    Installed,
    Ranked,
    Profile(String, Option<String>),
    Reader(String),
}

pub(super) type DiscoveryGate = Arc<tokio::sync::Mutex<Option<DiscoveryFailure>>>;

impl CatalogCache {
    pub(in crate::router) fn new(root: &std::path::Path) -> Self {
        Self {
            seed: PersistedCatalogue::read(root),
            ..Self::default()
        }
    }

    pub(in crate::router) fn invalidate_auth(&mut self) {
        *self = Self {
            auth_revision: self.auth_revision + 1,
            aggregate_requested_at: self.aggregate_requested_at,
            discovery: std::mem::take(&mut self.discovery),
            ..Self::default()
        };
    }

    pub(super) fn discovery_gate(
        &mut self,
        key: (String, CatalogDiscoverySource),
    ) -> Result<DiscoveryGate> {
        if let Some(gate) = self.discovery.get(&key) {
            return Ok(gate.clone());
        }
        if self.discovery.len() >= MAX_CACHED_SCOPES {
            self.discovery.retain(|_, gate| {
                Arc::strong_count(gate) > 1
                    || gate.try_lock().is_ok_and(|failure| {
                        failure
                            .as_ref()
                            .is_some_and(|failure| Instant::now() < failure.until)
                    })
            });
            if self.discovery.len() >= MAX_CACHED_SCOPES {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "catalogue executable discovery capacity exhausted",
                ));
            }
        }
        let gate = Arc::new(tokio::sync::Mutex::new(None));
        self.discovery.insert(key, gate.clone());
        Ok(gate)
    }
}

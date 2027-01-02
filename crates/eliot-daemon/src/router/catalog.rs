//! Bounded cached catalogue/quota scope derivation for `harness.models`
//! and `harness.quota`.
//!
//! Live cache reuse requires a frozen route verified against the reader's
//! private process environment. Public scope labels contain only route names.

mod aggregate;
mod cache;
mod discovery;
mod models;
mod quota;

pub(super) use aggregate::{AggregateUpdate, CachedAggregate};
pub(crate) use aggregate::{append_failure_message, profile_frozen_selection};
pub(crate) use cache::{CATALOG_TTL_MS, CatalogCache};
pub(crate) use discovery::{canonical_cache_identity, describe_snapshot, external_route};
pub(crate) use models::launch_model_default;
pub(crate) use quota::*;

use crate::router::Router;
use eliot_core::Result;
use serde_json::Value;
use std::time::Instant;

impl Router {
    pub(in crate::router) fn route_profile_snapshot(
        &self,
        harness: &str,
        profile: &str,
    ) -> Result<Value> {
        use crate::adhoc::{AdhocAuth, adhoc_snapshot};
        if profile == crate::adhoc::adhoc_profile_name(harness) {
            adhoc_snapshot(harness, None, None, None, AdhocAuth::Skip, None)
        } else {
            self.resolve_profile_cached(profile)
        }
    }

    pub(in crate::router) async fn freeze_launch_executable(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &mut Value,
        deadline: Instant,
    ) -> Result<()> {
        let selector = snapshot.get("cmd").and_then(Value::as_str);
        let candidate =
            crate::adhoc::resolve_profile_command_until(profile, harness, selector, deadline)
                .await?;
        crate::adhoc::write_profile_command_snapshot(snapshot, candidate)
    }
}

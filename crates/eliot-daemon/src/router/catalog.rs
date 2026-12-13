//! Bounded cached catalogue/quota scope derivation for `harness.models`
//! and `harness.quota`.
//!
//! Live cache reuse requires a frozen route verified against the reader's
//! private process environment. Public scope labels contain only route names.

mod aggregate;
mod cache;
mod discovery;
mod models;
mod qualification;
mod quota;

pub(super) use aggregate::{AggregateUpdate, CachedAggregate};
pub(crate) use aggregate::{append_failure_message, profile_frozen_selection};
pub(crate) use cache::{CATALOG_TTL_MS, CatalogCache};
pub(crate) use discovery::{canonical_cache_identity, describe_snapshot, external_route};
pub(crate) use models::launch_model_default;
pub(crate) use quota::*;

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
use eliot_core::{Error, ErrorCode, Result};
use serde_json::Value;
use std::time::Instant;

impl Router {
    async fn check_cyber_access_program(
        &self,
        mut profile: Value,
        deadline: Instant,
    ) -> Result<()> {
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        let route = crate::config::metadata_route(&profile)?;
        if route.identity.is_none() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Codex model catalogue credential scope could not be verified",
            ));
        }
        self.inner
            .plugin_host
            .qualify_cyber_access_program(profile, route.environment, deadline.into())
            .await
    }

    pub(in crate::router) async fn doctor_cyber_access_program_issues(
        &self,
    ) -> std::collections::BTreeMap<String, String> {
        let deadline = Instant::now() + crate::adhoc::discovery_budget();
        let mut issues = std::collections::BTreeMap::new();
        for name in crate::config::profiles_with_cyber_access_program(&self.inner.data_root) {
            let result = async {
                let mut profile = self.resolve_profile_cached(&name)?;
                let harness = profile["harness"].as_str().ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "the selected profile has no harness",
                    )
                })?;
                let candidate = self
                    .catalog_profile_command(&name, harness, profile["cmd"].as_str(), deadline)
                    .await?;
                crate::adhoc::write_profile_command_snapshot(&mut profile, candidate)?;
                self.check_cyber_access_program(profile, deadline).await
            }
            .await;
            if let Err(error) = result {
                issues.insert(
                    name,
                    self.secret_policy_snapshot()
                        .redact_bounded(&error.message, 512),
                );
            }
        }
        issues
    }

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

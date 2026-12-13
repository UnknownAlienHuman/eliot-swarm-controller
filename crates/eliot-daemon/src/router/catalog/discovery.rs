use super::cache::CatalogDiscoverySource;
use crate::adhoc::DiscoveryFailure;
use crate::router::{Principal, Router, RpcParams, RpcReply, require_owner};
use eliot_core::api::harness::{
    CatalogueProvider, HARNESS_UI_PROTOCOL_VERSION, HarnessProfileField, HarnessUiCapabilities,
    NativeRoute,
};
use eliot_core::api::{
    HarnessCandidate, HarnessCapabilities, HarnessEntry, HarnessListResponse, SUPPORTED_HARNESSES,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use serde::Serialize;
use serde_json::{Value, json};
use std::time::Instant;

impl Router {
    /// Read-only harness installation facts: no model turn, no inference.
    pub(in crate::router) async fn harness_list(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessListResponse>> {
        require_owner(principal)?;
        let request: eliot_core::api::HarnessListRequest = params.decode()?;
        request.validate()?;
        let response = self
            .harness_inventory(Instant::now() + crate::adhoc::DISCOVERY_BUDGET)
            .await?;
        RpcReply::encode_internal(response, "harness list could not be encoded")
    }

    pub(super) async fn harness_inventory(&self, deadline: Instant) -> Result<HarnessListResponse> {
        // Filesystem presence plus bounded `--version` probes is blocking
        // work: run it on the blocking pool so slow native CLIs never stall
        // async command/event service. Ranked candidates are enumerated once
        // and reused for both the entry and candidate list.
        let mut harnesses: Vec<HarnessEntry> =
            crate::adhoc::blocking_discovery(deadline, move || {
                let mut harnesses = Vec::new();
                for harness in SUPPORTED_HARNESSES {
                    let ranked = crate::adhoc::has_ranked_install_candidates(harness);
                    let ranked_candidates = if ranked {
                        crate::adhoc::discover_ranked_candidates(harness, deadline)
                    } else {
                        Vec::new()
                    };
                    let entry = if ranked {
                        crate::adhoc::ranked_installation(harness, &ranked_candidates)
                    } else {
                        crate::adhoc::harness_installation(harness, deadline)
                    };
                    let candidates = (!ranked_candidates.is_empty()).then_some(ranked_candidates);
                    harnesses.push(HarnessEntry {
                        harness: (*harness).to_owned(),
                        installed: entry
                            .get("installed")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        cmd: entry.get("cmd").and_then(Value::as_str).map(str::to_owned),
                        version: entry
                            .get("version")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        code: entry.get("code").and_then(Value::as_str).map(str::to_owned),
                        error: entry
                            .get("error")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        candidates,
                        ui: HarnessCapabilities::for_harness(harness).map(harness_ui),
                    });
                }
                harnesses
            })
            .await?;
        for entry in &mut harnesses {
            if !crate::adhoc::uses_qualified_executable(&entry.harness) {
                continue;
            }
            match crate::adhoc::resolve_qualified_executable(
                &self.inner.store,
                None,
                &entry.harness,
                None,
                deadline,
            )
            .await
            {
                Ok(candidate) => {
                    entry.installed = true;
                    entry.cmd = Some(candidate.cmd);
                    entry.version = candidate.version;
                    entry.error = None;
                    entry.code = None;
                }
                Err(error) => {
                    entry.error = Some(*error.message);
                    entry.code = Some(error.code.as_str().to_owned());
                }
            }
        }
        Ok(HarnessListResponse { harnesses })
    }

    /// Resolve a named profile or an ad-hoc snapshot with its discovered version.
    pub(super) async fn resolve_catalog_snapshot(
        &self,
        harness: &str,
        profile: Option<&str>,
        quota: bool,
        deadline: Instant,
    ) -> Result<(Option<Value>, String, Option<HarnessCandidate>)> {
        if let Some(name) = profile {
            let mut snapshot = self.resolve_profile_cached(name)?;
            crate::config::capture_native_store_inputs(
                &mut snapshot,
                self.inner.stand_store_root.as_deref(),
            )?;
            if snapshot.get("harness").and_then(Value::as_str) != Some(harness) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness does not match the selected profile",
                ));
            }
            let candidate = self
                .catalog_profile_command(name, harness, snapshot["cmd"].as_str(), deadline)
                .await?;
            crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate)?;
            return Ok((Some(snapshot), name.to_owned(), None));
        }
        let (cmd, discovered) = if crate::adhoc::uses_qualified_executable(harness) {
            let candidate = crate::adhoc::resolve_qualified_executable(
                &self.inner.store,
                None,
                harness,
                None,
                deadline,
            )
            .await?;
            (Some(candidate.cmd.clone()), Some(candidate))
        } else if !quota && crate::adhoc::has_ranked_install_candidates(harness) {
            let resolve = crate::adhoc::ranked_reader_executable(harness, deadline);
            match self
                .catalog_discovery(harness, CatalogDiscoverySource::Ranked, deadline, resolve)
                .await
            {
                Ok(candidate) => (Some(candidate.cmd.clone()), Some(candidate)),
                Err(error)
                    if HarnessCapabilities::of(harness).documented_models.is_some()
                        && documented_fallback_eligible(&error) =>
                {
                    return Ok((None, "adhoc".to_owned(), None));
                }
                Err(error) => return Err(error),
            }
        } else {
            let cmd = self
                .catalog_discovery(
                    harness,
                    CatalogDiscoverySource::Installed,
                    deadline,
                    crate::adhoc::discover_cmd_until(harness, deadline),
                )
                .await?;
            (cmd, None)
        };
        let mut snapshot = crate::adhoc::adhoc_snapshot(
            harness,
            None,
            None,
            cmd,
            crate::adhoc::AdhocAuth::Skip,
            None,
        )?;
        if quota
            && let Some(integration) = HarnessCapabilities::of(harness)
                .quota_readback
                .and_then(|readback| readback.adhoc_integration)
        {
            // Named launch routes bind their own integration.
            snapshot["auth_integration"] = Value::from(integration);
        }
        crate::config::capture_native_store_inputs(
            &mut snapshot,
            self.inner.stand_store_root.as_deref(),
        )?;
        Ok((Some(snapshot), "adhoc".to_owned(), discovered))
    }

    pub(super) async fn catalog_profile_command(
        &self,
        label: &str,
        harness: &str,
        cmd: Option<&str>,
        deadline: Instant,
    ) -> Result<HarnessCandidate> {
        if crate::adhoc::uses_qualified_executable(harness) {
            return self
                .resolve_launch_executable(label, harness, cmd, deadline)
                .await;
        }
        self.catalog_discovery(
            harness,
            CatalogDiscoverySource::Profile(label.to_owned(), cmd.map(str::to_owned)),
            deadline,
            crate::adhoc::resolve_profile_command_until(label, harness, cmd, deadline),
        )
        .await
    }

    /// Key the cooldown before resolving the executable, including failures
    /// for which no executable fingerprint can be constructed.
    pub(super) async fn catalog_discovery<T>(
        &self,
        harness: &str,
        source: CatalogDiscoverySource,
        deadline: Instant,
        discover: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let gate = self
            .inner
            .catalog_cache
            .lock_recover()
            .discovery_gate((harness.to_owned(), source))?;
        let mut failure = tokio::time::timeout_at(deadline.into(), gate.lock())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())?;
        if let Some(failure) = failure
            .as_ref()
            .filter(|failure| Instant::now() < failure.until)
        {
            return Err(failure.error.clone());
        }
        let result = discover.await;
        if result
            .as_ref()
            .is_err_and(|error| crate::adhoc::caller_discovery_timed_out(error, deadline))
        {
            return result;
        }
        *failure = result
            .as_ref()
            .err()
            .map(|error| DiscoveryFailure::next(failure.as_ref(), error.clone()));
        result
    }
}

pub(super) fn documented_fallback_eligible(error: &Error) -> bool {
    matches!(error.code.as_str(), "unavailable" | "unsupported")
}

fn harness_ui(capabilities: HarnessCapabilities) -> HarnessUiCapabilities {
    let profile_fields = capabilities
        .profile
        .fields
        .iter()
        .map(|field| HarnessProfileField {
            key: field.key.to_owned(),
            label: field.label.to_owned(),
            values: field
                .values
                .iter()
                .map(|value| (*value).to_owned())
                .collect(),
            use_catalogue_efforts: field.use_catalogue_efforts,
        })
        .collect();
    let catalogue_provider = match capabilities.catalogue_provider {
        CatalogueProvider::Harness => CatalogueProvider::Harness,
        CatalogueProvider::Fixed(provider) => CatalogueProvider::Fixed(provider.to_owned()),
        CatalogueProvider::ModelFamily => CatalogueProvider::ModelFamily,
        CatalogueProvider::ModelPrefix => CatalogueProvider::ModelPrefix,
    };
    HarnessUiCapabilities {
        protocol_version: HARNESS_UI_PROTOCOL_VERSION,
        profile_fields,
        native_subagents_policy: capabilities.profile.native_subagents_policy,
        catalogue_provider,
        native_login: capabilities
            .native_auth
            .is_some_and(|auth| auth.login.is_some()),
        signed_in_probe: capabilities
            .native_auth
            .is_some_and(|auth| auth.signed_in_check.is_some()),
        native_discovery: capabilities.native_discovery,
    }
}

pub(super) fn catalog_source_scope(
    label: &str,
    mut snapshot: Value,
    stand_store_root: Option<&std::path::Path>,
) -> Option<ModelSourceIdentity> {
    crate::config::capture_native_store_inputs(&mut snapshot, stand_store_root).ok()?;
    let route = crate::config::metadata_route(&snapshot).ok()?;
    model_source_identity(
        label,
        &snapshot,
        route.identity.as_deref(),
        &route.environment,
    )
}

pub(super) fn model_source_identity(
    label: &str,
    profile: &Value,
    verified: Option<&str>,
    environment: &Value,
) -> Option<ModelSourceIdentity> {
    let scope = canonical_cache_identity(label, profile, verified, environment)?;
    Some(ModelSourceIdentity {
        scope,
        pinned_route: profile["route_binding"].is_object(),
    })
}

#[derive(PartialEq, Eq, Clone, Hash, Serialize)]
pub(super) struct ModelSourceIdentity {
    pub(super) scope: String,
    pub(super) pinned_route: bool,
}

/// Shared preflight for a quota reader whose frozen route is external or
/// ambiguous. The adapter declaration classifies only the frozen profile
/// and reader environment and returns a nonsecret refusal reason. The daemon
/// applies that refusal before cache access or a provider read, so routing
/// and `harness.quota` share the same decision.
pub(crate) fn external_route(
    harness: &str,
    profile: &Value,
    environment: &Value,
) -> Option<&'static str> {
    HarnessCapabilities::of(harness).external_route?(profile, environment)
}

/// Display the nonsecret `(scope, credential)` pair for a frozen snapshot.
///
/// `profile_label` is the validated profile name, or `adhoc` for daemon
/// defaults. A `None` snapshot covers static harnesses (Claude,
/// Antigravity) that need no native selection. Never reads credential
/// values: only route/binding/integration names and the provider authority.
pub(crate) fn describe_snapshot(
    profile_label: &str,
    harness: &str,
    snapshot: Option<&Value>,
) -> (String, String) {
    let Some(snapshot) = snapshot else {
        return (
            format!("profile:{profile_label} harness:{harness}"),
            "none".to_owned(),
        );
    };
    // The caller verifies the snapshot harness matches; prefer the frozen
    // value so scope always names the route that was actually read.
    let harness = snapshot
        .get("harness")
        .and_then(Value::as_str)
        .unwrap_or(harness);
    let mut scope = format!("profile:{profile_label} harness:{harness}");
    let mut credential = "none".to_owned();
    // Show the account within the public scope field's byte budget.
    if let Some(account) = snapshot
        .get("account")
        .and_then(Value::as_str)
        .filter(|name| !name.trim().is_empty())
    {
        let account = format!(" account:{account}");
        if scope.len() + account.len() <= eliot_core::api::MAX_HARNESS_SCOPE_BYTES {
            scope.push_str(&account);
        }
    }
    match HarnessCapabilities::of(harness).native_route {
        NativeRoute::ResponsesProxy { .. } => {
            match snapshot.get("route_binding").and_then(Value::as_object) {
                Some(binding) => {
                    let name = binding
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("unnamed");
                    scope.push_str(&format!(" route:{name}"));
                    if let Some(base) = binding.get("provider_base_url").and_then(Value::as_str) {
                        scope.push_str(&format!(" provider:{}", endpoint_authority(base)));
                    }
                    credential = binding
                        .get("client_key_env_name")
                        .and_then(Value::as_str)
                        .filter(|name| !name.trim().is_empty())
                        .map_or_else(|| "none".to_owned(), |name| format!("env:{name}"));
                }
                None => {
                    scope.push_str(" route:direct");
                    credential = "ambient".to_owned();
                }
            }
        }
        NativeRoute::AuthIntegration => {
            if let Some(integration) = snapshot
                .get("auth_integration")
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty())
            {
                scope.push_str(&format!(" auth:{integration}"));
                credential = format!("auth:{integration}");
            } else if let Some(provider) = snapshot.get("local_provider") {
                if let Some(id) = provider["id"].as_str() {
                    let suffix = format!(" provider:{id}");
                    if scope.len() + suffix.len() <= eliot_core::api::MAX_HARNESS_SCOPE_BYTES {
                        scope.push_str(&suffix);
                    }
                }
                if provider["api_key_env"].is_string() {
                    credential = "local-provider-env".to_owned();
                }
            } else {
                credential = "native_login".to_owned();
            }
        }
        NativeRoute::FixedCredential(label) => credential = label.to_owned(),
        NativeRoute::Unspecified => {}
    }
    (scope, credential)
}

/// Separate frozen routes using their verified environment identity and
/// the full configured provider endpoint (including path).
pub(crate) fn canonical_cache_identity(
    profile_label: &str,
    snapshot: &Value,
    verified: Option<&str>,
    environment: &Value,
) -> Option<String> {
    let verified = verified?;
    // Effective model pins also affect Claude's inventory. Include only the
    // classified metadata values from the verified reader environment.
    let model_pins = environment
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(name, _)| crate::config::native_model_selector(snapshot, name))
        .collect::<std::collections::BTreeMap<_, _>>();
    let route = json!({
        "label": profile_label,
        "harness": snapshot.get("harness"),
        "account": snapshot.get("account"),
        "auth": snapshot.get("auth_integration"),
        "local_provider": snapshot.get("local_provider"),
        "route": snapshot.get("route_binding"),
        "executable": snapshot.get("cmd"),
        "identity": verified,
        "model_pins": model_pins,
    });
    let digest = eliot_core::canonical_json_sha256(&route).ok()?;
    Some(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Strip a provider base URL to its authority (host with port, no userinfo
/// or path) for scope keys. Pure string slicing; never a network read.
fn endpoint_authority(url: &str) -> &str {
    let after_scheme = url.split("://").nth(1).unwrap_or(url);
    let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
    authority.rsplit('@').next().unwrap_or(authority)
}

use super as catalog;
use super::cache::{
    CATALOG_TTL_MS, CatalogCache, CatalogDiscoverySource, MAX_CACHED_SCOPES, catalog_shutting_down,
    catalog_source_changed,
};
use super::discovery::{ModelSourceIdentity, documented_fallback_eligible, model_source_identity};
use super::quota::quota_fresh;
use crate::adhoc::DiscoveryFailure;
use crate::router::{MODE_OPEN, Principal, Router, RpcParams, RpcReply, now_ms, require_owner};
use eliot_core::api::{
    HarnessCandidate, HarnessCapabilities, HarnessModelsRequest, HarnessModelsResponse,
    ModelsCatalogFailure,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::protocol::ModelCatalogue;
use eliot_plugin::sync::LockExt;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ModelReadMode {
    Serve,
    Refresh,
    Exact,
    Launch,
}

struct ModelReadOptions {
    workspace: Option<String>,
    deadline: Instant,
    mode: ModelReadMode,
}

async fn live_catalogue_until(
    deadline: Instant,
    read: impl Future<Output = Result<ModelCatalogue>>,
) -> Result<ModelCatalogue> {
    if Instant::now() >= deadline {
        return Err(crate::adhoc::discovery_timeout());
    }
    let result = tokio::select! {
        biased;
        () = tokio::time::sleep_until(deadline.into()) => return Err(crate::adhoc::discovery_timeout()),
        result = read => result,
    };
    if Instant::now() >= deadline {
        return Err(crate::adhoc::discovery_timeout());
    }
    result
}

// Allow a complete discovery pass and one scheduler tick before expiry.
pub(super) const CATALOG_REFRESH_LEAD_MS: u64 = 105_000;
pub(super) const NATIVE_CATALOG_TTL_MS: u64 = 90_000;
const WORKSPACE_MODEL_TTL_MS: u64 = 30_000;

impl Router {
    /// The route an existing Agent's `configure` draws from: its frozen
    /// launch snapshot, never the current profile file. The label carries the
    /// exact Agent generation so a later profile edit cannot share its cache
    /// entry. Observed Agents have no Eliot launch route. OpenCode uses the
    /// captured generation to read the live session catalogue.
    fn agent_catalog_snapshot(&self, agent: &str, harness: &str) -> Result<eliot_core::Agent> {
        let agent = self
            .inner
            .store
            .read(|snapshot| snapshot.get_agent(agent))?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent was not found"))?;
        if agent.observe_only || !agent.profile_snapshot.is_object() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "an observed Agent has no Eliot launch route",
            ));
        }
        if agent.harness != harness {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness does not match the selected Agent",
            ));
        }
        Ok(agent)
    }

    /// Read-only native model catalogue for a harness: no model turn, no
    /// inference. Dedicated metadata readers use the harness's own catalogue
    /// and cache by verified route and executable. Claude can fall back to
    /// documented aliases when its native inventory is unavailable.
    pub(in crate::router) async fn harness_models(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessModelsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessModelsResponse>> {
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        require_owner(principal)?;
        let request: HarnessModelsRequest = params.decode()?;
        let mode = if request.workspace.is_some() {
            ModelReadMode::Exact
        } else {
            ModelReadMode::Serve
        };
        let response = self.harness_models_until(request, deadline, mode).await?;
        RpcReply::encode_internal(response, "harness models could not be encoded")
    }

    pub(super) async fn harness_models_until(
        &self,
        request: HarnessModelsRequest,
        deadline: Instant,
        mode: ModelReadMode,
    ) -> Result<HarnessModelsResponse> {
        request.validate()?;
        let harness = request.harness.trim().to_owned();
        if request.workspace.is_some()
            && !HarnessCapabilities::of(&harness).models_workspace_preview
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workspace requires an OpenCode catalogue preview and a valid path",
            ));
        }
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let profile = request.profile.as_deref().map(str::trim);
        let (snapshot, label, discovered, live_identity) = match request.agent.as_deref() {
            Some(agent) => {
                let agent = self.agent_catalog_snapshot(agent, &harness)?;
                let label = format!("{}@{}g{}", agent.profile, agent.id, agent.generation);
                (
                    Some(agent.profile_snapshot),
                    label,
                    None,
                    Some((agent.id, agent.generation, agent.workspace)),
                )
            }
            None => {
                let (snapshot, label, discovered) = self
                    .resolve_catalog_snapshot(&harness, profile, false, deadline)
                    .await?;
                (snapshot, label, discovered, None)
            }
        };
        let response = if let Some((agent, generation, workspace)) =
            live_identity.as_ref().filter(|_| {
                HarnessCapabilities::of(&harness)
                    .manifest_extra_verbs
                    .contains(&"models")
            }) {
            let (scope, credential) =
                catalog::describe_snapshot(&label, &harness, snapshot.as_ref());
            let mut raw = live_catalogue_until(
                deadline,
                self.inner.plugin_host.agent_models(agent, *generation),
            )
            .await?;
            // ACP advertises efforts for the selected model only. Join the
            // other rows by exact ID without widening live model membership.
            // The extra read only fills in efforts: when it fails the live
            // list still answers with the other rows' efforts missing.
            if raw.models.iter().any(|m| !m.default && m.efforts.is_none())
                && let Ok(catalogue) = self
                    .models_for_snapshot(
                        &harness,
                        snapshot,
                        &label,
                        None,
                        ModelReadOptions {
                            workspace: workspace.clone(),
                            deadline,
                            mode: ModelReadMode::Exact,
                        },
                    )
                    .await
            {
                let mut variants: HashMap<_, _> = catalogue
                    .models
                    .into_iter()
                    .map(|m| (m.id, m.efforts))
                    .collect();
                for model in &mut raw.models {
                    if !model.default && model.efforts.is_none() {
                        model.efforts = variants.remove(&model.id).flatten();
                    }
                }
            }
            native_models_response(&harness, "", scope, credential, raw)?
        } else {
            self.models_for_snapshot(
                &harness,
                snapshot,
                &label,
                discovered,
                ModelReadOptions {
                    workspace: request.workspace.clone(),
                    deadline,
                    mode,
                },
            )
            .await?
        };
        if let Some((agent, generation, _)) = live_identity
            && !self
                .inner
                .store
                .read(|snapshot| snapshot.get_agent(&agent))?
                .is_some_and(|agent| agent.generation == generation)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Agent generation changed during its model read",
            ));
        }
        request.validate_response(&response)?;
        Ok(response)
    }

    pub(in crate::router) async fn resolve_launch_selection(
        &self,
        harness: &str,
        profile: &str,
        snapshot: &mut Value,
        launch: &eliot_core::api::LaunchCommandArgs,
        deadline: Instant,
    ) -> Result<()> {
        use eliot_core::api::harness::LaunchModelScope;
        use eliot_core::api::native_profile::NativeProfileInput;

        let model = launch.selected_model();
        if !launch.has_selection() {
            return Ok(());
        }
        let capabilities = eliot_core::api::harness::ProfileCapabilities::of(harness);
        let scope = capabilities.launch_model_scope;
        if matches!(scope, LaunchModelScope::Unsupported) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "this harness does not support named launch model or effort selection",
            ));
        }
        if launch.profile_model.is_some() {
            // The compatibility field keeps its original saved-list bound.
            eliot_core::api::LaunchCommandArgs::check_model_bound(
                snapshot,
                launch.profile_model.as_deref(),
            )?;
        }
        if let Some(model) = model {
            if let Some(validate) = capabilities.named_profile.and_then(|mapping| mapping.model) {
                validate(model).map_err(|error| Error::new(error.code, error.reason))?;
            }
            if let LaunchModelScope::Check(stays_on_route) = scope {
                let saved = NativeProfileInput {
                    model: snapshot["model"].as_str(),
                    local_provider: snapshot.get("local_provider"),
                    ..Default::default()
                };
                if !stays_on_route(&saved, model)? {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "requested model would change the saved provider route",
                    ));
                }
            }
        }
        if let Some(effort) = launch.effort.as_deref() {
            crate::adhoc::validate_adhoc_effort(harness, effort)?;
        }
        // Use the existing verified profile-scoped read. The Codex metadata
        // reader strips the route credential and the cache binds the route.
        let catalogue = self
            .launch_catalogue(harness, snapshot.clone(), profile, deadline)
            .await?;
        resolve_profile_pair(snapshot, launch, &catalogue)
    }

    pub(in crate::router) async fn launch_catalogue(
        &self,
        harness: &str,
        snapshot: Value,
        label: &str,
        deadline: Instant,
    ) -> Result<HarnessModelsResponse> {
        self.models_for_snapshot(
            harness,
            Some(snapshot),
            label,
            None,
            ModelReadOptions {
                workspace: None,
                deadline,
                mode: ModelReadMode::Launch,
            },
        )
        .await
    }

    async fn models_for_snapshot(
        &self,
        harness: &str,
        snapshot: Option<Value>,
        label: &str,
        discovered: Option<HarnessCandidate>,
        options: ModelReadOptions,
    ) -> Result<HarnessModelsResponse> {
        let ModelReadOptions {
            workspace,
            deadline,
            mode,
        } = options;
        let (scope, credential) = catalog::describe_snapshot(label, harness, snapshot.as_ref());
        let documented_models = HarnessCapabilities::of(harness).documented_models;
        let read = async {
            let mut profile = snapshot.ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "native model catalogue executable was not discovered",
                )
            })?;
            let route = crate::config::metadata_route(&profile)?;
            let unverified = || {
                Error::new(
                    ErrorCode::Unavailable,
                    documented_models
                        .map_or("model catalogue source could not be verified", |models| {
                            models.unverified_route
                        }),
                )
            };
            if route.identity.is_none() {
                return Err(unverified());
            }
            let workspace = if let Some(path) = workspace {
                Some(
                    crate::adhoc::blocking_discovery(deadline, move || {
                        let input = std::path::Path::new(&path);
                        if !input.is_absolute() || !input.is_dir() {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "model preview workspace must be an existing absolute directory",
                            ));
                        }
                        let root = input.canonicalize().map_err(|_| {
                            Error::new(
                                ErrorCode::Unavailable,
                                "model preview workspace could not be verified",
                            )
                        })?;
                        let native_path = root.to_str().map(str::to_owned).unwrap_or(path);
                        Ok((root, native_path))
                    })
                    .await??,
                )
            } else {
                None
            };
            let (workspace_key, workspace) = workspace.unzip();
            let cmd = profile["cmd"].as_str().unwrap_or(harness);
            let candidate = match discovered {
                Some(candidate) => candidate,
                None => {
                    self.catalog_discovery(
                        harness,
                        CatalogDiscoverySource::Reader(cmd.to_owned()),
                        deadline,
                        crate::adhoc::resolve_profile_command_until(
                            label,
                            harness,
                            Some(cmd),
                            deadline,
                        ),
                    )
                    .await?
                }
            };
            let cmd = candidate.cmd;
            let executable = crate::adhoc::VersionKey::read(&cmd).ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "model catalogue executable was not found",
                )
            })?;
            profile["cmd"] = Value::String(cmd.clone());
            let cache_key = ModelsCacheKey {
                scope: model_source_identity(
                    label,
                    &profile,
                    route.identity.as_deref(),
                    &route.environment,
                )
                .ok_or_else(unverified)?,
                executable,
                auth_revision: self.inner.catalog_cache.lock_recover().auth_revision,
                workspace: workspace_key,
            };
            let host = self.inner.plugin_host.clone();
            let router = self.clone();
            let harness = harness.to_owned();
            let scope = scope.clone();
            let credential = credential.clone();
            let route_pinned = cache_key.scope.pinned_route;
            let read = move |read_deadline: Instant, reader_key| async move {
                let source = if workspace.is_some() {
                    "workspace"
                } else {
                    "profile"
                };
                crate::logging::record(
                    &router.secret_policy_snapshot(),
                    "catalog.source_read_started",
                    &[("harness", &harness), ("source", source)],
                    None,
                );
                let raw = host
                    .models(
                        profile,
                        route.environment,
                        workspace,
                        reader_key,
                        read_deadline.into(),
                    )
                    .await?;
                let mut response = native_models_response(&harness, &cmd, scope, credential, raw)?;
                if source == "workspace" {
                    response.ttl_ms = WORKSPACE_MODEL_TTL_MS;
                } else if !route_pinned {
                    response.ttl_ms = NATIVE_CATALOG_TTL_MS;
                }
                response.validate()?;
                Ok(response)
            };
            self.coalesced_models_read(cache_key, deadline, mode, read)
                .await
        }
        .await;
        match read {
            Ok(response) => Ok(response),
            Err(error) => {
                self.note_harness_auth_required(harness, Some(error.code.as_str()))
                    .await;
                if let Some(documented) =
                    documented_models.filter(|_| documented_fallback_eligible(&error))
                {
                    Ok(alias_fallback(harness, documented, scope, credential))
                } else {
                    Err(error)
                }
            }
        }
    }

    async fn coalesced_models_read<F>(
        &self,
        key: ModelsCacheKey,
        wait_deadline: Instant,
        mode: ModelReadMode,
        read: impl FnOnce(Instant, String) -> F,
    ) -> Result<HarnessModelsResponse>
    where
        F: Future<Output = Result<HarnessModelsResponse>> + Send + 'static,
    {
        let mut result = {
            let mut cache = self.inner.catalog_cache.lock_recover();
            let now = now_ms();
            let cached = cache.models.get(&key);
            let tracked = key.scope.pinned_route;
            let lead = match mode {
                ModelReadMode::Refresh if tracked => CATALOG_REFRESH_LEAD_MS,
                ModelReadMode::Refresh => NATIVE_CATALOG_TTL_MS / 3,
                _ => 0,
            };
            let failure = cache
                .model_reads
                .get(&key)
                .and_then(|read| read.failure.clone());
            if failure.is_none()
                && let Some(hit) = cached.filter(|entry| {
                    quota_fresh(entry.fetched_at_ms, entry.ttl_ms.saturating_sub(lead), now)
                })
            {
                return Ok(hit.clone());
            }
            let stale = cached
                .filter(|_| mode == ModelReadMode::Serve && tracked)
                .filter(|_| {
                    failure
                        .as_ref()
                        .is_none_or(|failure| stale_after_failure(&failure.error))
                })
                .cloned()
                .map(|response| stale_models(response, failure.as_ref()));
            if let Some(failure) = &failure
                && Instant::now() < failure.until
            {
                return stale.ok_or_else(|| failure.error.clone());
            }
            let result = match cache.model_reads.get(&key).and_then(ModelRead::in_flight) {
                Some(in_flight) => in_flight,
                None => {
                    if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                        return Err(catalog_shutting_down());
                    }
                    if !cache.reserve_model_read(&key) {
                        return Err(Error::new(
                            ErrorCode::Busy,
                            "model catalogue refresh capacity exhausted",
                        ));
                    }
                    // A late close can outlive the cache entry. Let the host recheck
                    // that exact reader before admitting another for the same key.
                    let reader_key = serde_json::to_string(&key).map_err(|_| {
                        Error::new(ErrorCode::Internal, "cannot encode model reader key")
                    })?;
                    let (publish, result) = watch::channel(None);
                    cache.model_reads.insert(
                        key.clone(),
                        ModelRead {
                            running: Some(result.clone()),
                            failure: failure.clone(),
                        },
                    );
                    let router = self.clone();
                    let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
                    let read = read(deadline, reader_key);
                    // Own the read through native cleanup even if any caller drops
                    // its wait. The plugin host still tracks it for daemon shutdown.
                    tokio::spawn(async move {
                        let result = if router.inner.mode.load(Ordering::SeqCst) == MODE_OPEN {
                            read.await
                        } else {
                            Err(catalog_shutting_down())
                        }
                        .and_then(|response| {
                            if !key.executable.is_current() {
                                return Err(catalog_source_changed());
                            }
                            Ok(response)
                        });
                        let mut cache = router.inner.catalog_cache.lock_recover();
                        if cache.auth_revision != key.auth_revision {
                            publish.send_replace(Some(Err(catalog_source_changed())));
                            return;
                        }
                        cache.model_reads.remove(&key);
                        if let Ok(response) = &result {
                            cache.insert_models(key.clone(), response.clone());
                        } else if let Err(error) = &result
                            && !crate::adhoc::caller_discovery_timed_out(error, deadline)
                        {
                            cache.model_reads.insert(
                                key,
                                ModelRead {
                                    running: None,
                                    failure: Some(DiscoveryFailure::next(
                                        failure.as_ref(),
                                        error.clone(),
                                    )),
                                },
                            );
                        }
                        publish.send_replace(Some(result));
                    });
                    result
                }
            };
            if let Some(stale) = stale {
                return Ok(stale);
            }
            result
        };
        let settled =
            tokio::time::timeout_at(wait_deadline.into(), result.wait_for(Option::is_some))
                .await
                .map_err(|_| crate::adhoc::discovery_timeout())?;
        settled
            .ok()
            .and_then(|result| result.as_ref().cloned())
            .unwrap_or_else(|| {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "shared model catalogue reader stopped",
                ))
            })
    }
}

/// Resolve the whole pair before freezing it. A model-only override still
/// carries the saved effort, and an effort-only override keeps the pinned default.
fn resolve_profile_pair(
    snapshot: &mut Value,
    launch: &eliot_core::api::LaunchCommandArgs,
    catalogue: &HarnessModelsResponse,
) -> Result<()> {
    let effective_model = launch
        .selected_model()
        .or_else(|| snapshot["model"].as_str())
        .or_else(|| snapshot["daemon_model"].as_str())
        .or(catalogue.default.as_deref());
    if catalogue.catalogue == "aliases" {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "the saved profile's native catalogue could not be verified",
        ));
    }
    let entry = catalogue
        .models
        .iter()
        .find(|entry| Some(entry.id.as_str()) == effective_model)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownModel,
                "selected model is absent from the saved profile's catalogue",
            )
        })?;
    if let Some(effort) = launch
        .effort
        .as_deref()
        .or_else(|| snapshot["effort"].as_str())
        && !entry
            .efforts
            .as_ref()
            .is_some_and(|efforts| efforts.iter().any(|allowed| allowed == effort))
    {
        return Err(Error::new(
            ErrorCode::UnsupportedEffort,
            "selected effort is absent from the model's catalogue entry",
        ));
    }
    launch.freeze_saved_selectors(snapshot);
    Ok(())
}

pub(super) fn stale_after_failure(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "unavailable" | "unsupported" | "timeout"
    )
}

fn stale_models(
    mut response: HarnessModelsResponse,
    failure: Option<&DiscoveryFailure>,
) -> HarnessModelsResponse {
    response.stale = true;
    response.refresh_failure =
        failure.map(|failure| ModelsCatalogFailure::from_error(&response.harness, &failure.error));
    response
}

/// Daemon-owned launch default for an omitted model, decided over the
/// daemon's own cached `harness.models` entry. Codex launches the native
/// `isDefault` id; Muse defers to the server default (the marker is
/// display-only), so an omitted Muse model resolves to no frozen value and
/// only an empty catalogue refuses. Explicit models pass to the plugins.
pub(crate) fn launch_model_default(
    harness: &str,
    response: &HarnessModelsResponse,
) -> Result<Option<String>> {
    match HarnessCapabilities::of(harness).launch_default_policy {
        eliot_core::api::harness::LaunchDefaultPolicy::NativeMarkedDefault => {
            match response.default.clone() {
                Some(model) => Ok(Some(model)),
                None => Err(
                    eliot_plugin::start_classification::harness_unavailable_model(
                        harness,
                        "model_list",
                        "Codex model/list reported no default model; use an explicit model",
                    ),
                ),
            }
        }
        eliot_core::api::harness::LaunchDefaultPolicy::OmitForServerDefault => {
            if response.models.is_empty() {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "Muse model catalogue (source {}, {} models) names no default model; use an explicit model",
                        response.catalogue,
                        response.models.len()
                    ),
                ));
            }
            Ok(None)
        }
        eliot_core::api::harness::LaunchDefaultPolicy::None => Ok(None),
    }
}

fn alias_fallback(
    harness: &str,
    documented: eliot_core::api::harness::DocumentedModelCatalog,
    scope: String,
    credential: String,
) -> HarnessModelsResponse {
    HarnessModelsResponse {
        harness: harness.to_owned(),
        catalogue: "aliases".to_owned(),
        models: (documented.entries)(),
        default: None,
        note: Some(documented.note.to_owned()),
        scope,
        fetched_at_ms: now_ms(),
        ttl_ms: CATALOG_TTL_MS,
        stale: false,
        refresh_failure: None,
        credential,
        configure: eliot_core::api::ConfigureSupport::from_capabilities(
            harness,
            HarnessCapabilities::for_harness(harness),
        ),
    }
}

fn native_models_response(
    harness: &str,
    cmd: &str,
    scope: String,
    credential: String,
    raw: ModelCatalogue,
) -> Result<HarnessModelsResponse> {
    let entries = raw.models;
    if let Some(documented) = HarnessCapabilities::of(harness).documented_models
        && entries.is_empty()
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            documented.empty_native_inventory,
        ));
    }
    let default = raw.default;
    // Adapters own vendor-specific view notes; the daemon supplies only the
    // shared default presentation when an adapter declares no callback.
    let (catalogue, mut note) = HarnessCapabilities::of(harness)
        .model_catalogue_presentation
        .map(|present| present(cmd, raw.provenance, entries.is_empty(), default.as_deref()))
        .unwrap_or(("native", None));
    if raw.degraded {
        let warning = "Partial catalogue: some native metadata was ignored.";
        note = Some(note.map_or_else(|| warning.to_owned(), |note| format!("{note} {warning}")));
    }
    Ok(HarnessModelsResponse {
        harness: harness.to_owned(),
        catalogue: catalogue.to_owned(),
        models: entries,
        default,
        note,
        scope,
        fetched_at_ms: now_ms(),
        ttl_ms: CATALOG_TTL_MS,
        stale: false,
        refresh_failure: None,
        credential,
        configure: eliot_core::api::ConfigureSupport::from_capabilities(
            harness,
            HarnessCapabilities::for_harness(harness),
        ),
    })
}

pub(super) struct ModelRead {
    running: Option<watch::Receiver<Option<Result<HarnessModelsResponse>>>>,
    failure: Option<DiscoveryFailure>,
}

impl ModelRead {
    fn in_flight(&self) -> Option<watch::Receiver<Option<Result<HarnessModelsResponse>>>> {
        self.running
            .as_ref()
            .filter(|read| read.has_changed().is_ok())
            .cloned()
    }
}

#[derive(Clone, Hash, PartialEq, Eq, serde::Serialize)]
pub(super) struct ModelsCacheKey {
    scope: ModelSourceIdentity,
    executable: crate::adhoc::VersionKey,
    auth_revision: u64,
    workspace: Option<std::path::PathBuf>,
}

impl CatalogCache {
    fn reserve_model_read(&mut self, key: &ModelsCacheKey) -> bool {
        if self.model_reads.contains_key(key) || self.model_reads.len() < MAX_CACHED_SCOPES {
            return true;
        }
        let evict = self
            .model_reads
            .iter()
            .filter(|(_, read)| {
                read.in_flight().is_none()
                    && read
                        .failure
                        .as_ref()
                        .is_none_or(|failure| Instant::now() >= failure.until)
            })
            .min_by_key(|(_, read)| read.failure.as_ref().map(|failure| failure.until))
            .map(|(key, _)| key.clone());
        evict.is_some_and(|key| self.model_reads.remove(&key).is_some())
    }

    fn insert_models(&mut self, key: ModelsCacheKey, entry: HarnessModelsResponse) {
        evict_models(&mut self.models, entry.fetched_at_ms);
        self.models.insert(key, entry);
    }
}

fn evict_models(map: &mut HashMap<ModelsCacheKey, HarnessModelsResponse>, now: i64) {
    if map.len() < MAX_CACHED_SCOPES {
        return;
    }
    map.retain(|_, entry| quota_fresh(entry.fetched_at_ms, entry.ttl_ms, now));
    if map.len() >= MAX_CACHED_SCOPES
        && let Some(key) = map.keys().next().cloned()
    {
        map.remove(&key);
    }
}

#[cfg(test)]
mod live_catalogue_deadline_tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn live_catalogue_wait_keeps_the_discovery_deadline() {
        let unpolled = std::future::poll_fn(|_| panic!("expired live read was polled"));
        let expired = live_catalogue_until(Instant::now(), unpolled)
            .await
            .err()
            .expect("expired discovery");
        assert_eq!(expired.code, ErrorCode::Timeout);

        let deadline = Instant::now() + Duration::from_millis(20);
        let stalled = live_catalogue_until(deadline, std::future::pending());
        let timeout = tokio::time::timeout(Duration::from_secs(1), stalled)
            .await
            .expect("stalled live read must not hold the caller")
            .err()
            .expect("stalled live read times out");
        assert_eq!(timeout.code, ErrorCode::Timeout);
        assert!(Instant::now() >= deadline);

        let error = live_catalogue_until(Instant::now() + Duration::from_secs(5), async {
            Err(Error::new(
                ErrorCode::Unavailable,
                "catalogue reader unavailable",
            ))
        })
        .await
        .err()
        .expect("ready native error must be retained");
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert_eq!(error.message.as_str(), "catalogue reader unavailable");
    }
}

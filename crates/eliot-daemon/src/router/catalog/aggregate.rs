use super as catalog;
use super::cache::{CATALOG_TTL_MS, CatalogCache, catalog_shutting_down, catalog_source_changed};
use super::discovery::{ModelSourceIdentity, catalog_source_scope};
use super::models::{
    ModelReadMode, catalog_refresh_lead_ms, native_catalog_ttl_ms, stale_after_failure,
};
use super::quota::{ScopedQuota, availability, quota_fresh};
use crate::adhoc::DiscoveryFailure;
use crate::router::{MODE_OPEN, Principal, Router, RpcParams, RpcReply, now_ms, require_owner};
use crate::rpc_latency::StoreChecks as _;
use eliot_core::api::harness::{ModelsCatalogWatchRequest, ModelsCatalogWatchResponse};
use eliot_core::api::{
    HarnessCapabilities, HarnessEntry, HarnessModelsRequest, HarnessModelsResponse,
    HarnessQuotaRequest, ModelsCatalogEntry, ModelsCatalogFailure, ModelsCatalogRequest,
    ModelsCatalogResponse, SUPPORTED_HARNESSES,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, atomic::Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(15);
const CATALOG_INTEREST: Duration = Duration::from_secs(5 * 60);
const CATALOG_SEED_FILE: &str = "model-catalogue-last-good.json";
const MAX_CATALOG_SEED_BYTES: usize = 4 * 1024 * 1024;
fn partial_aggregate_ttl_ms() -> u64 {
    crate::adhoc::discovery_retry_interval().as_millis() as u64
}

pub(in crate::router) type AggregateUpdate = Option<Result<Arc<CachedAggregate>>>;

impl Router {
    pub(in crate::router) async fn models_catalog_watch(
        &self,
        params: RpcParams<'_, eliot_core::api::harness::ModelsCatalogWatchRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::harness::ModelsCatalogWatchResponse>> {
        require_owner(principal)?;
        let request: ModelsCatalogWatchRequest = params.decode()?;
        request.validate()?;
        let mut updates = self.inner.catalog_updates.subscribe();
        let wait = async {
            loop {
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Err(catalog_shutting_down());
                }
                let current = self
                    .inner
                    .catalog_cache
                    .lock_recover()
                    .aggregate
                    .as_ref()
                    .filter(|snapshot| snapshot.is_usable())
                    .map(|snapshot| snapshot.revision.clone());
                if let Some(current) = current
                    && Some(&current) != request.revision.as_ref()
                {
                    return Ok(Some(current));
                }
                updates.changed().await.map_err(|_| {
                    Error::new(ErrorCode::Unknown, "model catalogue refresh worker stopped")
                })?;
            }
        };
        let revision = tokio::time::timeout(Duration::from_secs(20), wait)
            .await
            .unwrap_or(Ok(None))?;
        RpcReply::encode_internal(
            ModelsCatalogWatchResponse { revision },
            "catalogue revision could not be encoded",
        )
    }

    /// Page the installed harness catalogues for the current settings revision.
    pub(in crate::router) async fn models_catalog(
        &self,
        params: RpcParams<'_, eliot_core::api::ModelsCatalogRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ModelsCatalogResponse>> {
        let deadline = Instant::now() + crate::adhoc::discovery_budget();
        require_owner(principal)?;
        let request: ModelsCatalogRequest = params.decode()?;
        let response = self.models_catalog_until(&request, deadline).await?;
        RpcReply::encode_internal(response, "unified catalogue could not be encoded")
    }

    async fn models_catalog_until(
        &self,
        request: &ModelsCatalogRequest,
        deadline: Instant,
    ) -> Result<ModelsCatalogResponse> {
        request.validate()?;
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        if let Some(after) = request.after.as_deref() {
            let snapshot = self
                .inner
                .catalog_cache
                .lock_recover()
                .aggregate
                .clone()
                .filter(|snapshot| {
                    snapshot.is_usable()
                        && after
                            .split_once(':')
                            .is_some_and(|(revision, _)| revision == snapshot.revision)
                })
                .ok_or_else(invalid_catalog_cursor)?;
            if self.catalog_key(deadline).await.as_ref().ok() != Some(&snapshot.key) {
                return Err(invalid_catalog_cursor());
            }
            let response = self.catalog_page(request, &snapshot, deadline).await?;
            self.inner
                .catalog_cache
                .lock_recover()
                .aggregate_requested_at = Some(Instant::now());
            return Ok(response);
        }
        let mut updates = self.inner.catalog_updates.subscribe();
        let (snapshot, can_restore, retry) = {
            let mut cache = self.inner.catalog_cache.lock_recover();
            cache.aggregate_requested_at = Some(Instant::now());
            (
                cache.aggregate.clone(),
                cache.seed.is_some(),
                cache.aggregate_retry_error(),
            )
        };
        let key = if snapshot.is_some() || can_restore {
            self.catalog_key(deadline).await.ok()
        } else {
            None
        };
        if let Some(snapshot) =
            snapshot.filter(|snapshot| key.as_ref() == Some(&snapshot.key) && snapshot.is_usable())
        {
            if snapshot.refresh_due() {
                self.inner.catalog_refresh.notify_one();
            }
            return self.catalog_page(request, &snapshot, deadline).await;
        }
        if can_restore && let Some(current) = key.as_ref() {
            let snapshot = {
                let mut cache = self.inner.catalog_cache.lock_recover();
                cache.restore_seed(current)
            };
            if let Some(snapshot) = snapshot {
                self.inner.catalog_refresh.notify_one();
                return self.catalog_page(request, &snapshot, deadline).await;
            }
        }
        if let Some(error) = retry {
            return Err(error);
        }
        self.inner.catalog_refresh.notify_one();
        tokio::time::timeout_at(deadline.into(), updates.changed())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())?
            .map_err(|_| {
                Error::new(ErrorCode::Unknown, "model catalogue refresh worker stopped")
            })?;
        let snapshot = updates.borrow_and_update().clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "model catalogue refresh produced no outcome",
            )
        })??;
        if key.as_ref() != Some(&snapshot.key) && snapshot.key != self.catalog_key(deadline).await?
        {
            return Err(catalog_source_changed());
        }
        self.catalog_page(request, &snapshot, deadline).await
    }

    pub(crate) async fn run_catalog_refresh(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut tick = tokio::time::interval(CATALOG_REFRESH_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        self.note_worker_task_running("catalog_refresh");
        while !*shutdown.borrow() {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = tick.tick() => {},
                _ = self.inner.catalog_refresh.notified() => {},
            }
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                self.inner
                    .catalog_updates
                    .send_replace(Some(Err(catalog_shutting_down())));
                continue;
            }
            let auth_revision = {
                let cache = self.inner.catalog_cache.lock_recover();
                if cache.aggregate_retry_error().is_some()
                    || !cache
                        .aggregate_requested_at
                        .is_some_and(|at| at.elapsed() < CATALOG_INTEREST)
                {
                    continue;
                }
                cache.auth_revision
            };
            let result = tokio::select! {
                _ = shutdown.changed() => break,
                result = self.refresh_catalogue() => result,
            };
            if let Err(error) = &result {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "catalog.aggregate_refresh_failed",
                    &[],
                    Some(error),
                );
            }
            let mut cache = self.inner.catalog_cache.lock_recover();
            if cache.auth_revision == auth_revision {
                cache.aggregate_failure = result.as_ref().err().map(|error| {
                    DiscoveryFailure::next(cache.aggregate_failure.as_ref(), error.clone())
                });
            }
            self.inner.catalog_updates.send_replace(Some(result));
        }
        self.inner
            .catalog_updates
            .send_replace(Some(Err(catalog_shutting_down())));
        Ok(())
    }

    async fn refresh_catalogue(&self) -> Result<Arc<CachedAggregate>> {
        let deadline = Instant::now() + crate::adhoc::discovery_budget();
        let mut key = self.catalog_key(deadline).await?;
        for _ in 0..2 {
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Err(catalog_shutting_down());
            }
            if let Some(snapshot) = self.cached_catalog(&key)
                && snapshot.is_usable()
                && !snapshot.refresh_due()
            {
                return Ok(snapshot);
            }
            // Reserve time to check the source keys again before publishing.
            let snapshot = self
                .build_catalog(key, deadline - Duration::from_secs(5))
                .await?;
            key = self.catalog_key(deadline).await?;
            let snapshot = Arc::new(snapshot);
            {
                let mut cache = self.inner.catalog_cache.lock_recover();
                if key != snapshot.key || cache.auth_revision != snapshot.key.auth_revision {
                    continue;
                }
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Err(catalog_shutting_down());
                }
                cache.aggregate = Some(snapshot.clone());
                cache.seed = None;
            }
            self.persist_catalogue(snapshot.clone()).await;
            return Ok(snapshot);
        }
        Err(catalog_source_changed())
    }

    async fn catalog_key(&self, deadline: Instant) -> Result<CatalogKey> {
        let durable_auth = tokio::time::timeout_at(deadline.into(), self.inner.store.admission())
            .await
            .map_err(|_| crate::adhoc::discovery_timeout())?
            .catalogue_auth_fingerprint()?;
        let router = self.clone();
        crate::adhoc::blocking_discovery(deadline, move || {
            let root = &router.inner.data_root;
            let stand_store_root = router.inner.stand_store_root.as_deref();
            let auth_revision = router.inner.catalog_cache.lock_recover().auth_revision;
            let settings_revision = crate::config::settings::current_revision(root)?;
            let installations = SUPPORTED_HARNESSES
                .iter()
                .map(|harness| crate::adhoc::installation_fingerprint(harness, deadline))
                .collect::<Vec<_>>();
            let mut adhoc = Vec::new();
            let mut previews = Vec::new();
            for (harness, installation) in SUPPORTED_HARNESSES.iter().zip(&installations) {
                let cmd = installation
                    .as_ref()
                    .and_then(|entry| entry.first_program());
                let scope = cmd
                    .and_then(|cmd| {
                        crate::adhoc::adhoc_snapshot(
                            harness,
                            None,
                            None,
                            Some(cmd.to_owned()),
                            crate::adhoc::AdhocAuth::Skip,
                            None,
                        )
                        .ok()
                    })
                    .and_then(|snapshot| catalog_source_scope("adhoc", snapshot, stand_store_root));
                adhoc.push(scope);
                if HarnessCapabilities::of(harness).models_preview_auth_integrations {
                    previews.extend(
                        crate::config::profile_names_for_harness(root, harness)
                            .into_iter()
                            .map(|name| {
                                let snapshot = router.resolve_profile_cached(&name).ok();
                                let executable = snapshot.as_ref().and_then(|snapshot| {
                                    crate::adhoc::VersionKey::for_reader(
                                        snapshot["cmd"].as_str()?,
                                        harness,
                                    )
                                });
                                let scope = snapshot.and_then(|snapshot| {
                                    catalog_source_scope(&name, snapshot, stand_store_root)
                                });
                                PreviewSource {
                                    name,
                                    scope,
                                    executable,
                                }
                            }),
                    );
                }
            }
            Ok(CatalogKey {
                settings_revision,
                installations,
                adhoc,
                previews,
                durable_auth,
                auth_revision,
            })
        })
        .await?
    }

    async fn persist_catalogue(&self, snapshot: Arc<CachedAggregate>) {
        if snapshot.restored {
            return;
        }
        let root = self.inner.data_root.clone();
        let policy = self.secret_policy_snapshot();
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            if let Some(bytes) = PersistedCatalogue::encode(&snapshot, &policy)? {
                return crate::platform::data_dir::replace_private_file(
                    &root,
                    CATALOG_SEED_FILE,
                    &bytes,
                );
            }
            match std::fs::remove_file(root.join(CATALOG_SEED_FILE)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(Error::new(
                    ErrorCode::Io,
                    format!("prune catalogue seed: {error}"),
                )),
            }
        })
        .await;
        if let Ok(Err(error)) = result {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "catalog.seed_write_failed",
                &[],
                Some(&error),
            );
        }
    }

    fn cached_catalog(&self, key: &CatalogKey) -> Option<Arc<catalog::CachedAggregate>> {
        self.inner.catalog_cache.lock_recover().cached_catalog(key)
    }

    async fn build_catalog(
        &self,
        key: CatalogKey,
        deadline: Instant,
    ) -> Result<catalog::CachedAggregate> {
        let discovery_deadline = tokio::time::Instant::from_std(deadline);
        let previous = self.cached_catalog(&key);
        let mut retained = false;
        let harnesses = self.harness_inventory(deadline).await?.harnesses;
        let mut models: Vec<ModelsCatalogEntry> = Vec::new();
        let mut failures: Vec<ModelsCatalogFailure> = Vec::new();
        let mut quotas = HashMap::new();
        let mut oldest = now_ms();
        let mut expires = i64::MAX;
        let mut hard_expires_at = None;
        for entry in &harnesses {
            let harness = entry.harness.as_str();
            if tokio::time::Instant::now() >= discovery_deadline {
                failures.push(ModelsCatalogFailure::from_error(
                    harness,
                    &Error::new(
                        ErrorCode::Unavailable,
                        "catalogue discovery budget elapsed; harness skipped",
                    ),
                ));
                continue;
            }
            if !entry.installed {
                continue;
            }
            // Reuse the per-scope cached `harness.models` path so one live
            // native read serves every caller until its TTL lapses.
            let models_request = HarnessModelsRequest {
                harness: harness.to_owned(),
                profile: None,
                agent: None,
                workspace: None,
            };
            // A slow read past the request deadline fails open into the
            // partial aggregate instead of holding the coalescing lock.
            let models_read = tokio::time::timeout_at(
                discovery_deadline,
                self.harness_models_until(models_request, deadline, ModelReadMode::Refresh),
            )
            .await;
            let ad_hoc_response = match models_read {
                Ok(Ok(response)) => Some(response),
                Ok(Err(error)) => {
                    // The aggregate names the failed harness with its typed
                    // error instead of silently listing no models for it.
                    // Named profile discovery below still runs independently.
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "catalog.harness_failed",
                        &[("source", harness), ("method", "harness.models")],
                        Some(&error),
                    );
                    failures.push(ModelsCatalogFailure::from_error(harness, &error));
                    if let Some(previous) = &previous
                        && stale_after_failure(&error)
                    {
                        retained |= previous.retain_source(&mut models, harness, None);
                    }
                    None
                }
                Err(_) => {
                    failures.push(ModelsCatalogFailure::from_error(
                        harness,
                        &Error::new(
                            ErrorCode::Unavailable,
                            "catalogue discovery budget elapsed; harness skipped",
                        ),
                    ));
                    None
                }
            };
            if let Some(response) = ad_hoc_response {
                apply_source_age(&response, &mut oldest, &mut expires, &mut hard_expires_at);
                if response.credential != "auth:available"
                    && let Ok(Ok(quota)) = tokio::time::timeout_at(
                        discovery_deadline,
                        self.harness_quota_until(
                            HarnessQuotaRequest {
                                harness: harness.to_owned(),
                                profile: None,
                            },
                            deadline,
                        ),
                    )
                    .await
                    && quota.route_verified
                {
                    quotas.insert(harness.to_owned(), quota);
                }
                models.extend(
                    response
                        .models
                        .into_iter()
                        .map(|model| catalog_entry(harness, model)),
                );
            }
            // Profile models are independent preset rows. They remain visible
            // when ad-hoc discovery returns the same id, and never inherit the
            // ad-hoc hold or quota.
            if HarnessCapabilities::of(harness).models_preview_auth_integrations {
                let profile_names =
                    crate::config::profile_names_for_harness(&self.inner.data_root, harness);
                let total = profile_names.len();
                let mut attempted: usize = 0;
                // Named-preview failures coalesce into one bounded entry
                // naming the affected profiles: per-profile pushes would
                // exceed the response failure bound and invalidate the whole
                // catalogue. A profile-scoped row launches its profile as
                // configured, so only its frozen model and effort are shown.
                let mut preview_failed: Vec<String> = Vec::new();
                let mut preview_incomplete: Option<String> = None;
                for name in profile_names {
                    if tokio::time::Instant::now() >= discovery_deadline {
                        preview_incomplete = Some(format!(
                            "catalogue discovery budget elapsed; profile preview incomplete ({attempted} of {total} named profiles)"
                        ));
                        break;
                    }
                    attempted += 1;
                    let scoped = HarnessModelsRequest {
                        harness: harness.to_owned(),
                        profile: Some(name.clone()),
                        agent: None,
                        workspace: None,
                    };
                    let scoped_read = tokio::time::timeout_at(
                        discovery_deadline,
                        self.harness_models_until(scoped, deadline, ModelReadMode::Refresh),
                    )
                    .await;
                    let scoped_response = match scoped_read {
                        Ok(Ok(response)) => response,
                        Ok(Err(error)) => {
                            if let Some(previous) = &previous
                                && stale_after_failure(&error)
                            {
                                retained |=
                                    previous.retain_source(&mut models, harness, Some(&name));
                            }
                            preview_failed.push(name.clone());
                            continue;
                        }
                        Err(_) => {
                            preview_incomplete = Some(format!(
                                "catalogue discovery budget elapsed; profile preview incomplete ({attempted} of {total} named profiles)"
                            ));
                            break;
                        }
                    };
                    apply_source_age(
                        &scoped_response,
                        &mut oldest,
                        &mut expires,
                        &mut hard_expires_at,
                    );
                    let configured = self
                        .resolve_profile_cached(&name)
                        .ok()
                        .and_then(|snapshot| catalog::profile_frozen_selection(&snapshot));
                    // A named profile is a preset, not another ad-hoc model
                    // source. Profiles without a frozen model have no
                    // truthful picker row and must not advertise every model
                    // returned by their native reader.
                    let Some((configured_model, frozen_effort)) = configured else {
                        continue;
                    };
                    for model in scoped_response.models {
                        if model.id != configured_model {
                            continue;
                        }
                        models.push(profile_catalog_entry(
                            harness,
                            model,
                            &name,
                            frozen_effort.as_deref(),
                        ));
                    }
                }
                if let Some(entry) = coalesced_preview_failure(
                    harness,
                    &preview_failed,
                    preview_incomplete.as_deref(),
                ) {
                    if let Some(existing) = failures
                        .iter_mut()
                        .find(|failure| failure.harness == harness)
                    {
                        catalog::append_failure_message(existing, &entry.message);
                    } else {
                        failures.push(entry);
                    }
                }
            }
        }
        models.sort_by(compare_catalog_models);
        let completed = now_ms();
        if let Some(previous) = previous.as_ref().filter(|_| retained) {
            oldest = oldest.min(previous.fetched_at_ms);
            expires = expires.min(
                previous
                    .fetched_at_ms
                    .saturating_add(previous.ttl_ms as i64),
            );
        }
        if expires == i64::MAX {
            oldest = completed;
        }
        let ttl = if failures.is_empty() {
            CATALOG_TTL_MS
        } else {
            partial_aggregate_ttl_ms()
        };
        let retry_delay = previous
            .filter(|entry| {
                !failures.is_empty()
                    && entry
                        .failures
                        .iter()
                        .map(|failure| (&failure.harness, &failure.code))
                        .eq(failures
                            .iter()
                            .map(|failure| (&failure.harness, &failure.code)))
            })
            .map_or(crate::adhoc::discovery_retry_interval(), |entry| {
                (entry.retry_delay * 2).min(crate::adhoc::discovery_retry_max())
            });
        let expires = expires.min(completed.saturating_add(ttl as i64));
        Ok(catalog::CachedAggregate {
            key,
            revision: ulid::Ulid::generate().to_string(),
            harnesses,
            models,
            quotas,
            failures,
            fetched_at_ms: oldest,
            ttl_ms: expires.saturating_sub(oldest).max(1) as u64,
            completed_at: Instant::now(),
            retry_delay,
            hard_expires_at,
            restored: false,
        })
    }

    /// Page the retained metadata and project availability from committed holds
    /// and fresh quota evidence.
    async fn catalog_page(
        &self,
        request: &ModelsCatalogRequest,
        snapshot: &catalog::CachedAggregate,
        deadline: Instant,
    ) -> Result<ModelsCatalogResponse> {
        use eliot_core::api::catalog_matches;

        if !snapshot.is_usable() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "model catalogue freshness expired during refresh",
            ));
        }
        let query = request.query.as_deref().unwrap_or("");
        let stale =
            snapshot.restored || !quota_fresh(snapshot.fetched_at_ms, snapshot.ttl_ms, now_ms());
        let limit = request.effective_limit();
        let mut matched = snapshot
            .models
            .iter()
            .filter(|entry| catalog_matches(entry, query));
        let revision = snapshot.revision.clone();
        if let Some(cursor) = request.after.as_deref()
            && !cursor.split_once(':').is_some_and(|(prefix, row)| {
                prefix == revision && matched.any(|entry| entry.cursor() == row)
            })
        {
            return Err(invalid_catalog_cursor());
        }
        let mut models: Vec<_> = matched.by_ref().take(limit).cloned().collect();
        let next = if matched.next().is_some() {
            models
                .last()
                .map(|model| format!("{revision}:{}", model.cursor()))
        } else {
            None
        };
        let scopes: HashMap<_, _> = models
            .iter()
            .filter(|model| model.profile.is_none())
            .map(|model| {
                let profile = crate::adhoc::adhoc_profile_name(&model.harness);
                (model.harness.clone(), format!("profile:{profile}"))
            })
            .collect();
        let mut exact_scopes: Vec<_> = scopes.values().cloned().collect();
        for profile in models.iter().filter_map(|model| model.profile.as_deref()) {
            let scope = format!("profile:{profile}");
            if !exact_scopes.contains(&scope) {
                exact_scopes.push(scope);
            }
        }
        if !exact_scopes.is_empty() {
            let holds = tokio::time::timeout_at(deadline.into(), self.inner.store.admission())
                .await
                .map_err(|_| crate::adhoc::discovery_timeout())?
                .provider_holds_for_scopes(&exact_scopes)?;
            let now = now_ms();
            for model in models.iter_mut() {
                if let Some(profile) = model.profile.as_deref() {
                    let scope = format!("profile:{profile}");
                    let held = Some(holds.contains_key(&scope));
                    model.availability = availability(held, None, &model.id, now).to_owned();
                } else {
                    let held = scopes
                        .get(&model.harness)
                        .map(|scope| holds.contains_key(scope));
                    let quota = (!stale)
                        .then(|| snapshot.quotas.get(&model.harness))
                        .flatten();
                    model.availability = availability(held, quota, &model.id, now).to_owned();
                }
            }
        }
        let response = ModelsCatalogResponse {
            revision: Some(revision),
            harnesses: snapshot.harnesses.clone(),
            models,
            next,
            fetched_at_ms: snapshot.fetched_at_ms,
            ttl_ms: snapshot.ttl_ms,
            stale,
            failures: snapshot.failures.clone(),
        };
        request.validate_response(&response)?;
        Ok(response)
    }
}

fn invalid_catalog_cursor() -> Error {
    Error::new(
        ErrorCode::Invalid,
        "catalogue cursor is no longer in the listing; restart from the first page",
    )
}

fn apply_source_age(
    response: &HarnessModelsResponse,
    oldest: &mut i64,
    expires: &mut i64,
    hard_expires_at: &mut Option<i64>,
) {
    *oldest = (*oldest).min(response.fetched_at_ms);
    let source_expires = response
        .fetched_at_ms
        .saturating_add(response.ttl_ms as i64);
    *expires = (*expires).min(source_expires);
    if response.ttl_ms == native_catalog_ttl_ms() {
        *hard_expires_at =
            Some(hard_expires_at.map_or(source_expires, |previous| previous.min(source_expires)));
    }
}

fn compare_catalog_models(
    left: &ModelsCatalogEntry,
    right: &ModelsCatalogEntry,
) -> std::cmp::Ordering {
    (&left.harness, &left.id, &left.profile).cmp(&(&right.harness, &right.id, &right.profile))
}

/// One sorted catalogue snapshot shared across pages. Holds and quota
/// freshness are evaluated when projecting each requested page.
pub(in crate::router) struct CachedAggregate {
    key: CatalogKey,
    revision: String,
    harnesses: Vec<HarnessEntry>,
    models: Vec<ModelsCatalogEntry>,
    quotas: HashMap<String, ScopedQuota>,
    failures: Vec<ModelsCatalogFailure>,
    fetched_at_ms: i64,
    ttl_ms: u64,
    completed_at: Instant,
    retry_delay: Duration,
    hard_expires_at: Option<i64>,
    restored: bool,
}

impl CachedAggregate {
    fn is_usable(&self) -> bool {
        self.hard_expires_at
            .is_none_or(|expires| now_ms() < expires)
    }

    fn refresh_due(&self) -> bool {
        if self.restored {
            return true;
        }
        let now = now_ms();
        if self.failures.is_empty() {
            !quota_fresh(
                self.fetched_at_ms,
                self.ttl_ms
                    .saturating_sub((self.ttl_ms / 3).min(catalog_refresh_lead_ms())),
                now,
            )
        } else {
            self.completed_at.elapsed() >= self.retry_delay
        }
    }

    fn retain_source(
        &self,
        models: &mut Vec<ModelsCatalogEntry>,
        harness: &str,
        profile: Option<&str>,
    ) -> bool {
        if !self.key.tracked_source(harness, profile) {
            return false;
        }
        let count = models.len();
        models.extend(
            self.models
                .iter()
                .filter(|model| model.harness == harness && model.profile.as_deref() == profile)
                .cloned(),
        );
        models.len() != count
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
struct CatalogKey {
    settings_revision: Option<String>,
    installations: Vec<Option<crate::adhoc::InstallationFingerprint>>,
    adhoc: Vec<Option<ModelSourceIdentity>>,
    previews: Vec<PreviewSource>,
    durable_auth: String,
    #[serde(skip)]
    auth_revision: u64,
}

impl CatalogKey {
    fn digest(&self) -> Option<[u8; 32]> {
        eliot_core::canonical_json_sha256(&serde_json::to_value(self).ok()?).ok()
    }

    fn tracked_source(&self, harness: &str, profile: Option<&str>) -> bool {
        let scope = match profile {
            Some(name) => self
                .previews
                .iter()
                .find(|preview| preview.name == name)
                .and_then(|preview| preview.scope.as_ref()),
            None => SUPPORTED_HARNESSES
                .iter()
                .position(|name| *name == harness)
                .and_then(|index| self.adhoc.get(index)?.as_ref()),
        };
        scope.is_some_and(|scope| scope.pinned_route)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
struct PreviewSource {
    name: String,
    scope: Option<ModelSourceIdentity>,
    executable: Option<crate::adhoc::VersionKey>,
}

/// Disk stores metadata and a digest, never route environments or quota.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PersistedCatalogue {
    version: u8,
    source: [u8; 32],
    fetched_at_ms: i64,
    ttl_ms: u64,
    harnesses: Vec<HarnessEntry>,
    models: Vec<ModelsCatalogEntry>,
}

impl PersistedCatalogue {
    pub(super) fn read(root: &std::path::Path) -> Option<Self> {
        let path = root.join(CATALOG_SEED_FILE);
        let bytes =
            crate::platform::data_dir::read_private_bytes(&path, MAX_CATALOG_SEED_BYTES).ok()?;
        let seed: Self = serde_json::from_slice(&bytes).ok()?;
        (seed.version == 1
            && !seed.models.is_empty()
            && seed.fetched_at_ms >= 0
            && seed.fetched_at_ms <= now_ms()
            && (1..=eliot_core::api::harness::MAX_HARNESS_READ_TTL_MS).contains(&seed.ttl_ms)
            && seed.models.iter().all(|row| row.validate().is_ok()))
        .then_some(seed)
    }

    fn encode(
        snapshot: &CachedAggregate,
        policy: &eliot_core::SecretPolicy,
    ) -> Result<Option<Vec<u8>>> {
        let models: Vec<_> = snapshot
            .models
            .iter()
            .filter(|row| {
                snapshot
                    .key
                    .tracked_source(&row.harness, row.profile.as_deref())
            })
            .cloned()
            .map(|mut row| {
                row.availability = "unknown".to_owned();
                row
            })
            .collect();
        if models.is_empty() {
            return Ok(None);
        }
        let encode_error = || {
            Error::new(
                ErrorCode::Internal,
                "model catalogue seed could not be encoded",
            )
        };
        let seed = serde_json::to_value(Self {
            version: 1,
            source: snapshot.key.digest().ok_or_else(encode_error)?,
            fetched_at_ms: snapshot.fetched_at_ms,
            ttl_ms: snapshot.ttl_ms,
            harnesses: snapshot.harnesses.clone(),
            models,
        })
        .map_err(|_| encode_error())?;
        if policy.contains_value(&seed) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "model catalogue seed contains a configured secret",
            ));
        }
        let bytes = serde_json::to_vec(&seed).map_err(|_| encode_error())?;
        if bytes.len() > MAX_CATALOG_SEED_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "model catalogue seed exceeds its size bound",
            ));
        }
        Ok(Some(bytes))
    }

    fn restore(self, key: &CatalogKey) -> Option<CachedAggregate> {
        if self.source != key.digest()? {
            return None;
        }
        Some(CachedAggregate {
            key: key.clone(),
            revision: ulid::Ulid::generate().to_string(),
            harnesses: self.harnesses,
            models: self.models,
            quotas: HashMap::new(),
            failures: Vec::new(),
            fetched_at_ms: self.fetched_at_ms,
            ttl_ms: self.ttl_ms,
            completed_at: Instant::now(),
            retry_delay: crate::adhoc::discovery_retry_interval(),
            hard_expires_at: None,
            restored: true,
        })
    }
}

impl CatalogCache {
    fn restore_seed(&mut self, key: &CatalogKey) -> Option<Arc<CachedAggregate>> {
        if let Some(aggregate) = self.cached_catalog(key) {
            return aggregate.is_usable().then_some(aggregate);
        }
        if self.auth_revision != key.auth_revision || self.aggregate.is_some() {
            return None;
        }
        let restored = Arc::new(self.seed.take()?.restore(key)?);
        self.aggregate = Some(restored.clone());
        Some(restored)
    }

    fn aggregate_retry_error(&self) -> Option<Error> {
        self.aggregate_failure
            .as_ref()
            .filter(|failure| Instant::now() < failure.until)
            .map(|failure| failure.error.clone())
    }

    fn cached_catalog(&self, key: &CatalogKey) -> Option<Arc<CachedAggregate>> {
        self.aggregate
            .as_ref()
            .filter(|entry| &entry.key == key)
            .cloned()
    }
}

/// Project model metadata. An aggregate page sets availability for ad-hoc rows.
fn catalog_entry(harness: &str, model: eliot_core::api::HarnessModelEntry) -> ModelsCatalogEntry {
    use eliot_core::api::catalog_provider;
    eliot_core::api::ModelsCatalogEntry {
        harness: harness.to_owned(),
        id: model.id.clone(),
        display_name: model.display_name().to_owned(),
        provider: catalog_provider(harness, &model.id),
        efforts: model.efforts,
        default_effort: model.default_effort,
        default: model.default,
        availability: eliot_core::api::harness::CATALOG_UNKNOWN.to_owned(),
        source: model.source,
        profile: None,
    }
}

/// Build one named-profile preset entry carrying only its frozen model and
/// effort. The picker launches this row with the named profile.
fn profile_catalog_entry(
    harness: &str,
    model: eliot_core::api::HarnessModelEntry,
    profile: &str,
    frozen_effort: Option<&str>,
) -> ModelsCatalogEntry {
    let mut entry = catalog_entry(harness, model);
    entry.efforts = frozen_effort.map(|effort| vec![effort.to_owned()]);
    entry.default_effort = frozen_effort.map(str::to_owned);
    entry.default = false;
    entry.profile = Some(profile.to_owned());
    entry
}

/// The frozen model and effort a named profile launches. Profiles without a
/// configured model have no truthful preset row.
pub(crate) fn profile_frozen_selection(snapshot: &Value) -> Option<(String, Option<String>)> {
    let model = snapshot
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .map(str::to_owned)?;
    let effort = snapshot
        .get("effort")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|effort| !effort.is_empty())
        .map(str::to_owned);
    Some((model, effort))
}

/// Coalesce named-preview failures into one bounded OpenCode entry naming the
/// affected profiles. Per-profile pushes would exceed the response failure
/// bound (failures count against harnesses, not profiles) and invalidate the
/// whole catalogue. Returns `None` when every named preview succeeded.
fn coalesced_preview_failure(
    harness: &str,
    failed: &[String],
    incomplete: Option<&str>,
) -> Option<ModelsCatalogFailure> {
    if failed.is_empty() && incomplete.is_none() {
        return None;
    }
    let mut message = String::new();
    if !failed.is_empty() {
        // Bound the name list well under the 512-byte failure cap; the
        // tail always says how many profiles failed.
        let mut names = String::new();
        let mut shown = 0usize;
        for name in failed {
            let trimmed = name.trim();
            if trimmed.is_empty() || trimmed.len() > 256 {
                continue;
            }
            let piece = if names.is_empty() {
                trimmed.to_owned()
            } else {
                format!(", {trimmed}")
            };
            if names.len() + piece.len() > 320 {
                break;
            }
            names.push_str(&piece);
            shown += 1;
        }
        let hidden = failed.len().saturating_sub(shown);
        message.push_str(&format!(
            "OpenCode named-profile preview failed for {} profile(s): {names}",
            failed.len()
        ));
        if hidden > 0 {
            message.push_str(&format!(" (and {hidden} more)"));
        }
    }
    if let Some(incomplete) = incomplete {
        if !message.is_empty() {
            message.push_str("; ");
        }
        message.push_str(incomplete);
    }
    Some(ModelsCatalogFailure::from_error(
        harness,
        &Error::new(ErrorCode::Unavailable, message),
    ))
}

/// Keep one bounded OpenCode failure when both ad-hoc and named previews fail.
pub(crate) fn append_failure_message(failure: &mut ModelsCatalogFailure, suffix: &str) {
    if suffix.trim().is_empty() {
        return;
    }
    let separator = if failure.message.trim().is_empty() {
        ""
    } else {
        "; "
    };
    let combined = format!("{suffix}{separator}{}", failure.message);
    let mut end = combined
        .len()
        .min(eliot_core::api::harness::MAX_CATALOG_FAILURE_MESSAGE_BYTES);
    while !combined.is_char_boundary(end) {
        end -= 1;
    }
    failure.message = combined[..end].to_owned();
}

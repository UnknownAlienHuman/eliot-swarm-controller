use super as catalog;
use super::cache::{CatalogCache, MAX_CACHED_SCOPES, catalog_shutting_down};
use super::discovery::{ModelSourceIdentity, model_source_identity};
use crate::router::{MODE_OPEN, Principal, Router, RpcParams, RpcReply, now_ms, require_owner};
use eliot_core::api::harness::{QuotaEvidence, QuotaWindowFacts};
use eliot_core::api::{HarnessCapabilities, HarnessQuotaRequest, HarnessQuotaResponse};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::watch;

impl Router {
    /// Provider-supported account quota readback: timestamp, scope and an
    /// explicit supported/unsupported/unknown status, cached per account.
    /// Starts no model turn, performs no inference and never polls per
    /// Agent. Each adapter reads its provider-supported quota source and
    /// projects signals into its declared detail shape. Routing and the
    /// catalogue consume all adapters through one normalized projection
    /// ([`catalog::projected_quota`]).
    /// A method-not-found or schema mismatch stays `unsupported` or `unknown`
    /// naming the checked method; no numbers are fabricated. A quota failure
    /// never selects another model or account.
    pub(in crate::router) async fn harness_quota(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessQuotaRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessQuotaResponse>> {
        let deadline = Instant::now() + crate::adhoc::discovery_budget();
        require_owner(principal)?;
        let request: HarnessQuotaRequest = params.decode()?;
        let (harness, snapshot, label) = self.resolve_quota_target(request, deadline).await?;
        let evidence = self
            .quota_for_snapshot(harness, snapshot.clone(), label.clone(), deadline)
            .await?;
        let now = now_ms();
        let reserve_readback = snapshot.as_ref().map(|snapshot| {
            let quota = crate::router::routing::route_quota(Some(&evidence), snapshot, now);
            eliot_core::api::harness::QuotaReserveReadback {
                status: quota.status,
                unmapped: quota.unmapped,
                hold_unknown: false,
            }
        });
        let mut response = evidence.response;
        response.reserve_readback = reserve_readback;
        if let Some(snapshot) = snapshot {
            response.effective_reserve_percent =
                snapshot["quota_reserve_percent"].as_u64().unwrap_or(0) as u8;
            if evidence.route_verified && quota_fresh(response.fetched_at_ms, response.ttl_ms, now)
            {
                let windows = quota_usage_windows(&response, now);
                if !windows.is_empty() {
                    let profile = if label == "adhoc" {
                        crate::adhoc::adhoc_profile_name(&response.harness)
                    } else {
                        label
                    };
                    response.observed_usage = self.inner.store.read(|reader| {
                        reader.summarize_quota_usage(
                            &response.harness,
                            &profile,
                            &snapshot,
                            &windows,
                        )
                    })?;
                }
            }
        }
        response.validate()?;
        RpcReply::encode_internal(response, "quota encoding failed")
    }

    /// Automatic work leaves the configured percentage to the Owner.
    pub(in crate::router) async fn quota_reserve_wait(
        &self,
        name: &str,
        snapshot: &Value,
        deadline: Instant,
    ) -> Option<Error> {
        let reserve = snapshot["quota_reserve_percent"]
            .as_f64()
            .filter(|percent| *percent > 0.)?;
        let harness = snapshot["harness"].as_str()?;
        let quota = self
            .quota_for_snapshot(
                harness.to_owned(),
                Some(snapshot.clone()),
                name.to_owned(),
                deadline,
            )
            .await
            .ok()?;
        let now = now_ms();
        let projection = projected_quota(&quota, snapshot["model"].as_str(), now)?;
        if projection.mapping == QuotaMapping::Unmapped
            || projection.headroom.max_used? < 100. - reserve
        {
            return None;
        }
        let at = projection
            .headroom
            .reset_ms
            .unwrap_or_else(|| now.saturating_add(catalog::CATALOG_TTL_MS as i64));
        Some(
            Error::new(
                ErrorCode::ProviderHeld,
                format!("{name}: {reserve}% quota reserved for the Owner"),
            )
            .with_launch_wait(format!("{name} ({harness})"), Some(at)),
        )
    }

    pub(super) async fn harness_quota_until(
        &self,
        request: HarnessQuotaRequest,
        deadline: Instant,
    ) -> Result<catalog::ScopedQuota> {
        let (harness, snapshot, label) = self.resolve_quota_target(request, deadline).await?;
        self.quota_for_snapshot(harness, snapshot, label, deadline)
            .await
    }

    async fn resolve_quota_target(
        &self,
        request: HarnessQuotaRequest,
        deadline: Instant,
    ) -> Result<(String, Option<Value>, String)> {
        request.validate()?;
        let harness = request.harness.trim().to_owned();
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down and rejects new discovery",
            ));
        }
        let profile = request.profile.as_deref().map(str::trim);
        let (snapshot, label, _) = self
            .resolve_catalog_snapshot(&harness, profile, true, deadline)
            .await?;
        Ok((harness, snapshot, label))
    }

    pub(in crate::router) async fn quota_for_snapshot(
        &self,
        harness: String,
        snapshot: Option<Value>,
        label: String,
        deadline: Instant,
    ) -> Result<catalog::ScopedQuota> {
        let request = eliot_core::api::HarnessQuotaRequest {
            harness: harness.clone(),
            profile: None,
        };
        let (scope, credential) = catalog::describe_snapshot(&label, &harness, snapshot.as_ref());
        let mut profile = snapshot.ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "quota requires a native profile")
        })?;
        let auth_revision = self.inner.catalog_cache.lock_recover().auth_revision;
        let route = crate::config::metadata_route(&profile)?;
        // Universal policy, decided before any reader spawns and before any
        // cache access: an external provider route never reports CLI/keyring
        // quota for another route. The refusal flows through the same shaped
        // error arm as a native reader refusal, so routing and
        // `harness.quota` see identical facts, and it is never cached.
        // Unavailable quota stays `unknown` via the existing projection,
        // never 0.
        if let Some(note) = catalog::external_route(&harness, &profile, &route.environment) {
            let mut response = eliot_core::api::HarnessQuotaResponse {
                harness: harness.clone(),
                scope,
                fetched_at_ms: now_ms(),
                ttl_ms: catalog::CATALOG_TTL_MS,
                credential,
                status: eliot_core::api::HARNESS_QUOTA_SUPPORTED.to_owned(),
                note: None,
                details: None,
                effective_reserve_percent: 0,
                reserve_readback: None,
                observed_usage: Vec::new(),
            };
            catalog::quota_read_error(&mut response, eliot_plugin::quota::environment(note));
            request.validate_response(&response)?;
            let route_verified = catalog::canonical_cache_identity(
                &label,
                &profile,
                route.identity.as_deref(),
                &route.environment,
            )
            .is_some();
            return Ok(catalog::ScopedQuota {
                response,
                route_verified,
            });
        }
        let capabilities = HarnessCapabilities::of(&harness);
        if capabilities.reader_executable_discovery {
            let candidate = self
                .catalog_profile_command(&label, &harness, profile["cmd"].as_str(), deadline)
                .await?;
            crate::adhoc::write_profile_command_snapshot(&mut profile, candidate)?;
        }
        let cache_scope = model_source_identity(
            &label,
            &profile,
            route.identity.as_deref(),
            &route.environment,
        );
        let cache_key = if let Some(scope) = cache_scope {
            let discovered = capabilities.reader_executable_discovery;
            let selected = capabilities
                .quota_readback
                .and_then(|quota| quota.runs_profile_command)
                .is_some_and(|uses_command| uses_command(&profile));
            let program = profile["cmd"]
                .as_str()
                .filter(|program| {
                    if discovered {
                        std::path::Path::new(program).is_absolute()
                    } else {
                        selected && quota_profile_command_candidate(program)
                    }
                })
                .map(str::to_owned);
            let executable = if let Some(program) = program {
                crate::adhoc::blocking_discovery(deadline, move || {
                    if discovered {
                        crate::adhoc::VersionKey::read(&program)
                    } else {
                        fingerprint_quota_profile_command(&program)
                    }
                })
                .await?
            } else {
                None
            };
            if discovered && executable.is_none() {
                return Err(quota_source_changed());
            }
            quota_cache_key(scope, discovered || selected, executable)
        } else {
            None
        };
        let route_verified = cache_key.is_some();
        if let Some(key) = &cache_key
            && key.executable.is_none()
        {
            let cache = self.inner.catalog_cache.lock_recover();
            if let Some(hit) = cache.get_quota(key, now_ms(), auth_revision)? {
                request.validate_response(&hit)?;
                return Ok(catalog::ScopedQuota {
                    response: hit,
                    route_verified,
                });
            }
        }
        let login = self
            .inner
            .store
            .read(|store| store.harness_auth_revision(&harness))?
            .filter(|_| Self::uses_native_login(&harness, &profile));
        let mut response = eliot_core::api::HarnessQuotaResponse {
            harness: harness.clone(),
            scope,
            fetched_at_ms: now_ms(),
            ttl_ms: catalog::CATALOG_TTL_MS,
            credential,
            status: eliot_core::api::HARNESS_QUOTA_SUPPORTED.to_owned(),
            note: None,
            details: None,
            effective_reserve_percent: 0,
            reserve_readback: None,
            observed_usage: Vec::new(),
        };
        if let Some(key) = cache_key.as_ref().filter(|key| key.executable.is_some()) {
            let router = self.clone();
            let source = key.scope.scope.clone();
            let response = self
                .coalesced_quota_read(
                    key.clone(),
                    auth_revision,
                    deadline,
                    move |deadline| async move {
                        let raw = router
                            .inner
                            .plugin_host
                            .quota(profile, route.environment, Some(source), deadline.into())
                            .await;
                        response.fetched_at_ms = now_ms();
                        router
                            .project_quota_result(&mut response, raw, login)
                            .await?;
                        request.validate_response(&response)?;
                        Ok(response)
                    },
                )
                .await?;
            return Ok(catalog::ScopedQuota {
                response,
                route_verified,
            });
        }
        let raw = self
            .inner
            .plugin_host
            .quota(profile, route.environment, None, deadline.into())
            .await;
        response.fetched_at_ms = now_ms();
        self.project_quota_result(&mut response, raw, login).await?;
        request.validate_response(&response)?;
        // A current login is required even if the ordinary source was
        // read without a verified executable and therefore cannot be cached.
        let mut cache = self.inner.catalog_cache.lock_recover();
        cache.require_quota_auth_revision(auth_revision)?;
        if let Some(key) = cache_key {
            cache.insert_quota(key, response.clone(), auth_revision)?;
        }
        Ok(catalog::ScopedQuota {
            response,
            route_verified,
        })
    }

    async fn project_quota_result(
        &self,
        response: &mut HarnessQuotaResponse,
        raw: Result<Value>,
        login: Option<String>,
    ) -> Result<()> {
        match raw {
            Ok(raw) => {
                if raw.get("status").and_then(Value::as_str) == Some("unsupported") {
                    response.status = "unsupported".to_owned();
                    response.note = Some(
                        raw.get("note")
                            .and_then(Value::as_str)
                            .unwrap_or("Native quota source unavailable")
                            .to_owned(),
                    );
                } else if let Some(details) = raw.get("details").filter(|v| v.is_object()) {
                    if let Some(windows) = details.get("windows") {
                        let observation: eliot_core::api::harness::QuotaObservation =
                            serde_json::from_value(
                                json!({"observedAtMs":now_ms(),"windows":windows}),
                            )
                            .map_err(|_| {
                                Error::new(ErrorCode::SourceIntegrity, "quota windows invalid")
                            })?;
                        observation.validate()?;
                    }
                    let readback = HarnessCapabilities::of(&response.harness).quota_readback;
                    if let Some(revision) = login
                        && let Some(reader) = readback
                        && (reader.evidence)(details, None).is_some()
                    {
                        self.note_harness_success(response.harness.clone(), revision)
                            .await?;
                    }
                    response.details = Some(details.clone());
                    response.note = Some(
                        readback
                            .map(|readback| (readback.description)(details))
                            .unwrap_or_else(|| "Read-only native/provider quota values".into()),
                    );
                } else {
                    response.details = Some(
                        json!({"state":"error","origin":"provider","error":"native quota schema unavailable"}),
                    );
                }
            }
            // Reader capacity and unresolved native custody say nothing
            // about provider quota. Neither is a cacheable observation.
            Err(error) if ordinary_quota_unsettled(&error.code) => {
                return Err(error);
            }
            Err(error) => {
                self.note_harness_auth_required(&response.harness, Some(error.code.as_str()))
                    .await;
                catalog::quota_read_error(response, error);
            }
        }
        Ok(())
    }

    async fn coalesced_quota_read<F>(
        &self,
        key: QuotaCacheKey,
        auth_revision: u64,
        wait_deadline: Instant,
        read: impl FnOnce(Instant) -> F,
    ) -> Result<HarnessQuotaResponse>
    where
        F: Future<Output = Result<HarnessQuotaResponse>> + Send + 'static,
    {
        let result = {
            let mut cache = self.inner.catalog_cache.lock_recover();
            if Instant::now() >= wait_deadline {
                return Err(crate::adhoc::discovery_timeout());
            }
            if let Some(hit) = cache.get_quota(&key, now_ms(), auth_revision)? {
                return Ok(hit);
            }
            let (result, publish) = cache.reserve_quota_read(
                &key,
                auth_revision,
                self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN,
            )?;
            if let Some(publish) = publish {
                let router = self.clone();
                let deadline = Instant::now() + crate::adhoc::discovery_budget();
                let read = read(deadline);
                tokio::spawn(async move {
                    let auth = router
                        .inner
                        .catalog_cache
                        .lock_recover()
                        .require_quota_auth_revision(auth_revision);
                    let mut outcome = match auth {
                        Err(error) => Err(error),
                        Ok(()) if router.inner.mode.load(Ordering::SeqCst) != MODE_OPEN => {
                            Err(catalog_shutting_down())
                        }
                        Ok(()) => read.await,
                    };
                    if outcome.is_ok()
                        && let Some(executable) = key.executable.clone()
                    {
                        outcome = match crate::adhoc::blocking_discovery(deadline, move || {
                            executable.is_current()
                        })
                        .await
                        {
                            Ok(true) => outcome,
                            Ok(false) => Err(quota_source_changed()),
                            Err(error) => Err(error),
                        };
                    }
                    router.inner.catalog_cache.lock_recover().finish_quota_read(
                        key,
                        auth_revision,
                        publish,
                        outcome,
                    );
                });
            }
            result
        };
        let result = wait_for_quota_read(result, wait_deadline).await?;
        // The worker's publication fence also protects later readers, while
        // this fence covers new login while this waiter was being rescheduled.
        self.inner
            .catalog_cache
            .lock_recover()
            .require_quota_auth_revision(auth_revision)?;
        Ok(result)
    }
}

fn ordinary_quota_unsettled(code: &ErrorCode) -> bool {
    matches!(code, ErrorCode::Busy | ErrorCode::Unknown)
}

fn quota_cache_key(
    scope: ModelSourceIdentity,
    requires_executable: bool,
    executable: Option<crate::adhoc::VersionKey>,
) -> Option<QuotaCacheKey> {
    // Credential identity alone does not prove the native source when the
    // read actually executes a profile command.
    (!requires_executable || executable.is_some()).then_some(QuotaCacheKey { scope, executable })
}

fn quota_profile_command_candidate(program: &str) -> bool {
    eliot_plugin::capabilities::absolute_native_command_refusal(program).is_none()
        && !eliot_plugin::install::is_script_wrapper(program)
}

fn fingerprint_quota_profile_command(program: &str) -> Option<crate::adhoc::VersionKey> {
    let key = crate::adhoc::VersionKey::read(program)?;
    (eliot_plugin::install::is_native_executable(std::path::Path::new(program)) && key.is_current())
        .then_some(key)
}

fn quota_source_changed() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "native quota source changed during read",
    )
}

pub(in crate::router) fn quota_read_error(
    response: &mut HarnessQuotaResponse,
    error: eliot_core::Error,
) {
    if error.code == ErrorCode::Unsupported {
        response.status = "unsupported".to_owned();
        response.note = Some(
            HarnessCapabilities::of(&response.harness)
                .quota_readback
                .and_then(|readback| readback.unsupported_note)
                .unwrap_or("Installed harness has no supported read-only quota method")
                .to_owned(),
        );
    } else {
        let origin = if error.origin == Some(eliot_core::FailureOrigin::Provider) {
            "provider"
        } else {
            "environment"
        };
        response.details = Some(
            serde_json::json!({"state":"error","origin":origin,"code":error.code,"error":"quota read failed; no values available"}),
        );
        response.note = Some(match error.code.as_str() {
            "auth_required" => "The vendor CLI requires sign-in.".to_owned(),
            "quota_unavailable" => eliot_core::bound_chars(&error.message, 512),
            _ => "Read-only native/provider quota unavailable; no inference or credential refresh attempted".to_owned(),
        });
    }
}

type QuotaReadResult = Option<Result<HarnessQuotaResponse>>;
pub(super) type QuotaRead = watch::Receiver<QuotaReadResult>;
type QuotaPublisher = watch::Sender<QuotaReadResult>;

async fn wait_for_quota_read(
    mut result: QuotaRead,
    deadline: Instant,
) -> Result<HarnessQuotaResponse> {
    let settled = tokio::time::timeout_at(deadline.into(), result.wait_for(Option::is_some))
        .await
        .map_err(|_| crate::adhoc::discovery_timeout())?;
    if Instant::now() >= deadline {
        return Err(crate::adhoc::discovery_timeout());
    }
    settled
        .ok()
        .and_then(|result| result.as_ref().cloned())
        .unwrap_or_else(|| {
            Err(Error::new(
                ErrorCode::Unknown,
                "shared native quota reader stopped",
            ))
        })
}

#[derive(Clone, Hash, PartialEq, Eq)]
pub(super) struct QuotaCacheKey {
    scope: ModelSourceIdentity,
    executable: Option<crate::adhoc::VersionKey>,
}

impl CatalogCache {
    fn reserve_quota_read(
        &mut self,
        key: &QuotaCacheKey,
        auth_revision: u64,
        can_start: bool,
    ) -> Result<(QuotaRead, Option<QuotaPublisher>)> {
        self.require_quota_auth_revision(auth_revision)?;
        let abandoned =
            |result: &QuotaRead| result.borrow().is_none() && result.has_changed().is_err();
        if let Some(result) = self.quota_reads.get(key)
            && !abandoned(result)
        {
            return Ok((result.clone(), None));
        }
        if !can_start {
            return Err(catalog_shutting_down());
        }
        if self.quota_reads.len() >= MAX_CACHED_SCOPES {
            self.quota_reads.retain(|_, result| !abandoned(result));
            if self.quota_reads.len() >= MAX_CACHED_SCOPES {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "quota refresh capacity exhausted",
                ));
            }
        }
        let (publish, result) = watch::channel(None);
        self.quota_reads.insert(key.clone(), result.clone());
        Ok((result, Some(publish)))
    }

    fn finish_quota_read(
        &mut self,
        key: QuotaCacheKey,
        auth_revision: u64,
        publish: QuotaPublisher,
        outcome: Result<HarnessQuotaResponse>,
    ) {
        if let Err(error) = self.require_quota_auth_revision(auth_revision) {
            publish.send_replace(Some(Err(error)));
            return;
        }
        let outcome = match outcome {
            Ok(response) => self
                .insert_quota(key.clone(), response.clone(), auth_revision)
                .map(|()| response),
            Err(error) => Err(error),
        };
        self.quota_reads.remove(&key);
        publish.send_replace(Some(outcome));
    }

    fn require_quota_auth_revision(&self, auth_revision: u64) -> Result<()> {
        if self.auth_revision != auth_revision {
            return Err(quota_source_changed());
        }
        Ok(())
    }

    pub(in crate::router) fn doctor_quota(
        &self,
        harness: &str,
        now: i64,
        stream_at: Option<i64>,
    ) -> (bool, Option<QuotaProjection>) {
        let Some(response) = self
            .quotas
            .values()
            .filter(|q| q.harness == harness && stream_at.is_none_or(|at| q.fetched_at_ms >= at))
            .max_by_key(|q| q.fetched_at_ms)
            .filter(|q| quota_fresh(q.fetched_at_ms, q.ttl_ms, now))
        else {
            return (false, None);
        };
        let signed_out = response
            .details
            .as_ref()
            .is_some_and(|d| d["code"] == "auth_required");
        (signed_out, quota_projection(response, None, now))
    }

    fn get_quota(
        &self,
        key: &QuotaCacheKey,
        now: i64,
        auth_revision: u64,
    ) -> Result<Option<HarnessQuotaResponse>> {
        self.require_quota_auth_revision(auth_revision)?;
        Ok(self
            .quotas
            .get(key)
            .filter(|entry| quota_fresh(entry.fetched_at_ms, entry.ttl_ms, now))
            .cloned())
    }

    /// Insert under the private canonical identity (`key`); the response
    /// keeps its public display `scope`. The two are separate on purpose:
    /// display is for operators, the key is for cache correctness.
    fn insert_quota(
        &mut self,
        key: QuotaCacheKey,
        entry: HarnessQuotaResponse,
        auth_revision: u64,
    ) -> Result<()> {
        self.require_quota_auth_revision(auth_revision)?;
        evict_quotas(&mut self.quotas, entry.fetched_at_ms);
        self.quotas.insert(key, entry);
        Ok(())
    }
}

fn evict_quotas(map: &mut HashMap<QuotaCacheKey, HarnessQuotaResponse>, now: i64) {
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

pub(crate) use eliot_core::api::harness::QuotaMapping;

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct QuotaHeadroom {
    pub max_used: Option<f64>,
    pub reset_ms: Option<i64>,
}

/// Fresh allowance for a model on this account.
pub(crate) struct QuotaProjection {
    pub exhausted: bool,
    pub available: bool,
    pub mapping: QuotaMapping,
    pub headroom: QuotaHeadroom,
}

#[derive(Clone, Debug)]
pub(crate) struct ScopedQuota {
    pub(crate) response: HarnessQuotaResponse,
    pub(crate) route_verified: bool,
}

/// Routing and catalogue availability share a single verified, fresh quota projection.
pub(crate) fn projected_quota(
    quota: &ScopedQuota,
    model: Option<&str>,
    now: i64,
) -> Option<QuotaProjection> {
    if !quota.route_verified {
        return None;
    }
    quota_projection(&quota.response, model, now)
}

fn quota_projection(
    response: &HarnessQuotaResponse,
    model: Option<&str>,
    now: i64,
) -> Option<QuotaProjection> {
    if response.status != eliot_core::api::HARNESS_QUOTA_SUPPORTED
        || !quota_fresh(response.fetched_at_ms, response.ttl_ms, now)
    {
        return None;
    }
    let details = response
        .details
        .as_ref()
        .filter(|details| details.is_object())?;
    let readback = HarnessCapabilities::of(&response.harness).quota_readback?;
    let evidence = (readback.evidence)(details, model)?;
    let (exhausted, available, mapping, headroom) = match evidence {
        QuotaEvidence::Windows {
            applicable,
            complete,
        } => {
            let exhausted = applicable
                .iter()
                .any(|(window, _)| window_exhausted(window, now));
            let available = complete
                && !applicable.is_empty()
                && applicable
                    .iter()
                    .all(|(window, _)| window_has_headroom(window, now));
            let headroom = if complete {
                quota_headroom(applicable.iter().map(|(window, _)| window), now)
            } else {
                QuotaHeadroom::default()
            };
            let mapping = applicable
                .into_iter()
                .filter(|(window, _)| window_exhausted(window, now) == exhausted)
                .map(|(_, mapping)| mapping)
                .min_by_key(|mapping| *mapping != QuotaMapping::ExactId)
                .unwrap_or(QuotaMapping::Unmapped);
            (exhausted, available, mapping, headroom)
        }
        QuotaEvidence::Tiered(windows) => {
            // The primary account bucket and explicit native limit signals govern
            // exhaustion. Secondary and per-model buckets only affect headroom.
            let exhausted = windows.spend_control_reached
                || windows.limit_reached
                || windows
                    .remaining_percent
                    .is_some_and(|remaining| remaining <= 0)
                || !windows.credits_present && window_exhausted(&windows.account[0], now);
            let available = !exhausted
                && windows.ordinary_usage_allowed
                && windows
                    .account
                    .iter()
                    .all(|window| window_has_headroom(window, now))
                && (!windows.model_limits_reported
                    || windows.model.as_ref().is_some_and(|pair| {
                        pair.iter().all(|window| window_has_headroom(window, now))
                    }));
            let mapping = if !exhausted && windows.model.is_some() {
                QuotaMapping::ExactId
            } else {
                QuotaMapping::Group("primary".into())
            };
            let headroom = quota_headroom(
                windows.account.iter().chain(windows.model.iter().flatten()),
                now,
            );
            (exhausted, available, mapping, headroom)
        }
    };
    Some(QuotaProjection {
        exhausted,
        available,
        mapping,
        headroom,
    })
}

fn window_exhausted(window: &QuotaWindowFacts, now: i64) -> bool {
    window.used_percent.is_some_and(|used| used >= 100.0)
        && window.reset_ms.is_none_or(|reset| reset > now)
}

fn window_has_headroom(window: &QuotaWindowFacts, now: i64) -> bool {
    window.used_percent.is_some_and(|used| used < 100.0)
        && window.reset_ms.is_some_and(|reset| reset > now)
}

fn quota_headroom<'a>(
    windows: impl Iterator<Item = &'a QuotaWindowFacts>,
    now: i64,
) -> QuotaHeadroom {
    let mut headroom = QuotaHeadroom::default();
    for window in windows {
        let Some(used) = window
            .used_percent
            .filter(|_| window.reset_ms.is_none_or(|reset| reset > now))
        else {
            continue;
        };
        if headroom.max_used.is_none_or(|prior| used > prior) {
            headroom.max_used = Some(used);
            headroom.reset_ms = window.reset_ms;
        }
    }
    headroom
}

fn quota_usage_windows(
    response: &HarnessQuotaResponse,
    now: i64,
) -> Vec<eliot_core::api::harness::QuotaWindowBounds> {
    response
        .details
        .as_ref()
        .zip(HarnessCapabilities::of(&response.harness).quota_readback)
        .map_or_else(Vec::new, |(details, readback)| {
            (readback.usage_windows)(details, now)
        })
}

/// Catalogue membership establishes identity, not account availability.
/// Only complete hold readback plus affirmative, fresh native quota signals
/// can establish availability. Unsupported and missing signals stay unknown.
pub(crate) fn availability(
    held: Option<bool>,
    quota: Option<&ScopedQuota>,
    model: &str,
    now: i64,
) -> &'static str {
    use eliot_core::api::harness::{CATALOG_AVAILABLE, CATALOG_HELD, CATALOG_UNKNOWN};
    if held == Some(true) {
        return CATALOG_HELD;
    }
    let Some(quota) = quota.filter(|_| held == Some(false)) else {
        return CATALOG_UNKNOWN;
    };
    // One normalized projection serves every harness: affirmative headroom
    // on every recognized window establishes availability, anything else
    // stays unknown. Membership alone never proves availability. Freshness
    // shares the routing entry point below, so a stale observation can
    // neither skip a route nor mark a model available.
    if projected_quota(quota, Some(model), now).is_some_and(|projection| projection.available) {
        CATALOG_AVAILABLE
    } else {
        CATALOG_UNKNOWN
    }
}

/// Shared freshness gate for routing and the catalogue: an observation past
/// its TTL is rejected by both through [`projected_quota`].
pub(crate) fn quota_fresh(fetched_at_ms: i64, ttl_ms: u64, now: i64) -> bool {
    fetched_at_ms >= 0 && now >= 0 && (now.saturating_sub(fetched_at_ms) as u64) <= ttl_ms
}

#[cfg(test)]
mod quota_auth_revision_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn quota_profile_command_uses_native_file_metadata_without_probing() {
        assert!(!quota_profile_command_candidate("fixture-reader"));
        assert!(!quota_profile_command_candidate("./fixture-reader"));
        let current = std::env::current_exe().unwrap();
        let wrapper = current.with_file_name("fixture-reader.cmd");
        assert!(!quota_profile_command_candidate(wrapper.to_str().unwrap()));
        let explicit = current.to_str().unwrap();
        assert!(quota_profile_command_candidate(explicit));
        assert!(
            fingerprint_quota_profile_command(explicit)
                .unwrap()
                .is_current()
        );
        let missing =
            current.with_file_name(format!("not-installed-{}.exe", ulid::Ulid::generate()));
        assert!(quota_profile_command_candidate(missing.to_str().unwrap()));
        assert!(fingerprint_quota_profile_command(missing.to_str().unwrap()).is_none());
    }

    fn shared_test_key(scope: &str) -> QuotaCacheKey {
        QuotaCacheKey {
            scope: ModelSourceIdentity {
                scope: scope.to_owned(),
                pinned_route: false,
            },
            executable: None,
        }
    }

    #[tokio::test]
    async fn quota_shares_one_publisher_without_cancelling_other_waiters() {
        let mut cache = CatalogCache::default();
        let key = shared_test_key("shared");
        let other = shared_test_key("other");
        let revision = cache.auth_revision;
        let (first, owner) = cache.reserve_quota_read(&key, revision, true).unwrap();
        let owner = owner.unwrap();
        let (short, no_owner) = cache.reserve_quota_read(&key, revision, true).unwrap();
        assert!(no_owner.is_none());
        let (_, independent) = cache.reserve_quota_read(&other, revision, true).unwrap();
        assert!(independent.is_some());

        let deadline = Instant::now() + Duration::from_millis(10);
        assert_eq!(
            wait_for_quota_read(short, deadline).await.unwrap_err().code,
            ErrorCode::Timeout
        );
        let (long, no_owner) = cache.reserve_quota_read(&key, revision, true).unwrap();
        assert!(no_owner.is_none());
        let response = quota_fixture_reply();
        cache.finish_quota_read(key.clone(), revision, owner, Ok(response.clone()));
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            wait_for_quota_read(first, deadline)
                .await
                .unwrap()
                .fetched_at_ms,
            response.fetched_at_ms
        );
        assert_eq!(
            wait_for_quota_read(long, deadline).await.unwrap().scope,
            response.scope
        );
        assert!(cache.get_quota(&key, 101, revision).unwrap().is_some());

        for code in [ErrorCode::Busy, ErrorCode::Unknown] {
            let (waiting, publisher) = cache.reserve_quota_read(&other, revision, true).unwrap();
            let publisher = if code == ErrorCode::Busy {
                assert!(publisher.is_none());
                independent.as_ref().unwrap().clone()
            } else {
                publisher.unwrap()
            };
            cache.finish_quota_read(
                other.clone(),
                revision,
                publisher,
                Err(Error::new(code.clone(), "fixture")),
            );
            assert_eq!(
                wait_for_quota_read(waiting, deadline)
                    .await
                    .unwrap_err()
                    .code,
                code
            );
            assert!(cache.get_quota(&other, 101, revision).unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn quota_stale_completion_cannot_remove_new_login_reservation() {
        let mut cache = CatalogCache::default();
        let key = shared_test_key("same-key");
        let old_revision = cache.auth_revision;
        let (old, owner) = cache.reserve_quota_read(&key, old_revision, true).unwrap();
        cache.invalidate_auth();
        let new_revision = cache.auth_revision;
        let (new, new_owner) = cache.reserve_quota_read(&key, new_revision, true).unwrap();
        let response = quota_fixture_reply();
        cache.finish_quota_read(
            key.clone(),
            old_revision,
            owner.unwrap(),
            Ok(response.clone()),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            wait_for_quota_read(old, deadline).await.unwrap_err().code,
            ErrorCode::Unavailable
        );
        let (joined, no_owner) = cache.reserve_quota_read(&key, new_revision, true).unwrap();
        assert!(no_owner.is_none());
        assert!(cache.get_quota(&key, 101, new_revision).unwrap().is_none());
        cache.finish_quota_read(key, new_revision, new_owner.unwrap(), Ok(response.clone()));
        assert_eq!(
            wait_for_quota_read(new, deadline).await.unwrap().scope,
            response.scope
        );
        assert_eq!(
            wait_for_quota_read(joined, deadline).await.unwrap().scope,
            response.scope
        );
    }

    fn quota_fixture_reply() -> HarnessQuotaResponse {
        HarnessQuotaResponse {
            harness: "fixture-harness".to_owned(),
            scope: "fixture-scope".to_owned(),
            fetched_at_ms: 100,
            ttl_ms: 1000,
            credential: "previous-login".to_owned(),
            status: eliot_core::api::HARNESS_QUOTA_SUPPORTED.to_owned(),
            note: None,
            details: None,
            effective_reserve_percent: 0,
            reserve_readback: None,
            observed_usage: Vec::new(),
        }
    }

    #[test]
    fn reader_replacement_changes_the_verified_quota_key() {
        struct Scratch(std::path::PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let file = Scratch(
            std::env::temp_dir().join(format!("swarm-quota-reader-{}", ulid::Ulid::generate())),
        );
        std::fs::write(&file.0, b"first").unwrap();
        let path = file.0.to_str().unwrap();
        let before = crate::adhoc::VersionKey::read(path).unwrap();

        let mut cache = CatalogCache::default();
        let revision = cache.auth_revision;
        let scope = ModelSourceIdentity {
            scope: "fixture-source".to_owned(),
            pinned_route: false,
        };
        let old = QuotaCacheKey {
            scope: scope.clone(),
            executable: Some(before.clone()),
        };
        cache
            .insert_quota(old.clone(), quota_fixture_reply(), revision)
            .unwrap();
        assert!(cache.get_quota(&old, 101, revision).unwrap().is_some());
        assert!(before.is_current());

        std::fs::write(&file.0, b"changed reader contents").unwrap();
        let after = crate::adhoc::VersionKey::read(path).unwrap();
        let fresh = QuotaCacheKey {
            scope,
            executable: Some(after.clone()),
        };
        assert!(!before.is_current());
        assert!(after.is_current());
        assert!(cache.get_quota(&fresh, 101, revision).unwrap().is_none());
    }

    #[test]
    fn quota_reads_cannot_cross_a_login_invalidation() {
        let mut cache = CatalogCache::default();
        let source = QuotaCacheKey {
            scope: ModelSourceIdentity {
                scope: "fixture-source".to_owned(),
                pinned_route: false,
            },
            executable: None,
        };
        let mut reply = quota_fixture_reply();
        let previous = cache.auth_revision;
        cache
            .insert_quota(source.clone(), reply.clone(), previous)
            .unwrap();
        assert_eq!(
            cache
                .get_quota(&source, 101, previous)
                .unwrap()
                .unwrap()
                .credential,
            "previous-login"
        );

        cache.invalidate_auth();
        let current = cache.auth_revision;
        assert_ne!(current, previous);
        assert_eq!(
            cache
                .insert_quota(source.clone(), reply.clone(), previous)
                .unwrap_err()
                .code,
            ErrorCode::Unavailable
        );
        assert!(cache.get_quota(&source, 101, current).unwrap().is_none());

        reply.credential = "current-login".to_owned();
        cache.insert_quota(source.clone(), reply, current).unwrap();
        assert_eq!(
            cache
                .get_quota(&source, 101, previous)
                .expect_err("stale reader")
                .code,
            ErrorCode::Unavailable
        );
        assert_eq!(
            cache
                .get_quota(&source, 101, current)
                .unwrap()
                .unwrap()
                .credential,
            "current-login"
        );
    }
}

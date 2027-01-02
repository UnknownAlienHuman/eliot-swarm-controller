use super::*;
use eliot_core::api::{
    DoctorHarnessEntry, HarnessCheckOutcome, HarnessDoctorRequest, HarnessDoctorResponse,
    HeavyAgentTotals, HeavyEpisodeView, MaintenanceRunRequest, MaintenanceRunResponse,
    ObserveHeavyRequest, ObserveHeavyResponse, ProviderClearHoldRequest, ProviderHoldsRequest,
    UsageSummaryRequest,
};

impl Router {
    pub(super) async fn provider_holds(
        &self,
        params: RpcParams<'_, eliot_core::api::ProviderHoldsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProviderHoldsResponse>> {
        require_owner(principal)?;
        let request: ProviderHoldsRequest = params.decode()?;
        request.validate()?;
        let response = self
            .read_snapshot(move |store| {
                store.list_provider_holds(request.after.as_deref(), request.effective_limit())
            })
            .await?;
        RpcReply::encode_internal(response, "provider hold page could not be encoded")
    }

    pub(super) async fn provider_clear_hold(
        &self,
        params: RpcParams<'_, eliot_core::api::ProviderClearHoldRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProviderClearHoldResponse>> {
        require_owner(principal)?;
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "provider correction contains a known credential",
            ));
        }
        let request: ProviderClearHoldRequest = params.decode()?;
        request.validate()?;
        let change = {
            let mut store = self.inner.store.admission().await;
            check_binding(store.read()?)?;
            let change = store.write(|s, now| s.clear_provider_hold("owner", &request, now))?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        self.signal_launch_wake();
        RpcReply::encode_internal(change.value, "provider correction could not be encoded")
    }

    /// Fleet heavy-work readback over a window: closed `activity.heavy`
    /// episodes per Agent with totals, newest episodes first. The Owner reads
    /// every Agent; an Agent principal reads itself or one scope-authorized
    /// Agent, exactly like the other Agent reads.
    pub(super) async fn observe_heavy(
        &self,
        params: RpcParams<'_, eliot_core::api::ObserveHeavyRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ObserveHeavyResponse>> {
        let request: ObserveHeavyRequest = params.decode()?;
        request.validate()?;
        let (filter, generation) = match principal {
            Principal::Owner => (
                request.agent.clone().map(|agent| vec![agent]),
                request.generation,
            ),
            Principal::Agent { id, generation } => {
                let target = request.agent.as_deref().unwrap_or(id);
                let generation_filter = if target == id {
                    Some(request.generation.unwrap_or(*generation))
                } else {
                    request.generation
                };
                (Some(vec![target.to_owned()]), generation_filter)
            }
            Principal::RemoteAccess(..) | Principal::Attempt(..) | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "heavy work needs the owner or an Agent principal",
                ));
            }
        };
        let window_secs = request.effective_window_secs();
        let since =
            now_ms().saturating_sub(i64::try_from(window_secs).unwrap_or(0).saturating_mul(1000));
        let principal = principal.clone();
        let target = request.agent.clone();
        let (rows, truncated) = self
            .read_snapshot(move |store| {
                if let Principal::Agent { id, .. } = &principal {
                    let target = target.as_deref().unwrap_or(id);
                    hierarchy::authorize_agent_read(store, &principal, target, request.generation)?;
                }
                store.heavy_episodes(
                    filter.as_deref(),
                    generation,
                    since,
                    eliot_core::api::MAX_HEAVY_EPISODES,
                )
            })
            .await?;
        let mut by_agent: HashMap<String, Vec<HeavyEpisodeView>> = HashMap::new();
        for row in rows {
            match HeavyEpisodeView::from_record(&row.agent, row.generation, &row.data) {
                Ok(view) => by_agent.entry(row.agent).or_default().push(view),
                Err(_) => {
                    return Err(Error::new(
                        ErrorCode::Internal,
                        "heavy episode journal is malformed",
                    ));
                }
            }
        }
        let mut agents = Vec::new();
        for (agent, mut episodes) in by_agent {
            episodes.sort_by(|left, right| {
                right
                    .ended_at
                    .cmp(&left.ended_at)
                    .then(right.started_at.cmp(&left.started_at))
            });
            let mut total_duration_ms: u64 = 0;
            let mut total_cpu_ms: u64 = 0;
            let mut peak_rss_bytes: u64 = 0;
            for episode in &episodes {
                total_duration_ms = total_duration_ms
                    .saturating_add(u64::try_from(episode.duration_ms).unwrap_or(0));
                total_cpu_ms =
                    total_cpu_ms.saturating_add(u64::try_from(episode.cpu_ms).unwrap_or(0));
                peak_rss_bytes = peak_rss_bytes.max(episode.peak_rss_bytes);
            }
            agents.push(HeavyAgentTotals {
                agent,
                episodes,
                total_duration_ms,
                total_cpu_ms,
                peak_rss_bytes,
            });
        }
        agents.sort_by(|left, right| left.agent.cmp(&right.agent));
        let response = ObserveHeavyResponse {
            window_secs,
            since,
            agents,
            truncated,
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "heavy work is invalid"))?;
        RpcReply::encode_internal(response, "heavy work could not be encoded")
    }

    pub(super) async fn harness_doctor(
        &self,
        params: RpcParams<'_, HarnessDoctorRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<HarnessDoctorResponse>> {
        require_owner(principal)?;
        params.decode()?;
        let inventory = self
            .harness_inventory(std::time::Instant::now() + crate::adhoc::discovery_budget())
            .await?;
        let router = self.clone();
        let response = self
            .read_snapshot(move |store| {
                let harnesses = Self::doctor_harnesses(
                    store,
                    &inventory.harnesses,
                    Some(&router.inner.catalog_cache),
                )?;
                let issues = router.doctor_issues(store, &inventory.harnesses, &harnesses)?;
                Ok(HarnessDoctorResponse { harnesses, issues })
            })
            .await?;
        RpcReply::encode_internal(response, "could not encode doctor response")
    }

    pub(super) fn doctor_harnesses(
        store: &eliot_store::Store,
        entries: &[eliot_core::api::HarnessEntry],
        cache: Option<&Mutex<catalog::CatalogCache>>,
    ) -> Result<Vec<DoctorHarnessEntry>> {
        let now = now_ms();
        let stream = store.stream_quotas(now)?;
        let mut result = Vec::new();
        for entry in entries {
            let harness = entry.harness.clone();
            let installed = entry.installed;
            let version = entry.version.clone();
            let health = version
                .as_deref()
                .map(|v| store.harness_health(&harness, v))
                .transpose()?
                .flatten();
            let check_outcome = health
                .as_ref()
                .map_or(HarnessCheckOutcome::NotUsedYet, |s| s.outcome);
            let failure_error = health.and_then(|s| s.failure_error);
            let (login, hold) = store.harness_account(&harness)?;
            let observation = stream.get(&harness);
            let (signed_out, quota) = cache.map_or((false, None), |cache| {
                cache.lock_recover().doctor_quota(
                    &harness,
                    now,
                    observation.map(|q| q.observed_at_ms),
                )
            });
            let window = observation.and_then(|q| {
                q.windows
                    .iter()
                    .filter(|w| w.resets_at_ms.is_none_or(|at| at > now))
                    .max_by(|a, b| a.used_percent.total_cmp(&b.used_percent))
            });
            let signed_in = signed_out.then_some(false).or(login).or_else(|| {
                (hold.is_some()
                    || window.is_some()
                    || quota.is_some()
                    || check_outcome == HarnessCheckOutcome::Works)
                    .then_some(true)
            });
            let (used, reset) = match quota {
                Some(q) if q.exhausted => (Some(100.0), q.headroom.reset_ms),
                Some(q) => (q.headroom.max_used, q.headroom.reset_ms),
                None => (
                    window.map(|w| w.used_percent),
                    window.and_then(|w| w.resets_at_ms),
                ),
            };
            let quota_remaining_percent =
                used.map(|used| (100.0 - used).ceil().clamp(0.0, 100.0) as u8);
            let quota_limited = hold.is_some() || quota_remaining_percent == Some(0);
            let mut actions = Vec::new();
            if !installed {
                actions.push(format!("install {harness} and check Settings > Models"));
            } else {
                if signed_in == Some(false) {
                    actions.push(if HarnessCapabilities::supports_login(&harness) {
                        format!("swarm auth login --harness {harness}")
                    } else {
                        HarnessCapabilities::of(&harness)
                            .manual_login
                            .unwrap_or("sign in through Settings > Models")
                            .into()
                    });
                }
                if quota_limited {
                    actions.push("wait or choose another model in Settings > Routing".into());
                } else if quota_remaining_percent.is_none()
                    && signed_in != Some(false)
                    && HarnessCapabilities::of(&harness).quota_readback.is_some()
                {
                    actions.push(format!("swarm quota --harness {harness}"));
                }
                if version.is_none() {
                    actions.push(format!(
                        "check {harness} --version and the executable in Settings > Profiles"
                    ));
                }
                if failure_error.is_some() {
                    actions.push(
                        "repair or update in Settings > Models and run an Agent explicitly".into(),
                    );
                } else if check_outcome != HarnessCheckOutcome::Works
                    && version.is_some()
                    && signed_in != Some(false)
                    && !quota_limited
                {
                    actions
                        .push("choose a model in Settings > Models, then launch an Agent".into());
                }
            }
            result.push(DoctorHarnessEntry {
                harness,
                installed,
                version,
                signed_in,
                quota_remaining_percent,
                quota_retry_at_ms: reset,
                route_quota_retry_at_ms: hold,
                check_outcome,
                failure_error,
                action: actions.join("; "),
            });
        }
        Ok(result)
    }

    pub(super) async fn usage_summary(
        &self,
        params: RpcParams<'_, eliot_core::api::UsageSummaryRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::UsageSummaryResponse>> {
        let request: UsageSummaryRequest = params.decode()?;
        request.validate()?;
        let (router, principal, params) =
            (self.clone(), principal.clone(), params.as_value().clone());
        let response = self
            .read_snapshot(move |store| {
                let principal = &principal;
                router.reauthorize_remote_on(store, principal, "usage.summary", &params)?;
                let caller = match principal {
                    Principal::Owner | Principal::RemoteAccess(..) => None,
                    Principal::Agent { id, generation } => {
                        if let Some(target) = request.agent.as_deref() {
                            hierarchy::authorize_agent_read(
                                store,
                                principal,
                                target,
                                request.generation,
                            )?;
                        } else if let Some(root) = request.root.as_deref() {
                            hierarchy::authorize_agent_read(store, principal, root, None)?;
                        }
                        Some((id.as_str(), *generation))
                    }
                    Principal::Attempt(..) | Principal::Swarm(_) => {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "usage summary needs the owner or an Agent principal",
                        ));
                    }
                };
                store.summarize_usage(request, caller)
            })
            .await?;
        RpcReply::encode_internal(response, "usage summary could not be encoded")
    }

    /// Owner-triggered retention pass: reload the daemon retention settings
    /// and run the same bounded epochs as the hourly tick, returning the
    /// pruned counts and the retained-event watermark.
    pub(super) async fn maintenance_run(
        &self,
        params: RpcParams<'_, eliot_core::api::MaintenanceRunRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::MaintenanceRunResponse>> {
        require_owner(principal)?;
        let request: MaintenanceRunRequest = params.decode()?;
        request.validate()?;
        #[cfg(any(windows, target_os = "linux"))]
        let cargo_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let policy = self.secret_policy_snapshot();
        let now = now_ms();
        let retention = crate::config::load_daemon_config(&self.inner.data_root)?.retention;
        let report = crate::maintenance::run_now(
            &self.inner.store,
            self.projection_readers(),
            &self.inner.data_root,
            &retention,
            &policy,
            now,
        )
        .await?;
        #[cfg(any(windows, target_os = "linux"))]
        if let Err(error) = self.maintain_check_cargo_targets(cargo_deadline).await {
            crate::logging::record(
                &policy,
                "daemon.check_cargo_maintenance_failed",
                &[("code", error.code.as_str())],
                None,
            );
        }
        let response = MaintenanceRunResponse {
            events_deleted: report.events_deleted,
            pruned_through: report.pruned_through,
            commands_deleted: report.commands_deleted,
            writes_deleted: report.writes_deleted,
            mail_deleted: report.mail_deleted,
            processes_deleted: report.processes_deleted,
        };
        request.validate_response(&response)?;
        RpcReply::encode_internal(response, "maintenance.run result could not be encoded")
    }
}

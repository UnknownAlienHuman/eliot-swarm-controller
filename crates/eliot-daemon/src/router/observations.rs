use super::*;
use eliot_core::api::{
    DoctorHarnessEntry, HarnessCheckOutcome, HarnessDoctorRequest, HarnessDoctorResponse,
    HeavyAgentTotals, HeavyEpisodeView, MaintenanceRunRequest, MaintenanceRunResponse,
    ObserveHeavyRequest, ObserveHeavyResponse, ProjectCheckConfiguration, ProviderClearHoldRequest,
    ProviderHoldsRequest, UsageScopeView, UsageSummaryRequest, UsageSummaryResponse,
};

const USAGE_SUMMARY_CACHE_CAPACITY: usize = 8;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct UsageSummaryCacheKey {
    agent: Option<String>,
    generation: Option<i64>,
    project: Option<String>,
    root: Option<String>,
    pairs: Vec<(i64, i64)>,
    agents_included: usize,
    truncated: bool,
}

#[derive(Default)]
pub(super) struct UsageSummaryCache {
    entries: HashMap<UsageSummaryCacheKey, (i64, i64, UsageSummaryResponse)>,
    order: VecDeque<UsageSummaryCacheKey>,
}

impl UsageSummaryCache {
    fn get(
        &mut self,
        key: &UsageSummaryCacheKey,
        revision: (i64, i64),
    ) -> Option<UsageSummaryResponse> {
        let (total_changes, data_version, response) = self.entries.get(key)?;
        if (*total_changes, *data_version) != revision {
            self.entries.remove(key);
            self.order.retain(|entry| entry != key);
            return None;
        }
        let response = response.clone();
        self.order.retain(|entry| entry != key);
        self.order.push_back(key.clone());
        Some(response)
    }

    fn insert(
        &mut self,
        key: UsageSummaryCacheKey,
        revision: (i64, i64),
        response: UsageSummaryResponse,
    ) {
        self.entries
            .insert(key.clone(), (revision.0, revision.1, response));
        self.order.retain(|entry| entry != &key);
        self.order.push_back(key);
        while self.order.len() > USAGE_SUMMARY_CACHE_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }
}

impl Router {
    pub(super) async fn provider_holds(
        &self,
        params: RpcParams<'_, eliot_core::api::ProviderHoldsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProviderHoldsResponse>> {
        require_owner(principal)?;
        let request: ProviderHoldsRequest = params.decode()?;
        request.validate()?;
        let readers = Arc::clone(&self.inner.projection_readers);
        let response = tokio::task::spawn_blocking(move || {
            readers.read(|store| {
                store.list_provider_holds(request.after.as_deref(), request.effective_limit())
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "provider hold reader failed"))??;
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
            let mut store = self.inner.store.lock().await;
            check_binding(&store)?;
            let change = store.clear_provider_hold("owner", &request, now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        self.signal_launch_arbitration();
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
            Principal::RemoteAccess(..)
            | Principal::MemoryInference { .. }
            | Principal::Attempt(..)
            | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "heavy work needs the owner or an Agent principal",
                ));
            }
        };
        let window_secs = request.effective_window_secs();
        let since =
            now_ms().saturating_sub(i64::try_from(window_secs).unwrap_or(0).saturating_mul(1000));
        let (rows, truncated) = {
            let store = self.inner.store.lock().await;
            if let Principal::Agent { id, .. } = principal {
                let target = request.agent.as_deref().unwrap_or(id);
                hierarchy::authorize_agent_read(&store, principal, target, request.generation)?;
            }
            store.heavy_episodes(
                filter.as_deref(),
                generation,
                since,
                eliot_core::api::MAX_HEAVY_EPISODES,
            )?
        };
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

    /// Read-only harness installation and self-check report per harness: the
    /// installed probe facts plus the single durable self-check fact (the
    /// installed version and when that version last passed, #932 item 3),
    /// with the doc section and the last `harness_contract_mismatch` seen.
    /// Recording a changed installed version marks it "not checked"; a new
    /// version is never refused. Owner only, like `harness.list`; starts no
    /// model turn and performs no inference.
    pub(super) async fn harness_doctor(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessDoctorRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessDoctorResponse>> {
        require_owner(principal)?;
        let request: HarnessDoctorRequest = params.decode()?;
        request.validate()?;
        let mut probes = Vec::new();
        for harness in eliot_core::api::harness::SUPPORTED_HARNESSES {
            probes.push((
                *harness,
                crate::adhoc::harness_installation_async(harness).await,
            ));
        }
        let missing_commands = crate::config::missing_profile_commands(&self.inner.data_root);
        let profile_command_issues = self.profile_command_issues(missing_commands, &probes);
        #[cfg(windows)]
        let windows_shell_issue = tokio::task::spawn_blocking(|| {
            let path = std::env::var_os("PATH").unwrap_or_default();
            eliot_plugin::install::windows_command_path(&path, true)
                .err()
                .map(|error| *error.message)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Windows shell custody check failed"))?;
        let store = self.inner.store.lock().await;
        let mut harnesses = Vec::new();
        for (harness, entry) in &probes {
            let installed = entry
                .get("installed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let version = entry
                .get("version")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let row = store.get_harness_check(harness)?.filter(|row| {
                version
                    .as_deref()
                    .zip(row.installed_version.as_deref())
                    .is_some_and(|(actual, recorded)| {
                        eliot_core::same_harness_version(harness, actual, recorded)
                    })
            });
            let checked = row.as_ref().filter(|row| row.version_checked());
            let check_outcome = row
                .as_ref()
                .map_or(HarnessCheckOutcome::NotChecked, |row| row.checked_outcome());
            let check_agent = version
                .as_deref()
                .map(|version| store.active_harness_check_agent(harness, version))
                .transpose()?
                .flatten();
            let contract_mismatch = store
                .latest_event_data("harness_contract_mismatch")?
                .and_then(|data| doctor_mismatch_text(&data));
            #[cfg(windows)]
            let contract_mismatch = if HarnessCapabilities::of(harness).windows_powershell_custody {
                windows_shell_issue.clone().or(contract_mismatch)
            } else {
                contract_mismatch
            };
            harnesses.push(DoctorHarnessEntry {
                harness: (*harness).to_owned(),
                installed,
                executable: serde_json::from_value(entry["executable"].clone()).ok(),
                launch_capabilities: version
                    .as_ref()
                    .and(HarnessCapabilities::of(harness).launch_capabilities),
                version,
                check_outcome,
                checked_version: checked.and_then(|row| row.checked_version.clone()),
                checked_at: checked.map(|row| row.checked_at),
                check_profile: checked
                    .and_then(|row| row.check_profile.clone())
                    .filter(|profile| !profile.is_empty()),
                check_agent,
                not_checked_reason: if checked.is_none() && installed {
                    Some(
                        row.as_ref()
                            .and_then(|row| row.not_checked_reason.clone())
                            .unwrap_or_else(|| eliot_core::NOT_CHECKED_NEW_VERSION.to_owned()),
                    )
                } else {
                    None
                },
                failure_step: checked.and_then(|row| row.failure_step.clone()),
                failure_error: checked.and_then(|row| row.failure_error.clone()),
                doc_section: eliot_core::harness_doc_section(harness).to_owned(),
                contract_mismatch,
            });
        }
        let (
            profile_first_calls,
            profile_first_calls_truncated,
            profile_native_child_usage,
            profile_native_child_usage_truncated,
        ) = store.doctor_usage_summaries()?;
        drop(store);
        let data_root = self.inner.data_root.clone();
        let ((owner_rules_drift, owner_rules_check_unavailable), project_checks) =
            tokio::task::spawn_blocking(move || {
                let owner_rules = match owner_rules_doctor::check(&data_root) {
                    Ok(files) => (files, false),
                    Err(_) => (Vec::new(), true),
                };
                let project_checks =
                    match crate::config::load_project_registration_config(&data_root) {
                        Ok(projects) => {
                            let registered = projects.len();
                            let mut unconfigured_projects: Vec<_> = projects
                                .into_iter()
                                .filter(|project| {
                                    project
                                        .policy
                                        .as_ref()
                                        .and_then(|policy| policy.check.as_ref())
                                        .is_none()
                                })
                                .map(|project| project.id)
                                .collect();
                            let configured = registered - unconfigured_projects.len();
                            unconfigured_projects.sort_unstable();
                            unconfigured_projects
                                .truncate(eliot_core::api::MAX_UNCONFIGURED_PROJECT_CHECKS);
                            ProjectCheckConfiguration::Available {
                                registered,
                                configured,
                                unconfigured_projects,
                            }
                        }
                        Err(_) => ProjectCheckConfiguration::Unavailable,
                    };
                (owner_rules, project_checks)
            })
            .await
            .unwrap_or(((Vec::new(), true), ProjectCheckConfiguration::Unavailable));
        let response = HarnessDoctorResponse {
            rpc_latency: Some(self.inner.rpc_latencies.report()),
            harnesses,
            profile_command_issues,
            profile_cyber_access_program_issues: self.doctor_cyber_access_program_issues().await,
            profile_first_calls,
            profile_first_calls_truncated,
            profile_native_child_usage,
            profile_native_child_usage_truncated,
            goal_check_deadlines: Vec::new(),
            attention_thresholds: Some(self.attention_thresholds().await?),
            owner_rules_drift,
            owner_rules_check_unavailable,
            project_checks: Some(project_checks),
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "harness doctor is invalid"))?;
        RpcReply::encode_internal(response, "harness doctor could not be encoded")
    }

    /// Bounded usage totals with explicit coverage over one Agent, project
    /// or tree scope. The Owner reads every retained generation in scope;
    /// an Agent principal reads only the pairs its frozen control scope
    /// allows, exactly like the other Agent reads. Scope expansion reuses
    /// the Store hierarchy bound; truncation and retention coverage stay
    /// explicit so a partial subtotal never presents as complete.
    pub(super) async fn usage_summary(
        &self,
        params: RpcParams<'_, eliot_core::api::UsageSummaryRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::UsageSummaryResponse>> {
        let request: UsageSummaryRequest = params.decode()?;
        request.validate()?;
        let response = {
            let store = self.inner.store.lock().await;
            self.reauthorize_remote_on(&store, principal, "usage.summary", params.as_value())?;
            store.ensure_committed_reads()?;
            let (pairs, agents_included, truncated) = match principal {
                Principal::Owner | Principal::RemoteAccess(..) => {
                    let resolved = store.resolve_usage_scope(&request)?;
                    (resolved.pairs, resolved.agents_included, resolved.truncated)
                }
                Principal::Agent { id, generation } => {
                    if let Some(target) = request.agent.as_deref() {
                        hierarchy::authorize_agent_read(
                            &store,
                            principal,
                            target,
                            request.generation,
                        )?;
                    } else if let Some(root) = request.root.as_deref() {
                        hierarchy::authorize_agent_read(&store, principal, root, None)?;
                    }
                    let resolved =
                        store.resolve_usage_scope_for_agent(&request, id, *generation)?;
                    (resolved.pairs, resolved.agents_included, resolved.truncated)
                }
                Principal::MemoryInference { .. }
                | Principal::Attempt(..)
                | Principal::Swarm(_) => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "usage summary needs the owner or an Agent principal",
                    ));
                }
            };
            let key = UsageSummaryCacheKey {
                agent: request.agent.clone(),
                generation: request.generation,
                project: request.project.clone(),
                root: request.root.clone(),
                pairs,
                agents_included,
                truncated,
            };
            let revision = store.usage_revision()?;
            let cached = self
                .inner
                .usage_summary_cache
                .lock_recover()
                .get(&key, revision);
            if let Some(response) = cached {
                response
            } else {
                let response = store.summarize_usage(
                    UsageScopeView {
                        agent: request.agent.clone(),
                        generation: request.generation,
                        project: request.project.clone(),
                        root: request.root.clone(),
                    },
                    &key.pairs,
                    key.agents_included,
                    key.truncated,
                )?;
                request
                    .validate_response(&response)
                    .map_err(|_| Error::new(ErrorCode::Internal, "usage summary is invalid"))?;
                let after = store.usage_revision()?;
                if after == revision {
                    self.inner.usage_summary_cache.lock_recover().insert(
                        key,
                        revision,
                        response.clone(),
                    );
                }
                response
            }
        };
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "usage summary is invalid"))?;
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
        if let Err(error) = self.reconcile_retained_command_evidence(None).await {
            crate::logging::record(
                &policy,
                "daemon.command_evidence_reconciliation_failed",
                &[],
                Some(&error),
            );
        }
        if let Err(error) = self.reconcile_historical_turn_evidence(None).await {
            crate::logging::record(
                &policy,
                "daemon.turn_history_reconciliation_failed",
                &[],
                Some(&error),
            );
        }
        let now = now_ms();
        let retention = crate::config::load_daemon_config(&self.inner.data_root)?.retention;
        let report = crate::maintenance::run_now(
            &self.inner.store,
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
            digests_deleted: report.digests_deleted,
            processes_deleted: report.processes_deleted,
        };
        request.validate_response(&response)?;
        RpcReply::encode_internal(response, "maintenance.run result could not be encoded")
    }
}

/// Bounded mismatch text for the doctor: the payload's message when present,
/// else the compact payload truncated to one short line. Shapes belong to
/// k68; the doctor never assumes them.
fn doctor_mismatch_text(data: &Value) -> Option<String> {
    if let Some(message) = data
        .get("message")
        .and_then(Value::as_str)
        .filter(|message| !message.trim().is_empty())
    {
        return Some(message.chars().take(256).collect());
    }
    let compact = serde_json::to_string(data).ok()?;
    if compact.is_empty() {
        return None;
    }
    Some(compact.chars().take(256).collect())
}

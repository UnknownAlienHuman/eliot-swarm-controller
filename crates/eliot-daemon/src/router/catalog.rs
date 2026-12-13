//! Bounded cached catalogue/quota scope derivation for `harness.models`
//! and `harness.quota`.
//!
//! Live cache reuse requires a frozen route verified against the reader's
//! private process environment. Public scope labels contain only route names.

use super::{MODE_OPEN, Principal, Router, catalog, now_ms, require_owner};
use super::{RpcParams, RpcReply};
use crate::adhoc::{DISCOVERY_RETRY_INTERVAL, DISCOVERY_RETRY_MAX, DiscoveryFailure};
use eliot_core::ErrorCode;
use eliot_core::api::harness::{
    CatalogueProvider, HARNESS_UI_PROTOCOL_VERSION, HarnessProfileField, HarnessUiCapabilities,
    ModelsCatalogWatchRequest, ModelsCatalogWatchResponse, NativeRoute, QuotaEvidence,
    QuotaWindowFacts,
};
use eliot_core::api::{
    CredentialRouteSelector, HARNESS_READ_TTL_MS, HarnessCandidate, HarnessCapabilities,
    HarnessEntry, HarnessListResponse, HarnessModelsRequest, HarnessModelsResponse,
    HarnessProcessProfile, HarnessQuotaRequest, HarnessQuotaResponse, ModelsCatalogEntry,
    ModelsCatalogFailure, ModelsCatalogRequest, ModelsCatalogResponse, RouteDefinition,
    RouteQualification, RouteQualificationBinding, RouteQualificationRefusal,
    RouteQualificationStatus, RouteQualificationTarget, RouteQualificationView,
    RouteQualifyRequest, RoutesQualificationRequest, RoutesQualificationResponse,
    SUPPORTED_HARNESSES, TaskHookSurface, TaskRouteCapability,
};
use eliot_core::{AcceptedRouteBinding, Agent, Error, Result};
use eliot_plugin::protocol::ModelCatalogue;
use eliot_plugin::sync::LockExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelReadMode {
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

impl Router {
    pub(super) async fn routes_qualification(
        &self,
        params: RpcParams<'_, RoutesQualificationRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<RoutesQualificationResponse>> {
        require_owner(principal)?;
        params.decode()?;
        let (routes_rev, routes) = {
            let store = self.inner.store.lock().await;
            let accepted = store.routes_definition()?;
            let routes = accepted
                .definition
                .into_iter()
                .flat_map(|definition| definition.route)
                .map(|route| {
                    let record = store.route_qualification(&route.id)?;
                    Ok((route, record))
                })
                .collect::<Result<Vec<_>>>()?;
            (accepted.routes_rev, routes)
        };
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let router = self.clone();
        let routes = crate::adhoc::blocking_discovery(deadline, move || {
            routes
                .into_iter()
                .map(|(route, record)| {
                    let binding = record
                        .as_ref()
                        .map(|record| {
                            Ok(RouteQualificationBinding {
                                target: router.route_qualification_target(
                                    &route,
                                    Some(&record.binding.target),
                                    deadline,
                                )?,
                                version: record.binding.version.clone(),
                                task_hook_config: record.binding.task_hook_config,
                            })
                        })
                        .transpose()?;
                    Ok((route.id, record, binding))
                })
                .collect::<Result<Vec<_>>>()
        })
        .await??;
        let store = self.inner.store.lock().await;
        if store.routes_definition()?.routes_rev != routes_rev {
            return Err(Error::new(
                ErrorCode::Conflict,
                "accepted routes changed during qualification read; read again",
            ));
        }
        let routes = routes
            .into_iter()
            .map(|(id, record, binding)| {
                if store.route_qualification(&id)? != record {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "qualification settled during the read; read again",
                    ));
                }
                let status = match binding {
                    Some(binding)
                        if crate::adhoc::uses_qualified_executable(&binding.target.harness)
                            && binding
                                .target
                                .executable
                                .as_ref()
                                .is_none_or(|file| file.sha256.is_none()) =>
                    {
                        RouteQualificationStatus::Stale
                    }
                    Some(binding) => store.check_route_qualification(&binding)?,
                    None => RouteQualificationStatus::Stale,
                };
                Ok((id, RouteQualificationView { status, record }))
            })
            .collect::<Result<_>>()?;
        RpcReply::encode_internal(
            RoutesQualificationResponse { routes_rev, routes },
            "route qualifications could not be encoded",
        )
    }

    pub(super) async fn routes_qualify(
        &self,
        params: RpcParams<'_, RouteQualifyRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<RouteQualification>> {
        require_owner(principal)?;
        let request = params.decode()?;
        let qualification = self.requalify_route(&request, None, true).await?;
        RpcReply::encode_internal(qualification, "route qualification could not be encoded")
    }

    /// Claim can submit a request for the selected route with its Task id.
    /// A matching request id reads back the same settled outcome.
    pub(crate) async fn requalify_route(
        &self,
        request: &RouteQualifyRequest,
        task_id: Option<&str>,
        owner_qualification: bool,
    ) -> Result<RouteQualification> {
        let route = {
            let store = self.inner.store.lock().await;
            if let Some(record) = store.route_qualification_receipt(request, task_id)? {
                return Ok(record);
            }
            store.selected_route(&request.route_id)?
        };
        if route.harness == "copilot" && !owner_qualification {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "the remote Copilot route requires an explicit Owner `swarm routes qualify`",
            ));
        }
        let verify_vendor = if route.harness == "copilot" {
            None
        } else {
            eliot_plugin::install::discovery_for(&route.harness)?
                .version_identity
                .and_then(|identity| identity.qualify_file)
        };
        if verify_vendor.is_some() && !owner_qualification {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "the executable requires an explicit Owner `swarm routes qualify`",
            ));
        }
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let router = self.clone();
        let (route, target, process_profile) =
            crate::adhoc::blocking_discovery(deadline, move || {
                let (mut target, process_profile) =
                    router.inspect_route_profile(&route, None, deadline)?;
                if verify_vendor.is_some()
                    && let Some(executable) = &mut target.executable
                {
                    crate::adhoc::record_executable_digest(executable, deadline)?;
                }
                Ok((route, target, process_profile))
            })
            .await??;
        {
            let mut store = self.inner.store.lock().await;
            if let Some(record) =
                store.request_route_qualification(request, task_id, &target, now_ms())?
            {
                return Ok(record);
            }
        }
        let mut version = None;
        let mut refusal = check_selected_route(&target, verify_vendor, deadline, &mut version)
            .await
            .err();
        if refusal.is_none()
            && HarnessCapabilities::of(&target.harness)
                .profile
                .cyber_access_program
            && target.process_profile_id != crate::adhoc::adhoc_profile_name(&target.harness)
        {
            let mut profile = self.resolve_profile_cached(&target.process_profile_id)?;
            if profile.get("cyber_access_program").is_some() {
                if Some(process_profile_revision(&profile, None)?) != target.process_profile_rev {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Codex profile changed during route qualification",
                    ));
                }
                let program = serde_json::from_value(profile["cyber_access_program"].clone())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::ProfileError,
                            "invalid Codex cyber access program",
                        )
                    })?;
                if let Some(executable) = &target.executable {
                    profile["cmd"] = Value::String(executable.path.clone());
                }
                profile["model"] = Value::String(target.model.clone());
                if self
                    .check_cyber_access_program(profile, deadline)
                    .await
                    .is_err()
                {
                    refusal =
                        Some(RouteQualificationRefusal::CyberAccessProgramUnverified { program });
                }
            }
        }
        let mut binding = RouteQualificationBinding {
            target,
            version,
            task_hook_config: None,
        };
        if refusal.is_none()
            && binding.task_hook_surface() == Some(TaskHookSurface::CodexAppServer0174)
        {
            binding.task_hook_config = self
                .check_task_hook_config(&binding.target, deadline)
                .await
                .unwrap_or(None);
        }
        let router = self.clone();
        let readback_deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let qualified = binding.target.clone();
        let current = crate::adhoc::blocking_discovery(readback_deadline, move || {
            router.route_qualification_target(&route, Some(&qualified), readback_deadline)
        })
        .await??;
        if current != binding.target {
            return Err(Error::new(
                ErrorCode::Conflict,
                "route qualification inputs changed during inspection; qualify the current route with a new id",
            ));
        }
        let launch_capabilities = binding
            .version
            .as_ref()
            .and(HarnessCapabilities::of(&binding.target.harness).launch_capabilities);
        let task_hook_surface = refusal
            .is_none()
            .then(|| binding.task_hook_surface())
            .flatten()
            .filter(|surface| {
                *surface != TaskHookSurface::CodexAppServer0174
                    || binding.task_hook_config.is_some()
            });
        let record = RouteQualification {
            binding,
            checked_at_ms: now_ms(),
            refusal,
            process_profile,
            launch_capabilities,
            task_hook_surface,
        };
        let mut store = self.inner.store.lock().await;
        let (record, event) = store.finish_route_qualification(request, task_id, record)?;
        if let Some(event) = event {
            self.publish_locked(&[event]);
        }
        Ok(record)
    }

    pub(crate) fn route_qualification_target(
        &self,
        route: &RouteDefinition,
        qualified: Option<&RouteQualificationTarget>,
        deadline: Instant,
    ) -> Result<RouteQualificationTarget> {
        let revision = qualified.and_then(|target| target.process_profile_rev.as_deref());
        let (mut target, _) = self.inspect_route_profile(route, revision, deadline)?;
        if let Some(current) = &mut target.executable
            && let Some(qualified) = qualified.and_then(|target| target.executable.as_ref())
            && current.file_revision_matches(qualified)
        {
            current.sha256.clone_from(&qualified.sha256);
        }
        Ok(target)
    }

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

    async fn check_task_hook_config(
        &self,
        target: &RouteQualificationTarget,
        deadline: Instant,
    ) -> Result<Option<[u8; 32]>> {
        let mut profile =
            self.route_profile_snapshot(&target.harness, &target.process_profile_id)?;
        if Some(process_profile_revision(&profile, None)?) != target.process_profile_rev {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task hook profile changed during qualification",
            ));
        }
        if let Some(executable) = &target.executable {
            profile["cmd"] = json!(executable.path);
        }
        profile["model"] = json!(target.model);
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        let route = crate::config::metadata_route(&profile)?;
        self.inner
            .plugin_host
            .qualify_task_hook_config(profile, route.environment, deadline.into())
            .await
    }

    pub(super) async fn doctor_cyber_access_program_issues(
        &self,
    ) -> std::collections::BTreeMap<String, String> {
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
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

    pub(in crate::router) async fn resolve_launch_executable(
        &self,
        profile: &str,
        harness: &str,
        cmd: Option<&str>,
        deadline: Instant,
    ) -> Result<HarnessCandidate> {
        if crate::adhoc::uses_qualified_executable(harness) {
            return crate::adhoc::resolve_qualified_executable(
                &self.inner.store,
                Some(profile),
                harness,
                cmd,
                deadline,
            )
            .await;
        }
        crate::adhoc::resolve_profile_command_until(profile, harness, cmd, deadline).await
    }

    /// Find a qualified replacement for the executable within the Agent's
    /// existing route. The retained account, native subject and process
    /// configuration still belong to the original session.
    pub(super) async fn qualified_resume_executable(
        &self,
        agent: &Agent,
        refresh: bool,
    ) -> Result<Option<RouteQualificationBinding>> {
        let capabilities = HarnessCapabilities::of(&agent.harness);
        if agent.observe_only
            || agent.is_harness_check()
            || !capabilities
                .launch_capabilities
                .is_some_and(|launch| launch.resume)
        {
            return Ok(None);
        }
        let frozen_route =
            agent.profile_snapshot[AcceptedRouteBinding::SNAPSHOT_FIELD]["route_id"].as_str();
        let Some(route) = ({
            let store = self.inner.store.lock().await;
            let routes = store.routes_definition()?.definition;
            routes.and_then(|routes| {
                let mut matching = routes.route.into_iter().filter(|route| {
                    route.qualification_profile() == agent.profile
                        && route.harness == agent.harness
                        && frozen_route.is_none_or(|id| route.id == id)
                });
                let route = matching.next()?;
                matching.next().is_none().then_some(route)
            })
        }) else {
            return Ok(None);
        };
        let retained = self
            .inner
            .store
            .lock()
            .await
            .route_qualification(&route.id)?;
        if !refresh
            && retained.as_ref().is_none_or(|record| {
                !resume_executable_changed(agent, &record.binding) && record.refusal.is_none()
            })
        {
            return Ok(None);
        }
        let router = self.clone();
        let selected = route.clone();
        let qualified = retained
            .as_ref()
            .map(|record| record.binding.target.clone());
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let target = crate::adhoc::blocking_discovery(deadline, move || {
            router.route_qualification_target(&selected, qualified.as_ref(), deadline)
        })
        .await??;
        if target.executable.as_ref().is_some_and(|executable| {
            agent.profile_snapshot["cmd"].as_str() == Some(executable.path.as_str())
                && agent.profile_snapshot["cmd_version"].is_null()
        }) {
            return Ok(None);
        }
        let record = match retained {
            Some(record) if record.binding.target == target => record,
            _ if refresh => {
                let request = RouteQualifyRequest {
                    id: ulid::Ulid::generate().to_string(),
                    route_id: route.id,
                };
                self.requalify_route(&request, None, false).await?
            }
            _ => return Ok(None),
        };
        let binding = &record.binding;
        if binding.target != target {
            return Ok(None);
        }
        if let Some(refusal) = &record.refusal {
            let failure = Error::new(ErrorCode::ProfileError, refusal.description());
            self.defer_agent_executable(agent, &record, &failure)
                .await?;
            return Ok(None);
        }
        if !resume_executable_changed(agent, binding) {
            return Ok(None);
        }
        let Some(executable) = binding.target.executable.as_ref() else {
            return Ok(None);
        };
        let notice_id = executable_upgrade_notice_id(agent, &record)?;
        if !refresh
            && self
                .inner
                .store
                .lock()
                .await
                .get_command(&notice_id)?
                .is_some()
        {
            return Ok(None);
        }
        let mut candidate = agent.clone();
        crate::adhoc::write_profile_command_snapshot(
            &mut candidate.profile_snapshot,
            HarnessCandidate {
                cmd: executable.path.clone(),
                version: binding.version.clone(),
            },
        )?;
        let mut source_state = {
            let store = self.inner.store.lock().await;
            let current = store.get_agent(&agent.id)?.filter(|current| {
                current.generation == agent.generation
                    && current.native_scope == agent.native_scope
                    && current.native_ref == agent.native_ref
                    && current.active_turn.is_none()
                    && current.profile_snapshot == agent.profile_snapshot
            });
            let Some(current) = current else {
                return Ok(None);
            };
            super::command::retained_resume_source(&store, &current)?
        };
        self.redact_native_value(&mut source_state);
        if let Err(error) = self
            .inner
            .plugin_host
            .validate_retained_start(candidate, Some(source_state))
            .await
        {
            self.defer_agent_executable(agent, &record, &error).await?;
            return Ok(None);
        }
        Ok(Some(record.binding))
    }

    async fn defer_agent_executable(
        &self,
        agent: &Agent,
        record: &RouteQualification,
        error: &Error,
    ) -> Result<()> {
        let id = executable_upgrade_notice_id(agent, record)?;
        if self.inner.store.lock().await.get_command(&id)?.is_none() {
            Box::pin(self.submit(
                &json!({
                    "id": id,
                    "verb": "notify",
                    "args": {
                        "title": "Harness upgrade deferred",
                        "message": format!("{} is keeping its previous {} executable. The replacement could not qualify for its retained session ({}).", agent.id, agent.harness, error.code),
                    }
                }),
                &Principal::Owner,
                "harness.upgrade",
            )).await?;
        }
        if agent.profile_snapshot["cmd"].as_str()
            == record
                .binding
                .target
                .executable
                .as_ref()
                .map(|executable| executable.path.as_str())
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "the retained executable path is also the unqualified replacement",
            ));
        }
        Ok(())
    }

    pub(super) fn route_profile_snapshot(&self, harness: &str, profile: &str) -> Result<Value> {
        use crate::adhoc::{AdhocAuth, adhoc_snapshot};
        if profile == crate::adhoc::adhoc_profile_name(harness) {
            adhoc_snapshot(harness, None, None, None, AdhocAuth::Skip, None)
        } else {
            self.resolve_profile_cached(profile)
        }
    }

    fn inspect_route_profile(
        &self,
        route: &RouteDefinition,
        previous_revision: Option<&str>,
        deadline: Instant,
    ) -> Result<(RouteQualificationTarget, Option<HarnessProcessProfile>)> {
        let profile = route.qualification_profile();
        let mut target = RouteQualificationTarget {
            route_id: route.id.clone(),
            harness: route.harness.clone(),
            model: route.model.clone(),
            account_id: route.account.clone(),
            process_profile_id: profile.to_owned(),
            process_profile_rev: None,
            credential_selector: None,
            executable: None,
            restrictions: Default::default(),
        };
        if route.harness == "copilot" {
            if route.model != "copilot-default" {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Copilot Task routes require the copilot-default model selector",
                ));
            }
            target.process_profile_rev = Some(qualification_metadata_digest(&json!([
                "github-copilot-agent-tasks",
                "2026-03-10",
                route.model,
                route.account,
            ]))?);
            // The Project's approved GitHub CLI and user binding are
            // checked at Task admission, where the Project is available.
            target.credential_selector = Some(CredentialRouteSelector {
                identity: qualification_metadata_digest(&json!([
                    "github-copilot-agent-tasks",
                    route.account,
                ]))?,
                applicable: true,
            });
            // Pin the adapter implementation, not a provider-side process. This
            // identity is only used to invalidate qualification after a binary
            // change; Task execution must route through the remote controller.
            let executable = std::env::current_exe()
                .ok()
                .and_then(|path| std::fs::canonicalize(path).ok())
                .and_then(|path| {
                    let metadata = std::fs::metadata(&path).ok()?;
                    let modified = metadata
                        .modified()
                        .ok()?
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()?;
                    Some(eliot_core::api::RouteExecutableIdentity {
                        path: path.to_string_lossy().into_owned(),
                        size: metadata.len(),
                        modified: (modified.as_secs(), modified.subsec_nanos()),
                        linux_file_revision: None,
                        sha256: None,
                    })
                });
            if let Some(mut identity) = executable {
                crate::adhoc::record_executable_digest(&mut identity, deadline)?;
                target.executable = Some(identity);
            }
            return Ok((target, None));
        }
        let snapshot = self.route_profile_snapshot(&route.harness, profile);
        let process_profile = if let Ok(snapshot) = snapshot
            && snapshot["harness"].as_str() == Some(&route.harness)
        {
            target.process_profile_rev =
                Some(process_profile_revision(&snapshot, previous_revision)?);
            target.restrictions = crate::config::process_restrictions(&snapshot)?;
            let capabilities = HarnessCapabilities::of(&route.harness);
            if capabilities.task_route_minimum.is_some() {
                target.credential_selector = Some(qualification_credential_selector(
                    &route.harness,
                    &snapshot,
                    self.inner.stand_store_root.as_deref(),
                )?);
            }
            if capabilities.launch_capabilities.is_some()
                || capabilities.task_route_minimum.is_some()
                || target.restrictions.require_shell_credential_protection
            {
                target.executable = crate::adhoc::profile_executable_identity(
                    &route.harness,
                    snapshot["cmd"].as_str(),
                    deadline,
                );
            }
            Some(HarnessProcessProfile {
                pass_env: snapshot["pass_env"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|name| name.as_str().map(str::to_owned))
                    .collect(),
                secret_refs: crate::config::harness_secret_refs(&snapshot)
                    .map(str::to_owned)
                    .collect(),
            })
        } else {
            None
        };
        Ok((target, process_profile))
    }

    pub(super) async fn models_catalog_watch(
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

    /// Read-only harness installation facts: no model turn, no inference.
    pub(super) async fn harness_list(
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

    async fn harness_inventory(&self, deadline: Instant) -> Result<HarnessListResponse> {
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
    async fn resolve_catalog_snapshot(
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
                        && catalog::documented_fallback_eligible(&error) =>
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

    async fn catalog_profile_command(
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
    async fn catalog_discovery<T>(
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

    /// The route an existing Agent's `configure` draws from: its frozen
    /// launch snapshot, never the current profile file. The label carries the
    /// exact Agent generation so a later profile edit cannot share its cache
    /// entry. Observed Agents have no Eliot launch route. OpenCode uses the
    /// captured generation to read the live session catalogue.
    async fn agent_catalog_snapshot(
        &self,
        agent: &str,
        harness: &str,
    ) -> Result<(Value, String, (String, i64))> {
        let agent = self
            .inner
            .store
            .lock()
            .await
            .get_agent(agent)?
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
        let label = format!("{}@{}g{}", agent.profile, agent.id, agent.generation);
        Ok((agent.profile_snapshot, label, (agent.id, agent.generation)))
    }

    /// Read-only native model catalogue for a harness: no model turn, no
    /// inference. Dedicated metadata readers use the harness's own catalogue
    /// and cache by verified route and executable. Claude can fall back to
    /// documented aliases when its native inventory is unavailable.
    pub(super) async fn harness_models(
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

    async fn harness_models_until(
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
                let (snapshot, label, identity) =
                    self.agent_catalog_snapshot(agent, &harness).await?;
                (Some(snapshot), label, None, Some(identity))
            }
            None => {
                let (snapshot, label, discovered) = self
                    .resolve_catalog_snapshot(&harness, profile, false, deadline)
                    .await?;
                (snapshot, label, discovered, None)
            }
        };
        let response = if let Some((agent, generation)) = live_identity.as_ref().filter(|_| {
            HarnessCapabilities::of(&harness)
                .manifest_extra_verbs
                .contains(&"models")
        }) {
            let (scope, credential) =
                catalog::describe_snapshot(&label, &harness, snapshot.as_ref());
            let raw = live_catalogue_until(
                deadline,
                self.inner.plugin_host.agent_models(agent, *generation),
            )
            .await?;
            catalog::native_models_response(&harness, "", scope, credential, raw)?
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
        if let Some((agent, generation)) = live_identity
            && !self
                .inner
                .store
                .lock()
                .await
                .get_agent(&agent)?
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

    pub(super) async fn resolve_launch_selection(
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

    pub(super) async fn launch_catalogue(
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
            let verify = |cmd: String, version: Option<String>| {
                let unversioned = || {
                    Error::new(
                        ErrorCode::Unavailable,
                        "model catalogue executable version could not be verified",
                    )
                };
                let version = version.ok_or_else(unversioned)?;
                let executable =
                    crate::adhoc::VersionKey::read(&cmd, None).ok_or_else(unversioned)?;
                Ok((cmd, executable, version))
            };
            let (cmd, executable, version) = match discovered {
                Some(candidate) => verify(candidate.cmd, candidate.version)?,
                None if crate::adhoc::uses_qualified_executable(harness) => {
                    let candidate = crate::adhoc::resolve_qualified_executable(
                        &self.inner.store,
                        Some(label),
                        harness,
                        Some(cmd),
                        deadline,
                    )
                    .await?;
                    verify(candidate.cmd, candidate.version)?
                }
                None => {
                    self.catalog_discovery(
                        harness,
                        CatalogDiscoverySource::Reader(cmd.to_owned()),
                        deadline,
                        async {
                            let (cmd, version) =
                                crate::adhoc::reader_executable(cmd, harness, deadline).await?;
                            verify(cmd, version)
                        },
                    )
                    .await?
                }
            };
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
                version,
                auth_revision: self.inner.catalog_cache.lock_recover().auth_revision,
                workspace: workspace_key,
            };
            let host = self.inner.plugin_host.clone();
            let router = self.clone();
            let harness = harness.to_owned();
            let scope = scope.clone();
            let credential = credential.clone();
            let route_pinned = cache_key.scope.pinned_route;
            let read = move |read_deadline: Instant| async move {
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
                    .models(profile, route.environment, workspace, read_deadline.into())
                    .await?;
                let mut response =
                    catalog::native_models_response(&harness, &cmd, scope, credential, raw)?;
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
                    documented_models.filter(|_| catalog::documented_fallback_eligible(&error))
                {
                    Ok(catalog::alias_fallback(
                        harness, documented, scope, credential,
                    ))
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
        read: impl FnOnce(Instant) -> F,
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
                    let (publish, result) = watch::channel(None);
                    cache.model_reads.insert(
                        key.clone(),
                        ModelRead {
                            running: Some(result.clone()),
                            failure: failure.clone(),
                        },
                    );
                    let router = self.clone();
                    let read = read(Instant::now() + crate::adhoc::DISCOVERY_BUDGET);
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
                        if let Ok(response) = &result {
                            cache.insert_models(key.clone(), response.clone());
                            cache.model_reads.remove(&key);
                        } else if let Err(error) = &result {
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
    pub(super) async fn harness_quota(
        &self,
        params: RpcParams<'_, eliot_core::api::HarnessQuotaRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::HarnessQuotaResponse>> {
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        require_owner(principal)?;
        let request: HarnessQuotaRequest = params.decode()?;
        let (harness, snapshot, label) = self.resolve_quota_target(request, deadline).await?;
        let evidence = self
            .quota_for_snapshot(harness, snapshot.clone(), label.clone(), deadline)
            .await?;
        let now = now_ms();
        let reserve_readback = snapshot.as_ref().map(|snapshot| {
            let quota = super::routing::route_quota(Some(&evidence), snapshot, now);
            eliot_core::api::harness::QuotaReserveReadback {
                status: quota.status,
                unmapped: quota.unmapped,
                hold_unknown: false,
            }
        });
        let mut response = evidence.response;
        response.reserve_readback = reserve_readback;
        if let Some(snapshot) = snapshot {
            response.effective_reserve_percent = 0;
            if evidence.route_verified && quota_fresh(response.fetched_at_ms, response.ttl_ms, now)
            {
                let windows = quota_usage_windows(&response, now);
                if !windows.is_empty() {
                    let profile = if label == "adhoc" {
                        crate::adhoc::adhoc_profile_name(&response.harness)
                    } else {
                        label
                    };
                    response.observed_usage = self.inner.store.lock().await.summarize_quota_usage(
                        &response.harness,
                        &profile,
                        &snapshot,
                        &windows,
                    )?;
                }
            }
        }
        response.validate()?;
        RpcReply::encode_internal(response, "quota encoding failed")
    }

    async fn harness_quota_until(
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

    pub(super) async fn quota_for_snapshot(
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
        let retained_quota = capabilities.retained_quota;
        let cache_scope = if retained_quota.is_some() {
            None
        } else {
            model_source_identity(
                &label,
                &profile,
                route.identity.as_deref(),
                &route.environment,
            )
        };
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
                        crate::adhoc::VersionKey::read(&program, None)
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
                            .project_quota_result(&mut response, raw.map(Some), false)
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
        let (route_verified, raw) = if let Some(retained) = retained_quota {
            let (verified, failure) = self
                .read_allowance(profile, route, retained, &mut response, deadline.into())
                .await?;
            (verified, failure.map_or(Ok(None), Err))
        } else {
            let raw = self
                .inner
                .plugin_host
                .quota(profile, route.environment, None, deadline.into())
                .await;
            response.fetched_at_ms = now_ms();
            (route_verified, raw.map(Some))
        };
        self.project_quota_result(&mut response, raw, retained_quota.is_some())
            .await?;
        request.validate_response(&response)?;
        // A current login is required even if the ordinary source was
        // read without a verified executable and therefore cannot be cached.
        if retained_quota.is_none() {
            let mut cache = self.inner.catalog_cache.lock_recover();
            cache.require_quota_auth_revision(auth_revision)?;
            if let Some(key) = cache_key {
                cache.insert_quota(key, response.clone(), auth_revision)?;
            }
        }
        Ok(catalog::ScopedQuota {
            response,
            route_verified,
        })
    }

    async fn project_quota_result(
        &self,
        response: &mut HarnessQuotaResponse,
        raw: Result<Option<Value>>,
        retained: bool,
    ) -> Result<()> {
        let allowance_auth_reason = raw
            .as_ref()
            .err()
            .filter(|error| retained && error.code == ErrorCode::AuthRequired)
            .map(|error| eliot_core::bound_chars(&error.message, 512));
        match raw {
            Ok(None) => {}
            Ok(Some(raw)) => {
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
                    response.details = Some(details.clone());
                    response.note = Some(
                        HarnessCapabilities::of(&response.harness)
                            .quota_readback
                            .map(|readback| (readback.description)(details))
                            .unwrap_or("Read-only native/provider quota values")
                            .to_owned(),
                    );
                } else {
                    response.details = Some(
                        json!({"state":"error","origin":"provider","error":"native quota schema unavailable"}),
                    );
                }
            }
            // Reader capacity and unresolved native custody say nothing
            // about provider quota. Neither is a cacheable observation.
            Err(error) if !retained && ordinary_quota_unsettled(&error.code) => {
                return Err(error);
            }
            Err(error) => {
                self.note_harness_auth_required(&response.harness, Some(error.code.as_str()))
                    .await;
                catalog::quota_read_error(response, error);
            }
        }
        if let (Some(reason), Some(details)) = (allowance_auth_reason, response.details.as_mut()) {
            details["code"] = json!("auth_required");
            response.note = Some(reason);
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
                let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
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

    /// Page the installed harness catalogues for the current settings revision.
    pub(super) async fn models_catalog(
        &self,
        params: RpcParams<'_, eliot_core::api::ModelsCatalogRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ModelsCatalogResponse>> {
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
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
        let deadline = Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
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

    async fn catalog_key(&self, deadline: Instant) -> Result<catalog::CatalogKey> {
        let durable_auth = tokio::time::timeout_at(deadline.into(), self.inner.store.lock())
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
            Ok(catalog::CatalogKey {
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

    fn cached_catalog(&self, key: &catalog::CatalogKey) -> Option<Arc<catalog::CachedAggregate>> {
        self.inner.catalog_cache.lock_recover().cached_catalog(key)
    }

    async fn build_catalog(
        &self,
        key: catalog::CatalogKey,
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
                        .map(|model| catalog::catalog_entry(harness, model)),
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
                        models.push(catalog::profile_catalog_entry(
                            harness,
                            model,
                            &name,
                            frozen_effort.as_deref(),
                        ));
                    }
                }
                if let Some(entry) = catalog::coalesced_preview_failure(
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
            PARTIAL_AGGREGATE_TTL_MS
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
            .map_or(DISCOVERY_RETRY_INTERVAL, |entry| {
                (entry.retry_delay * 2).min(DISCOVERY_RETRY_MAX)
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
            let holds = tokio::time::timeout_at(deadline.into(), self.inner.store.lock())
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

/// Maximum cached scopes per read kind.
const MAX_CACHED_SCOPES: usize = 32;
const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(15);
const CATALOG_INTEREST: Duration = Duration::from_secs(5 * 60);
const CATALOG_SEED_FILE: &str = "model-catalogue-last-good.json";
const MAX_CATALOG_SEED_BYTES: usize = 4 * 1024 * 1024;
// Allow a complete discovery pass and one scheduler tick before expiry.
const CATALOG_REFRESH_LEAD_MS: u64 = 105_000;

/// Serve cached catalogue/quota entries for this long after the native read.
pub(crate) const CATALOG_TTL_MS: u64 = HARNESS_READ_TTL_MS;
const NATIVE_CATALOG_TTL_MS: u64 = 90_000;
const WORKSPACE_MODEL_TTL_MS: u64 = 30_000;

const PARTIAL_AGGREGATE_TTL_MS: u64 = DISCOVERY_RETRY_INTERVAL.as_millis() as u64;

fn catalog_shutting_down() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "daemon is shutting down and rejects new discovery",
    )
}

fn catalog_source_changed() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "model catalogue source changed during refresh",
    )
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
    let key = crate::adhoc::VersionKey::read(program, None)?;
    (eliot_plugin::install::is_native_executable(std::path::Path::new(program)) && key.is_current())
        .then_some(key)
}

fn quota_source_changed() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "native quota source changed during read",
    )
}

fn invalid_catalog_cursor() -> Error {
    Error::new(
        ErrorCode::Invalid,
        "catalogue cursor is no longer in the listing; restart from the first page",
    )
}

fn stale_after_failure(error: &Error) -> bool {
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
    if response.ttl_ms == NATIVE_CATALOG_TTL_MS {
        *hard_expires_at =
            Some(hard_expires_at.map_or(source_expires, |previous| previous.min(source_expires)));
    }
}

fn catalog_source_scope(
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

fn model_source_identity(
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
struct ModelSourceIdentity {
    scope: String,
    pinned_route: bool,
}

fn executable_upgrade_notice_id(agent: &Agent, record: &RouteQualification) -> Result<String> {
    let digest = eliot_core::canonical_json_sha256(&json!([
        "harness_upgrade_deferred",
        agent.id,
        agent.generation,
        record.binding,
    ]))
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "harness upgrade notice could not be encoded",
        )
    })?;
    let mut random = [0; 16];
    random[6..].copy_from_slice(&digest[..10]);
    Ok(ulid::Ulid::from_parts(
        record.checked_at_ms.max(0) as u64,
        u128::from_be_bytes(random),
    )
    .to_string())
}

fn resume_executable_changed(agent: &Agent, binding: &RouteQualificationBinding) -> bool {
    let Some(executable) = binding.target.executable.as_ref() else {
        return false;
    };
    let version = |version| {
        crate::harness_capabilities::qualification_version(&agent.harness, version)
            .map(|(_, number, prerelease)| (number, !prerelease))
    };
    let previous = agent.profile_snapshot["cmd_version"]
        .as_str()
        .and_then(version);
    let current = binding.version.as_deref().and_then(version);
    current.is_some()
        && current >= previous
        && (agent.profile_snapshot["cmd"].as_str() != Some(executable.path.as_str())
            || current != previous)
}

async fn check_selected_route(
    target: &RouteQualificationTarget,
    verify_vendor: Option<eliot_plugin::install::OwnerExecutableQualification>,
    deadline: Instant,
    observed_version: &mut Option<String>,
) -> std::result::Result<(), RouteQualificationRefusal> {
    use RouteQualificationRefusal as Refusal;
    if target.harness == "copilot" {
        if target.process_profile_rev.is_none() {
            return Err(Refusal::ProcessProfileUnavailable);
        }
        if target.executable.is_none() {
            return Err(Refusal::ExecutableMissing);
        }
        *observed_version = Some("2026-03-10".to_owned());
        return Ok(());
    }
    let capabilities = HarnessCapabilities::of(&target.harness);
    if let Some(reason) = crate::config::unverified_process_restriction(target.restrictions) {
        return Err(reason);
    }
    if let Some(reason) =
        crate::config::shell_credential_protection_refusal(&target.harness, target.restrictions)
    {
        return Err(reason);
    }
    if capabilities.task_route_minimum.is_none()
        && capabilities.launch_capabilities.is_none()
        && !target.restrictions.require_shell_credential_protection
    {
        return Err(Refusal::NoStageTwoMinimum);
    }
    target
        .process_profile_rev
        .as_ref()
        .ok_or(Refusal::ProcessProfileUnavailable)?;
    let executable = target
        .executable
        .as_ref()
        .ok_or(Refusal::ExecutableMissing)?;
    if let Some(verify_vendor) = verify_vendor
        && let Err(error) = verify_vendor(executable.clone(), deadline).await
    {
        crate::logging::record(
            &eliot_core::SecretPolicy::default(),
            "harness.executable_qualification",
            &[],
            Some(&error),
        );
        return Err(Refusal::ExecutableIdentityUnverified);
    }
    let raw = crate::adhoc::profile_executable_version(executable, &target.harness, deadline)
        .await
        .ok()
        .flatten()
        .ok_or(Refusal::VersionUnavailable)?;
    let (version, number, prerelease) =
        crate::harness_capabilities::qualification_version(&target.harness, &raw)
            .ok_or(Refusal::VersionUnavailable)?;
    if target.restrictions.require_shell_credential_protection {
        let (qualified_version, probe) = capabilities
            .shell_credential_protection
            .ok_or(Refusal::ShellCredentialProtectionUnsupported)?;
        let version_matches = version == qualified_version;
        *observed_version = Some(version);
        if !version_matches {
            return Err(Refusal::ShellCredentialProtectionVersionUnverified);
        }
        probe(deadline)
            .await
            .map_err(|_| Refusal::ShellCredentialProtectionUnverified)?;
        if capabilities.task_route_minimum.is_none() {
            return Ok(());
        }
    } else {
        *observed_version = Some(version);
    }
    let [major, minor, patch] = capabilities
        .task_route_minimum
        .ok_or(Refusal::NoStageTwoMinimum)?;
    let minimum = (major, minor, patch);
    if number < minimum || (number == minimum && prerelease) {
        return Err(Refusal::VersionBelowMinimum {
            minimum: format!("{major}.{minor}.{patch}"),
        });
    }
    let observed_capabilities = match capabilities.task_route_capability_probe {
        Some(probe) => {
            let executable = target
                .executable
                .as_ref()
                .ok_or(Refusal::ExecutableMissing)?
                .clone();
            probe(executable, deadline)
                .await
                .map_err(|_| Refusal::TaskRouteProbeUnverified)?
        }
        None => capabilities.task_route_capabilities.to_vec(),
    };
    for capability in TaskRouteCapability::REQUIRED {
        if !capabilities.task_route_capabilities.contains(&capability)
            || !observed_capabilities.contains(&capability)
        {
            return Err(Refusal::CapabilityMissing { capability });
        }
    }
    if !target
        .credential_selector
        .as_ref()
        .is_some_and(|selector| selector.applicable)
    {
        return Err(Refusal::CredentialRouteNotApplicable);
    }
    Ok(())
}

pub(super) fn process_profile_revision(snapshot: &Value, previous: Option<&str>) -> Result<String> {
    let mut identity = snapshot.clone();
    if let Some(fields) = identity.as_object_mut() {
        fields.remove("capacity_scopes");
    }
    let revision = qualification_metadata_digest(&identity)?;
    // An existing qualification may still pin the full pre-upgrade snapshot.
    // Never issue that digest on a fresh qualification or trust it after drift.
    if let Some(previous) = previous
        && previous != revision
        && previous == qualification_metadata_digest(snapshot)?
    {
        return Ok(previous.to_owned());
    }
    Ok(revision)
}

fn qualification_metadata_digest(value: &Value) -> Result<String> {
    use std::fmt::Write as _;
    let digest = eliot_core::canonical_json_sha256(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "qualification metadata could not be encoded",
        )
    })?;
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    Ok(hex)
}

fn qualification_credential_selector(
    harness: &str,
    profile: &Value,
    stand_home: Option<&std::path::Path>,
) -> Result<CredentialRouteSelector> {
    let capabilities = HarnessCapabilities::of(harness);
    if matches!(
        capabilities.native_route,
        eliot_core::api::harness::NativeRoute::AuthIntegration
    ) {
        // OpenCode owns provider availability. Qualification binds profile metadata.
        let integration = profile["auth_integration"]
            .as_str()
            .filter(|name| !name.trim().is_empty());
        let selected_refs: Vec<_> = crate::config::harness_secret_refs(profile).collect();
        return Ok(CredentialRouteSelector {
            identity: qualification_metadata_digest(&json!([
                "auth_integration",
                integration,
                profile["local_provider"]["id"],
                selected_refs
            ]))?,
            applicable: true,
        });
    }
    let mut environment = serde_json::Map::new();
    if let Some(native) = capabilities.frozen_store_environment {
        for &selector in native.selectors {
            let value = stand_home
                .filter(|_| {
                    profile["route_binding"].is_object() || selector == native.state_selector
                })
                .map(|root| root.join(native.private_directory).into_os_string())
                .or_else(|| std::env::var_os(selector));
            if let Some(value) = value.and_then(|value| value.into_string().ok()) {
                environment.insert(selector.to_owned(), Value::String(value));
            }
        }
    }
    let environment = Value::Object(environment);
    let (identity, applicable) = if external_route(harness, profile, &environment).is_some() {
        // An adopted route declares its credential by environment name.
        // Its policy and applicability can be checked without fetching the value.
        let applicable =
            serde_json::from_value::<eliot_core::RouteBinding>(profile["route_binding"].clone())
                .is_ok_and(|binding| {
                    binding.validate_for(harness).is_ok()
                        && !capabilities
                            .native_route
                            .reserves_proxy_provider(&binding.name)
                })
                && crate::config::harness_secret_refs(profile)
                    .all(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
        (
            json!(["external", profile["route_binding"], environment]),
            applicable,
        )
    } else if let eliot_core::api::harness::NativeRoute::FixedCredential(label) =
        capabilities.native_route
    {
        // The adapter declares an OS-owned native login. Bind this selector
        // to its fixed route label without inspecting credential files.
        (json!(["native_login", "fixed", label, environment]), true)
    } else {
        (json!(["native_login", environment]), true)
    };
    Ok(CredentialRouteSelector {
        identity: qualification_metadata_digest(&identity)?,
        applicable,
    })
}

fn compare_catalog_models(
    left: &ModelsCatalogEntry,
    right: &ModelsCatalogEntry,
) -> std::cmp::Ordering {
    (&left.harness, &left.id, &left.profile).cmp(&(&right.harness, &right.id, &right.profile))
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

/// Outer bound for one `models.catalog` aggregate rebuild across all
/// installed harnesses. Version probes, reader slots and native processes
/// are each bounded, but a full pass over five harnesses still needs an
/// outer deadline so one listing cannot hold the coalescing lock
/// indefinitely. Harness reads past the deadline fail open into the partial
/// aggregate, which the next first-page listing rebuilds.
pub(super) fn quota_read_error(response: &mut HarnessQuotaResponse, error: eliot_core::Error) {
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
            serde_json::json!({"state":"error","origin":origin,"error":"quota read failed; no values available"}),
        );
        response.note = Some(match error.code.as_str() {
            "auth_required" => "The vendor CLI requires sign-in.".to_owned(),
            "quota_unavailable" => eliot_core::bound_chars(&error.message, 512),
            _ => "Read-only native/provider quota unavailable; no inference or credential refresh attempted".to_owned(),
        });
    }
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

/// Bounded per-scope cache for catalogue and quota readback. Concurrent
/// model cache misses for the same verified source share one native read.
#[derive(Default)]
pub(crate) struct CatalogCache {
    models: HashMap<ModelsCacheKey, HarnessModelsResponse>,
    model_reads: HashMap<ModelsCacheKey, ModelRead>,
    discovery: HashMap<(String, CatalogDiscoverySource), DiscoveryGate>,
    quotas: HashMap<QuotaCacheKey, HarnessQuotaResponse>,
    quota_reads: HashMap<QuotaCacheKey, QuotaRead>,
    aggregate: Option<Arc<CachedAggregate>>,
    seed: Option<PersistedCatalogue>,
    aggregate_failure: Option<DiscoveryFailure>,
    aggregate_requested_at: Option<Instant>,
    auth_revision: u64,
}

#[derive(Hash, PartialEq, Eq)]
enum CatalogDiscoverySource {
    Installed,
    Ranked,
    Profile(String, Option<String>),
    Reader(String),
}

type DiscoveryGate = Arc<tokio::sync::Mutex<Option<DiscoveryFailure>>>;

pub(super) type AggregateUpdate = Option<Result<Arc<CachedAggregate>>>;

struct ModelRead {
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

/// One sorted catalogue snapshot shared across pages. Holds and quota
/// freshness are evaluated when projecting each requested page.
pub(super) struct CachedAggregate {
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
                    .saturating_sub((self.ttl_ms / 3).min(CATALOG_REFRESH_LEAD_MS)),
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
struct PersistedCatalogue {
    version: u8,
    source: [u8; 32],
    fetched_at_ms: i64,
    ttl_ms: u64,
    harnesses: Vec<HarnessEntry>,
    models: Vec<ModelsCatalogEntry>,
}

impl PersistedCatalogue {
    fn read(root: &std::path::Path) -> Option<Self> {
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
            retry_delay: DISCOVERY_RETRY_INTERVAL,
            hard_expires_at: None,
            restored: true,
        })
    }
}

type QuotaReadResult = Option<Result<HarnessQuotaResponse>>;
type QuotaRead = watch::Receiver<QuotaReadResult>;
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
struct QuotaCacheKey {
    scope: ModelSourceIdentity,
    executable: Option<crate::adhoc::VersionKey>,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct ModelsCacheKey {
    scope: ModelSourceIdentity,
    executable: crate::adhoc::VersionKey,
    version: String,
    auth_revision: u64,
    workspace: Option<std::path::PathBuf>,
}

impl CatalogCache {
    pub(super) fn new(root: &std::path::Path) -> Self {
        Self {
            seed: PersistedCatalogue::read(root),
            ..Self::default()
        }
    }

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

    pub(super) fn invalidate_auth(&mut self) {
        *self = Self {
            auth_revision: self.auth_revision + 1,
            aggregate_requested_at: self.aggregate_requested_at,
            discovery: std::mem::take(&mut self.discovery),
            ..Self::default()
        };
    }

    fn discovery_gate(&mut self, key: (String, CatalogDiscoverySource)) -> Result<DiscoveryGate> {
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

    fn cached_catalog(&self, key: &CatalogKey) -> Option<Arc<CachedAggregate>> {
        self.aggregate
            .as_ref()
            .filter(|entry| &entry.key == key)
            .cloned()
    }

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

fn documented_fallback_eligible(error: &Error) -> bool {
    matches!(error.code.as_str(), "unavailable" | "unsupported")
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

pub(crate) use eliot_core::api::harness::QuotaMapping;

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct QuotaHeadroom {
    pub max_used: Option<f64>,
    pub weekly_used: Option<f64>,
}

/// Scoped native evidence and the time used to settle a retained quota hold.
pub(crate) struct QuotaProjection {
    pub observed_at_ms: i64,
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
    let response = &quota.response;
    if !quota.route_verified
        || response.status != eliot_core::api::HARNESS_QUOTA_SUPPORTED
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
            let mapping = applicable
                .iter()
                .filter(|(window, _)| window_exhausted(window, now) == exhausted)
                .map(|(_, mapping)| *mapping)
                .min_by_key(|mapping| *mapping != QuotaMapping::ExactId)
                .unwrap_or(QuotaMapping::Unmapped);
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
                QuotaMapping::Group("primary")
            };
            let headroom = quota_headroom(
                windows.account.iter().chain(windows.model.iter().flatten()),
                now,
            );
            (exhausted, available, mapping, headroom)
        }
    };
    Some(QuotaProjection {
        observed_at_ms: response.fetched_at_ms,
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
        headroom.max_used = Some(headroom.max_used.map_or(used, |prior| prior.max(used)));
        if window.weekly {
            headroom.weekly_used = Some(headroom.weekly_used.map_or(used, |prior| prior.max(used)));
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

#[cfg(test)]
mod live_catalogue_deadline_tests {
    use super::*;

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

#[cfg(test)]
mod quota_auth_revision_tests {
    use super::*;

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
        let before = crate::adhoc::VersionKey::read(path, None).unwrap();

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
        let after = crate::adhoc::VersionKey::read(path, None).unwrap();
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

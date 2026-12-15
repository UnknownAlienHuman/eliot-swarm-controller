use super::discovery::external_route;
use crate::router::{Principal, Router, RpcParams, RpcReply, now_ms, require_owner};
use eliot_core::api::{
    CredentialRouteSelector, HarnessCandidate, HarnessCapabilities, HarnessProcessProfile,
    RouteDefinition, RouteQualification, RouteQualificationBinding, RouteQualificationRefusal,
    RouteQualificationStatus, RouteQualificationTarget, RouteQualificationView,
    RouteQualifyRequest, RoutesQualificationRequest, RoutesQualificationResponse, TaskHookSurface,
    TaskRouteCapability, process_profile_revision, qualification_metadata_digest,
};
use eliot_core::{AcceptedRouteBinding, Agent, Error, ErrorCode, Result};
use serde_json::{Value, json};
use std::time::Instant;

impl Router {
    pub(in crate::router) async fn routes_qualification(
        &self,
        params: RpcParams<'_, RoutesQualificationRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<RoutesQualificationResponse>> {
        require_owner(principal)?;
        params.decode()?;
        let (routes_rev, routes) = {
            let store = self.inner.store.readers().snapshot()?;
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
                                    None,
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
        let store = self.inner.store.readers().snapshot()?;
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

    pub(in crate::router) async fn routes_qualify(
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
            let store = self.inner.store.readers().snapshot()?;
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
                    router.inspect_route_profile(&route, None, None, deadline)?;
                if verify_vendor.is_some()
                    && let Some(executable) = &mut target.executable
                {
                    crate::adhoc::record_executable_digest(executable, deadline)?;
                }
                Ok((route, target, process_profile))
            })
            .await??;
        {
            let mut store = self.inner.store.admission().await;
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
            router.route_qualification_target(&route, Some(&qualified), None, readback_deadline)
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

        let (record, event) = self
            .inner
            .store
            .finish_route_qualification(request, task_id, record)
            .await?;
        if let Some(event) = event {
            self.publish_locked(&[event]);
            if record.refusal.is_none() {
                self.signal_launch_wake();
            }
        }
        Ok(record)
    }

    pub(crate) fn route_qualification_target(
        &self,
        route: &RouteDefinition,
        qualified: Option<&RouteQualificationTarget>,
        retained_profile: Option<Value>,
        deadline: Instant,
    ) -> Result<RouteQualificationTarget> {
        let revision = qualified.and_then(|target| target.process_profile_rev.as_deref());
        let (mut target, _) =
            self.inspect_route_profile(route, revision, retained_profile, deadline)?;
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

    pub(in crate::router) async fn doctor_cyber_access_program_issues(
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

    /// Freeze a freshly resolved snapshot's launch command: discover the
    /// installed executable from the snapshot's `cmd` selector and write it
    /// with its version. The single preparation shared by routed and named
    /// launches; command-bound snapshots keep their carried command and never
    /// call this. Callers map failures to a skip or a refusal themselves.
    pub(in crate::router) async fn freeze_launch_executable(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &mut Value,
        deadline: Instant,
    ) -> Result<()> {
        let selector = snapshot.get("cmd").and_then(Value::as_str);
        let candidate = self
            .resolve_launch_executable(profile, harness, selector, deadline)
            .await?;
        crate::adhoc::write_profile_command_snapshot(snapshot, candidate)
    }

    /// Find a qualified replacement for the executable within the Agent's
    /// existing route. The retained account, native subject and process
    /// configuration still belong to the original session.
    pub(in crate::router) async fn qualified_resume_executable(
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
            let store = self.inner.store.readers().snapshot()?;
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
            .read(|snapshot| snapshot.route_qualification(&route.id))?;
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
            router.route_qualification_target(&selected, qualified.as_ref(), None, deadline)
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
                .read(|snapshot| snapshot.get_command(&notice_id))?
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
            let store = self.inner.store.readers().snapshot()?;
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
            crate::router::command::retained_resume_source(&store, &current)?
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
        if self
            .inner
            .store
            .read(|snapshot| snapshot.get_command(&id))?
            .is_none()
        {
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

    fn inspect_route_profile(
        &self,
        route: &RouteDefinition,
        previous_revision: Option<&str>,
        retained_profile: Option<Value>,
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
        let snapshot = retained_profile
            .map_or_else(|| self.route_profile_snapshot(&route.harness, profile), Ok);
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

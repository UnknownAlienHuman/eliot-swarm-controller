//! Admission-only policy selection. Retained commands bypass this module.
use super::*;
use eliot_core::CyberAccessProgram;
use eliot_core::ErrorCode;
use eliot_core::api::HandoffReason;
use eliot_core::api::{RouteDefinition, RouteQualificationBinding, RouteQualificationStatus};
use eliot_core::{RouteQuotaStatus, RouteSkip, RouteSkipReason, RoutingDecision};

/// A qualified route candidate for an auxiliary Task role.  Capacity, Holds,
/// and the final admission transaction deliberately remain Store concerns.
pub(crate) struct IndependentTaskRouteCandidate {
    pub(crate) definition: RouteDefinition,
    pub(crate) binding: eliot_core::AcceptedRouteBinding,
    pub(crate) qualification: RouteQualificationBinding,
    pub(crate) independence: eliot_core::RouteIndependence,
}

#[derive(Clone, Copy, Default)]
pub(super) struct LaunchRouting<'a> {
    pub(super) arbitrated: bool,
    pub(super) owner_automation: bool,
    pub(super) provider_source: Option<&'a Value>,
    pub(super) switch_source: Option<&'a Agent>,
    pub(super) switch_allows_other_profiles: bool,
    // Applies only while settling a retained growth switch.
    pub(super) growth_switch: bool,
    // Applies only while settling a listed provider-failover switch.
    pub(super) provider_failover: bool,
    pub(super) preview: bool,
    pub(super) harness_check_candidate: Option<&'a eliot_core::api::HarnessCandidate>,
    pub(super) audit_source: Option<&'a Agent>,
}

impl LaunchRouting<'_> {
    fn automatic(self, principal: &Principal) -> bool {
        self.owner_automation || matches!(principal, Principal::Agent { .. })
    }
}

/// A stale frozen profile must not apply quota policy after its registered
/// harness has lost readback support. Unknown harnesses are not classified
/// here; profile resolution rejects them separately.
fn known_no_quota_readback(snapshot: &Value) -> bool {
    snapshot
        .get("harness")
        .and_then(Value::as_str)
        .and_then(eliot_core::api::HarnessCapabilities::for_harness)
        .is_some_and(|capabilities| capabilities.quota_readback.is_none())
}

pub(super) struct CandidateQuota {
    pub(super) status: RouteQuotaStatus,
    pub(super) unmapped: bool,
    headroom: Option<catalog::QuotaHeadroom>,
}

impl CandidateQuota {
    fn weekly_used(&self) -> Option<f64> {
        self.headroom
            .as_ref()
            .and_then(|headroom| headroom.weekly_used)
    }
}

struct AvailableRoute {
    name: String,
    harness: String,
    snapshot: Value,
    quota: CandidateQuota,
}

/// Who may succeed a source whose successor no Owner chose by hand.
pub(super) struct HandoffRoute {
    pub(super) reason: HandoffReason,
    pub(super) kind: Option<eliot_core::ProviderRestrictionKind>,
    pub(super) withheld_fresh_session: bool,
    /// A role a manager asked for, in place of the source's own.
    pub(super) role: Option<String>,
    /// A manager's child profiles.
    pub(super) allowed: Option<Vec<String>>,
}

pub(super) fn handoff_waiting_message(
    error: &Error,
    reason: HandoffReason,
) -> Option<(String, bool)> {
    let blocked = error.routing.as_deref().is_some_and(|decision| {
        decision
            .skipped
            .iter()
            .any(|skip| skip.reason == RouteSkipReason::ProviderWithheld)
    });
    let message = if let Some(decision) = error.routing.as_deref() {
        let skipped = decision
            .skipped
            .iter()
            .map(|skip| format!("{} ({})", skip.profile, skip.reason.user_message()))
            .collect::<Vec<_>>()
            .join(", ");
        let source = decision
            .source
            .strip_prefix("settings.")
            .unwrap_or(&decision.source);
        format!("No eligible successor in {source}. {skipped}")
    } else if error.code == ErrorCode::HandoffUnavailable {
        (*error.message).clone()
    } else {
        return None;
    };
    let message = match reason {
        HandoffReason::ProviderResponseWithheld => {
            format!("Provider withheld the response. {message}")
        }
        HandoffReason::CyberPolicy => {
            format!("The provider refused the turn under its cyber policy. {message}")
        }
        _ => message,
    };
    Some((message, blocked))
}

fn automatic_fallback(routing: crate::config::RoutingConfig) -> Result<Vec<String>> {
    if !routing.auto_handoff() {
        return Err(Error::new(
            ErrorCode::HandoffUnavailable,
            "Automatic handoff is disabled",
        ));
    }
    if routing.handoff_fallback.is_empty() {
        return Err(Error::new(
            ErrorCode::HandoffUnavailable,
            "routing.handoff_fallback is empty",
        )
        .with_where("routing.handoff_fallback.empty"));
    }
    Ok(routing.handoff_fallback)
}

pub(super) fn handoff_fallback_empty(error: &Error) -> bool {
    error.failure_where.as_deref() == Some("routing.handoff_fallback.empty")
}

fn withheld_role(source: &Agent) -> Option<&str> {
    source
        .profile_choice
        .as_ref()
        .map(|choice| choice.role.as_str())
        .filter(|role| *role != "handoff_fallback")
}

#[derive(Default)]
struct RoutePreflight {
    preview: bool,
    arbitrated: bool,
    automatic: bool,
    provider_switch: bool,
    offer_due_probe: bool,
    provider_authority: Option<[u8; 32]>,
    provider_source: Option<Agent>,
    handoff_source: Option<Agent>,
    audit_source: Option<Agent>,
    withheld_provider_routes: HashSet<String>,
    withheld_fresh_session: bool,
    handoff_allowed: Option<Vec<String>>,
    /// Source profile when a sandboxed successor could not commit here.
    handoff_no_commit: Option<String>,
    capacity_refusal: Option<Error>,
    provider_refusal: Option<Error>,
    profile_command_refusal: Option<Error>,
    discovery_deadline: Option<std::time::Instant>,
}

impl RoutePreflight {
    fn record(&mut self, refusal: Error) -> RouteSkipReason {
        match refusal.code {
            ErrorCode::CapacityUnavailable => {
                self.capacity_refusal.get_or_insert(refusal);
                RouteSkipReason::CapacityFull
            }
            ErrorCode::ProfileError | ErrorCode::Conflict => RouteSkipReason::InvalidProfile,
            _ => {
                self.provider_refusal.get_or_insert(refusal);
                RouteSkipReason::ProviderHold
            }
        }
    }

    fn check_candidate_holds(&self) -> bool {
        !self.arbitrated || self.automatic
    }
}

impl Router {
    /// Enumerate qualified reviewer and analyst routes in deterministic
    /// independence order.  This is discovery only: the Store must recheck
    /// the frozen binding, Holds, and capacity when admitting the Attempt.
    pub(crate) async fn qualified_independent_task_routes(
        &self,
        project_id: &str,
        executor: &eliot_core::AcceptedRouteBinding,
        executor_family: Option<&str>,
    ) -> Result<Vec<IndependentTaskRouteCandidate>> {
        if project_id.is_empty() {
            return Ok(Vec::new());
        }
        let (project_profiles, routes_rev, routes) = {
            let store = self.inner.store.lock().await;
            let Some(project) = store.get_project_registration("owner", project_id)? else {
                return Ok(Vec::new());
            };
            let accepted = store.routes_definition()?;
            let Some(routes) = accepted.definition else {
                return Ok(Vec::new());
            };
            (project.profiles, accepted.routes_rev, routes)
        };

        let mut candidates = Vec::new();
        for route in routes.route.into_iter().filter(|route| {
            route.legacy_profile.is_none()
                && route.harness != "copilot"
                && eliot_core::api::HarnessCapabilities::of(&route.harness)
                    .task_route_minimum
                    .is_some()
                && (project_profiles.is_empty()
                    || project_profiles
                        .iter()
                        .any(|profile| profile == route.qualification_profile()))
        }) {
            let independence = eliot_core::RouteIndependence::compare(
                &executor.model,
                executor_family,
                &route.model,
                &route.family,
            );
            let Ok(qualification) = self.task_route_qualification(&route, false).await else {
                continue;
            };
            if qualification.version.is_none() || qualification.target.process_profile_rev.is_none()
            {
                continue;
            }
            let target = &qualification.target;
            candidates.push(IndependentTaskRouteCandidate {
                definition: route,
                binding: eliot_core::AcceptedRouteBinding {
                    route_id: target.route_id.clone(),
                    routes_rev,
                    harness: target.harness.clone(),
                    verified_version: qualification.version.clone().expect("checked above"),
                    model: target.model.clone(),
                    account_id: target.account_id.clone(),
                    process_profile_id: target.process_profile_id.clone(),
                    process_profile_rev: target.process_profile_rev.clone().expect("checked above"),
                },
                qualification,
                independence,
            });
        }
        candidates.sort_by_key(|candidate| {
            let independence_rank = match candidate.independence {
                eliot_core::RouteIndependence::OtherFamily => 0,
                eliot_core::RouteIndependence::OtherModel => 1,
                eliot_core::RouteIndependence::SameModel => 2,
            };
            (
                independence_rank,
                std::cmp::Reverse(candidate.definition.priority),
                candidate.definition.id.clone(),
            )
        });
        Ok(candidates)
    }

    pub(super) async fn check_growth_switch_route(
        &self,
        source: &Agent,
        candidate: &str,
    ) -> Result<()> {
        let mut snapshot = self.resolve_profile_cached(candidate)?;
        crate::config::capture_native_store_inputs(
            &mut snapshot,
            self.inner.stand_store_root.as_deref(),
        )?;
        let withheld = self
            .inner
            .store
            .lock()
            .await
            .withheld_provider_routes(source, now_ms())?;
        let route_withheld = eliot_core::provider_response_route_key(&snapshot)
            .is_some_and(|key| withheld.contains(&key));
        if route_withheld
            || withheld.contains(&eliot_core::provider_profile_refusal_marker(candidate))
        {
            return Err(Error::new(
                ErrorCode::ProviderRouteWithheld,
                format!(
                    "Preset {candidate} withheld a response for this task and is temporarily ineligible"
                ),
            ));
        }
        Ok(())
    }

    /// `routing.preview`: run the admission selection for `role` without a
    /// command. Nothing is admitted, frozen or reserved; the next launch
    /// evaluates the candidates again and may decide differently.
    pub(super) async fn routing_preview(
        &self,
        params: RpcParams<'_, eliot_core::api::RoutingPreviewRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::RoutingPreviewResponse>> {
        require_owner(principal)?;
        let request: eliot_core::api::RoutingPreviewRequest = params.decode()?;
        request.validate()?;
        let mut probe = SubmitCommand::new(String::new(), "launch");
        if let Some(role) = &request.role {
            probe.args = json!({ "role": role });
        }
        let decision = match self
            .route_launch_profile(
                principal,
                &mut probe,
                LaunchRouting {
                    preview: true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => serde_json::from_value(probe.args["profile_choice"].take()).map_err(|_| {
                Error::new(ErrorCode::Internal, "routing preview decision is malformed")
            })?,
            Err(error) if error.routing.is_some() => *error.routing.ok_or_else(|| {
                Error::new(ErrorCode::Internal, "routing refusal lost its decision")
            })?,
            Err(error) => return Err(error),
        };
        let reply = eliot_core::api::RoutingPreviewResponse { decision };
        request.validate_response(&reply)?;
        RpcReply::encode(reply)
            .map_err(|_| Error::new(ErrorCode::Internal, "routing preview could not be encoded"))
    }

    pub(super) async fn route_launch_profile(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        mode: LaunchRouting<'_>,
    ) -> Result<(String, String, Value)> {
        let role = request
            .args
            .get("role")
            .map(|role| {
                role.as_str()
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "routing role must be a name"))
            })
            .transpose()?
            .unwrap_or("default")
            .to_owned();
        crate::config::validate_routing_role(&role)?;
        let routing = crate::config::load_routing_config(&self.inner.data_root)?;
        let provider_reactions = self.inner.attention.provider_refusal.enabled;
        let parent = if matches!(principal, Principal::Agent { .. }) {
            let store = self.inner.store.lock().await;
            let id = required_text(&request.args, "parent")?;
            Some(
                store
                    .get_agent(id)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "routing parent disappeared"))?,
            )
        } else {
            None
        };
        let candidates = routing.candidates(&role).unwrap_or_default().to_vec();
        // An unconfigured child default preserves the established inherited
        // profile path. An explicitly configured role is always intersected.
        let candidates = if candidates.is_empty()
            && role == "default"
            && let Some(parent) = parent.as_ref()
        {
            vec![parent.profile.clone()]
        } else {
            candidates
        };
        let decision = RoutingDecision {
            role: role.clone(),
            profile: None,
            source: format!("settings.routing.{role}"),
            reason: "no available candidate".into(),
            skipped: Vec::new(),
            quota_status: RouteQuotaStatus::Unknown,
            provider_failover: (mode.audit_source.is_none()
                && provider_reactions
                && routing.auto_handoff()
                && routing.provider_failover()
                && matches!(principal, Principal::Owner)
                && !mode.arbitrated
                && request.args.get("chat") != Some(&Value::Bool(true)))
            .then(|| routing.handoff_fallback.clone()),
            owner_automation: mode.owner_automation,
        };
        // A held account is never replaced with another account of the same
        // harness. Policy may still select a different native harness.
        let preflight = RoutePreflight {
            audit_source: mode.audit_source.cloned(),
            preview: mode.preview,
            arbitrated: mode.arbitrated,
            automatic: mode.automatic(principal),
            offer_due_probe: mode.preview
                || request.args["text"]
                    .as_str()
                    .is_some_and(|text| !text.trim().is_empty()),
            ..RoutePreflight::default()
        };
        self.choose_route(
            principal,
            request,
            candidates,
            parent.as_ref(),
            decision,
            preflight,
        )
        .await
    }

    pub(super) async fn check_automatic_harness_admission(
        &self,
        principal: &Principal,
        mode: LaunchRouting<'_>,
        harness: &str,
    ) -> Result<()> {
        if !mode.automatic(principal) {
            return Ok(());
        }
        if self
            .inner
            .store
            .lock()
            .await
            .harness_check_blocks_automatic(harness)?
        {
            return Err(Error::new(
                ErrorCode::HarnessCheckFailed,
                RouteSkipReason::HarnessCheckFailed.user_message(),
            ));
        }
        Ok(())
    }

    pub(super) async fn route_provider_switch(
        &self,
        request: &mut SubmitCommand,
        source: &Agent,
        kind: eliot_core::ProviderRestrictionKind,
        authority: [u8; 32],
        owner_automation: bool,
    ) -> Result<(String, Value)> {
        if !self.inner.attention.provider_refusal.enabled {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "automatic provider reactions are disabled",
            ));
        }
        let mut decision = source.profile_choice.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "provider switch has no retained route",
            )
        })?;
        let frozen = decision.provider_failover.take().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "provider switch has no remaining policy",
            )
        })?;
        decision.profile = None;
        decision.source = "settings.routing.handoff_fallback".to_owned();
        decision.reason = format!("{} refused the task ({})", source.profile, kind.as_str());
        decision.skipped.push(RouteSkip {
            profile: source.profile.clone(),
            reason: RouteSkipReason::ProviderFailure,
            quota_status: decision.quota_status,
        });
        decision.quota_status = RouteQuotaStatus::Unknown;
        let routing = crate::config::load_routing_config(&self.inner.data_root)?;
        let candidates: Vec<_> = automatic_fallback(routing)?
            .into_iter()
            .filter(|name| frozen.contains(name))
            .collect();
        decision.provider_failover = Some(candidates.clone());
        decision.owner_automation |= owner_automation;
        let preflight = RoutePreflight {
            provider_switch: true,
            automatic: true,
            provider_authority: Some(authority),
            provider_source: Some(source.clone()),
            withheld_provider_routes: self
                .inner
                .store
                .lock()
                .await
                .withheld_provider_routes(source, now_ms())?,
            ..RoutePreflight::default()
        };
        let (name, _, snapshot) = self
            .choose_route(
                &Principal::Owner,
                request,
                candidates,
                None,
                decision,
                preflight,
            )
            .await?;
        Ok((name, switch_account_identity(&snapshot)))
    }

    /// The daemon follows the Owner's continuation list. A manager's explicit
    /// role request uses that role and remains bounded by child authority.
    fn handoff_candidates(&self, source: &Agent, route: &HandoffRoute) -> Result<Vec<String>> {
        let routing = crate::config::load_routing_config(&self.inner.data_root)?;
        let mut list = if route.reason == HandoffReason::ProviderResponseWithheld {
            if !self.inner.attention.provider_refusal.enabled {
                return Err(Error::new(
                    ErrorCode::HandoffUnavailable,
                    "Automatic provider reactions are disabled",
                ));
            }
            if !routing.auto_handoff() {
                return Err(Error::new(
                    ErrorCode::HandoffUnavailable,
                    "Automatic handoff is disabled",
                ));
            }
            if route.withheld_fresh_session {
                return Ok(vec![source.profile.clone()]);
            }
            if let Some(role) = withheld_role(source) {
                if !routing.provider_failover() {
                    return Err(Error::new(
                        ErrorCode::HandoffUnavailable,
                        "Provider failover is disabled for role-routed launches",
                    ));
                }
                let candidates = routing.candidates(role).unwrap_or_default();
                let next = candidates
                    .iter()
                    .position(|profile| *profile == source.profile)
                    .map_or(0, |index| index + 1);
                candidates[next..].to_vec()
            } else {
                automatic_fallback(routing)?
            }
        } else if let Some(role) = route.role.as_deref() {
            routing.candidates(role).unwrap_or_default().to_vec()
        } else {
            automatic_fallback(routing)?
        };
        let keep_source = route.reason == HandoffReason::SessionBroken
            || (route.reason == HandoffReason::SessionLost && source.state == AgentState::Lost);
        let tried: Vec<&str> = source
            .profile_choice
            .iter()
            .flat_map(|choice| &choice.skipped)
            .filter(|skip| skip.reason == RouteSkipReason::ProviderFailure)
            .map(|skip| skip.profile.as_str())
            .collect();
        let mut seen = HashSet::new();
        list.retain(|name| {
            seen.insert(name.clone())
                && (keep_source || name != &source.profile)
                && !tried.contains(&name.as_str())
        });
        Ok(list)
    }

    /// The source route ID an Agent's cyber-policy refusal was recorded on.
    fn agent_route_id(source: &Agent) -> &str {
        source
            .profile_snapshot
            .pointer(&format!(
                "/{}/route_id",
                eliot_core::AcceptedRouteBinding::SNAPSHOT_FIELD
            ))
            .and_then(Value::as_str)
            .unwrap_or(&source.profile)
    }

    fn profile_cyber_access_program(&self, profile: &str) -> Option<CyberAccessProgram> {
        let snapshot = self.resolve_profile_cached(profile).ok()?;
        serde_json::from_value(snapshot.get("cyber_access_program")?.clone()).ok()
    }

    /// The refused route's owner-allowed fallbacks, in order, whose current
    /// qualification is `Qualified` for a profile with a non-standard cyber
    /// access program other than the refused route's. Route qualification
    /// runs Codex `model/list` for any profile with that field and binds the
    /// profile digest, so `Qualified` means the program was verified.
    pub(super) async fn cyber_policy_fallbacks(
        &self,
        refused_route: &str,
    ) -> Result<Vec<(RouteDefinition, CyberAccessProgram)>> {
        let accepted = self.inner.store.lock().await.routes_definition()?;
        let Some(routes) = accepted.definition else {
            return Ok(Vec::new());
        };
        let Some(source) = routes.route.iter().find(|route| route.id == refused_route) else {
            return Ok(Vec::new());
        };
        let refused_program = self.profile_cyber_access_program(source.qualification_profile());
        let mut eligible = Vec::new();
        for id in &source.fallback {
            let Some(route) = routes.route.iter().find(|route| &route.id == id) else {
                continue;
            };
            let Some(program) = self
                .profile_cyber_access_program(route.qualification_profile())
                .filter(|program| {
                    *program != CyberAccessProgram::Standard && Some(*program) != refused_program
                })
            else {
                continue;
            };
            let Ok(binding) = self.task_route_qualification(route, false).await else {
                continue;
            };
            if self
                .inner
                .store
                .lock()
                .await
                .check_route_qualification(&binding)?
                == RouteQualificationStatus::Qualified
            {
                eligible.push((route.clone(), program));
            }
        }
        Ok(eligible)
    }

    /// Tell the Owner about one cyber-policy reroute through the ordinary
    /// notify Envelope. The ID derives from the refusal, so a retry is a no-op.
    pub(super) async fn notify_cyber_policy_reroute(
        &self,
        key: &Value,
        refused_at_ms: i64,
        message: &str,
    ) -> Result<()> {
        let digest = eliot_core::canonical_json_sha256(&json!(["cyber_policy_reroute", key]))
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "cyber policy reroute notice could not be encoded",
                )
            })?;
        let mut random = [0; 16];
        random[6..].copy_from_slice(&digest[..10]);
        let id = ulid::Ulid::from_parts(
            u64::try_from(refused_at_ms).unwrap_or_default(),
            u128::from_be_bytes(random),
        )
        .to_string();
        if self.inner.store.lock().await.get_command(&id)?.is_some() {
            return Ok(());
        }
        // A provider message can carry line breaks; notify text admits none.
        let message: String = message
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let message = self.secret_policy_snapshot().redact_text(&message);
        Box::pin(self.submit(
            &json!({"id": id, "verb": "notify", "args": {
                "title": "Cyber policy reroute",
                "message": message,
            }}),
            &Principal::Owner,
            "provider.cyber_policy",
        ))
        .await?;
        Ok(())
    }

    /// One automatic hop for an ordinary Agent: the refused route's eligible
    /// fallbacks, unless this Agent already is that hop.
    async fn cyber_policy_handoff_candidates(&self, source: &Agent) -> Result<Vec<String>> {
        let unavailable = |message: String| Error::new(ErrorCode::HandoffUnavailable, message);
        if !self.inner.attention.provider_refusal.enabled {
            return Err(unavailable(
                "Automatic provider reactions are disabled".to_owned(),
            ));
        }
        if !crate::config::load_routing_config(&self.inner.data_root)?.auto_handoff() {
            return Err(unavailable("Automatic handoff is disabled".to_owned()));
        }
        if source.profile_choice.as_ref().is_some_and(|choice| {
            choice
                .skipped
                .iter()
                .any(|skip| skip.reason == RouteSkipReason::CyberPolicy)
        }) {
            return Err(unavailable(format!(
                "{} already continues a cyber-policy reroute, so this refusal is final.",
                source.id
            )));
        }
        let refused_route = Self::agent_route_id(source);
        let candidates: Vec<String> = self
            .cyber_policy_fallbacks(refused_route)
            .await?
            .into_iter()
            .map(|(route, _)| route.qualification_profile().to_owned())
            .filter(|profile| profile != &source.profile)
            .collect();
        if candidates.is_empty() {
            return Err(unavailable(format!(
                "Route {refused_route} has no fallback route whose qualified profile has a model/list-verified cyber access program."
            )));
        }
        Ok(candidates)
    }

    pub(super) async fn route_handoff(
        &self,
        request: &mut SubmitCommand,
        source: &Agent,
        route: &HandoffRoute,
    ) -> Result<(String, Value)> {
        let cyber_policy = route.reason == HandoffReason::CyberPolicy;
        let candidates = if cyber_policy {
            self.cyber_policy_handoff_candidates(source).await?
        } else {
            self.handoff_candidates(source, route)?
        };
        let role = if route.reason == HandoffReason::ProviderResponseWithheld {
            withheld_role(source)
        } else {
            route.role.as_deref()
        }
        .unwrap_or("handoff_fallback")
        .to_owned();
        let mut skipped: Vec<RouteSkip> = source
            .profile_choice
            .iter()
            .flat_map(|choice| &choice.skipped)
            .filter(|skip| skip.reason == RouteSkipReason::ProviderFailure)
            .cloned()
            .collect();
        if route.reason != HandoffReason::SessionBroken
            && (route.reason != HandoffReason::SessionLost || source.state != AgentState::Lost)
        {
            skipped.push(RouteSkip {
                profile: source.profile.clone(),
                reason: match route.reason {
                    HandoffReason::ProviderResponseWithheld => RouteSkipReason::ProviderWithheld,
                    HandoffReason::CyberPolicy => RouteSkipReason::CyberPolicy,
                    _ => RouteSkipReason::ProviderFailure,
                },
                quota_status: RouteQuotaStatus::Unknown,
            });
        }
        let reason = match route.reason {
            HandoffReason::ProviderHold => format!(
                "{} is on a provider {} hold",
                source.profile,
                route.kind.map_or("quota", |kind| kind.as_str())
            ),
            HandoffReason::ProviderResponseWithheld => "Provider withheld the response".to_owned(),
            HandoffReason::CyberPolicy => format!(
                "the provider refused the {} turn under its cyber policy",
                source.profile
            ),
            HandoffReason::SessionLost => format!("the {} session ended", source.profile),
            HandoffReason::SessionBroken => {
                format!("the {} session reported broken history", source.profile)
            }
            HandoffReason::Routing | HandoffReason::Request => {
                format!("the work moved from {}", source.profile)
            }
        };
        let decision = RoutingDecision {
            source: if cyber_policy {
                format!("routes.{}.fallback", Self::agent_route_id(source))
            } else {
                format!("settings.routing.{role}")
            },
            role,
            profile: None,
            reason,
            skipped,
            quota_status: RouteQuotaStatus::Unknown,
            provider_failover: None,
            owner_automation: true,
        };
        let can_commit = match source.workspace.as_deref() {
            Some(workspace) => self
                .inner
                .store
                .lock()
                .await
                .worktree_branch_base(workspace)?
                .is_some(),
            None => false,
        };
        // Every automatic hop and manager-requested successor consults the
        // task lineage's refusals, not only a withheld-response reaction.
        let withheld_provider_routes = self
            .inner
            .store
            .lock()
            .await
            .withheld_provider_routes(source, now_ms())?;
        let preflight = RoutePreflight {
            provider_switch: true,
            automatic: true,
            handoff_source: Some(source.clone()),
            withheld_provider_routes,
            withheld_fresh_session: route.withheld_fresh_session,
            handoff_allowed: route.allowed.clone(),
            handoff_no_commit: (!can_commit).then(|| source.profile.clone()),
            ..RoutePreflight::default()
        };
        let (name, _, snapshot) = self
            .choose_route(
                &Principal::Owner,
                request,
                candidates,
                None,
                decision,
                preflight,
            )
            .await?;
        Ok((name, switch_account_identity(&snapshot)))
    }

    async fn choose_route(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        candidates: Vec<String>,
        parent: Option<&Agent>,
        mut decision: RoutingDecision,
        mut preflight: RoutePreflight,
    ) -> Result<(String, String, Value)> {
        preflight.discovery_deadline =
            Some(std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET);
        let mut selected: Option<AvailableRoute> = None;
        let mut candidates = candidates.into_iter();
        for name in candidates.by_ref() {
            let mut quota_status = RouteQuotaStatus::Unknown;
            let evaluated = self
                .routing_candidate(
                    principal,
                    request,
                    &name,
                    parent,
                    &mut quota_status,
                    &mut preflight,
                )
                .await?;
            match evaluated {
                Ok(candidate) => {
                    if selected.as_ref().is_none_or(|prior| {
                        candidate.quota.weekly_used().is_some_and(|used| {
                            prior.quota.weekly_used().is_none_or(|first| used < first)
                        })
                    }) {
                        selected = Some(candidate);
                    }
                    break;
                }
                Err(reason) => {
                    decision.skipped.push(RouteSkip {
                        profile: name,
                        reason,
                        quota_status,
                    });
                }
            }
        }
        if let Some(AvailableRoute {
            name,
            harness,
            snapshot,
            quota,
        }) = selected
        {
            decision.profile = Some(name.clone());
            decision.reason = if preflight.provider_switch {
                format!("{}. Continuing on {name}", decision.reason)
            } else if preflight.arbitrated {
                "first policy candidate for the selected project".into()
            } else {
                "first available candidate".into()
            };
            if let Some(fallback) = &mut decision.provider_failover {
                fallback.retain(|route| route != &name);
            }
            decision.quota_status = quota.status;
            request.args["profile_choice"] = serde_json::to_value(decision)
                .map_err(|_| Error::new(ErrorCode::Internal, "routing decision encoding failed"))?;
            return Ok((name, harness, snapshot));
        }
        let wait = preflight.capacity_refusal.or_else(|| {
            (preflight.arbitrated
                || preflight.provider_refusal.as_ref().is_some_and(|error| {
                    error.failure_where.as_deref() == Some("provider.model_mismatch")
                }))
            .then_some(preflight.provider_refusal)
            .flatten()
        });
        let routing_error = Error::new(
            ErrorCode::RoutingUnavailable,
            serde_json::to_string(&decision)
                .map_err(|_| Error::new(ErrorCode::Internal, "routing refusal encoding failed"))?,
        );
        let mut error = wait
            .or(preflight.profile_command_refusal)
            .unwrap_or(routing_error);
        error.routing = Some(Box::new(decision));
        Err(error)
    }

    async fn routing_candidate(
        &self,
        principal: &Principal,
        request: &SubmitCommand,
        name: &str,
        parent: Option<&Agent>,
        quota_status: &mut RouteQuotaStatus,
        preflight: &mut RoutePreflight,
    ) -> Result<std::result::Result<AvailableRoute, RouteSkipReason>> {
        if let Some(parent) = parent
            && name != parent.profile
            && !parent
                .profile_snapshot
                .get("child_profiles")
                .and_then(Value::as_array)
                .is_some_and(|allowed| {
                    allowed
                        .iter()
                        .any(|name_value| name_value.as_str() == Some(name))
                })
        {
            return Ok(Err(RouteSkipReason::Unauthorized));
        }
        let inherited_snapshot = parent.is_some_and(|parent| parent.profile == name);
        let mut snapshot = if let Some(parent) = parent.filter(|parent| parent.profile == name) {
            parent.profile_snapshot.clone()
        } else {
            match self.resolve_profile_cached(name) {
                Ok(mut snapshot) => {
                    if crate::config::capture_native_store_inputs(
                        &mut snapshot,
                        self.inner.stand_store_root.as_deref(),
                    )
                    .is_err()
                    {
                        return Ok(Err(RouteSkipReason::InvalidProfile));
                    }
                    snapshot
                }
                Err(_) => return Ok(Err(RouteSkipReason::InvalidProfile)),
            }
        };
        let harness = required_text(&snapshot, "harness")?.to_owned();
        if let Some(source) = &preflight.audit_source
            && !super::goal_audit::prepare_audit_profile(source, &harness, &mut snapshot)
        {
            return Ok(Err(RouteSkipReason::InvalidProfile));
        }
        // A failed self-check removes the harness from automatic routing until
        // a later check passes (#932 item 3). Explicit Owner launches bypass
        // routing, so they still work.
        if self
            .inner
            .store
            .lock()
            .await
            .harness_check_blocks_automatic(&harness)?
        {
            return Ok(Err(RouteSkipReason::HarnessCheckFailed));
        }
        if let Some(parent) = parent
            && hierarchy::inherit_child_launch_bounds(&mut snapshot, parent).is_err()
        {
            return Ok(Err(RouteSkipReason::Unauthorized));
        }
        let configured_pin = crate::adhoc::explicit_profile_command(&snapshot, &harness).is_some();
        let command_source = preflight
            .provider_source
            .as_ref()
            .or_else(|| parent.filter(|parent| parent.harness == harness))
            .map(|source| &source.profile_snapshot);
        let command_bound = inherited_snapshot || command_source.is_some();
        if !inherited_snapshot
            && let Some(source) = command_source
            && crate::adhoc::inherit_profile_command(&mut snapshot, source, &harness).is_err()
        {
            return Ok(Err(RouteSkipReason::Unauthorized));
        }
        if parent.is_some() {
            let mut candidate = request.clone();
            candidate.args["profile"] = Value::String(name.to_owned());
            install_frozen_profile(&mut candidate, &harness, snapshot.clone(), true)?;
            let store = self.inner.store.lock().await;
            if hierarchy::check_agent_launch_authority(&store, principal, &candidate).is_err() {
                return Ok(Err(RouteSkipReason::Unauthorized));
            }
        }
        if let Some(authority) = preflight.provider_authority {
            let matches = match &preflight.provider_source {
                Some(source) => eliot_core::provider_failover_authority_matches(
                    &source.profile_snapshot,
                    &snapshot,
                )?,
                None => eliot_core::provider_switch_authority(&snapshot)? == authority,
            };
            if !matches {
                return Ok(Err(RouteSkipReason::Unauthorized));
            }
        }
        if preflight.withheld_fresh_session {
            if !preflight.handoff_source.as_ref().is_some_and(|source| {
                eliot_core::withheld_fresh_session_matches(&source.profile_snapshot, &snapshot)
            }) {
                return Ok(Err(RouteSkipReason::InvalidProfile));
            }
        } else if !preflight.withheld_provider_routes.is_empty() {
            let profile_withheld = preflight
                .withheld_provider_routes
                .contains(&eliot_core::provider_profile_refusal_marker(name));
            let route_withheld = eliot_core::provider_response_route_key(&snapshot)
                .is_some_and(|key| preflight.withheld_provider_routes.contains(&key));
            if profile_withheld || route_withheld {
                return Ok(Err(RouteSkipReason::ProviderWithheld));
            }
        }
        if let Some(source) = &preflight.handoff_source
            && eliot_core::handoff_authority_refusal(&source.profile_snapshot, &snapshot).is_some()
        {
            return Ok(Err(RouteSkipReason::WiderAuthority));
        }
        if preflight
            .handoff_no_commit
            .as_deref()
            .is_some_and(|source| source != name)
            && crate::work_truth::needs_commit_roots(&harness, &snapshot)
        {
            return Ok(Err(RouteSkipReason::CannotCommit));
        }
        if preflight
            .handoff_allowed
            .as_ref()
            .is_some_and(|allowed| !allowed.iter().any(|profile| profile == name))
        {
            return Ok(Err(RouteSkipReason::Unauthorized));
        }
        if command_bound
            && configured_pin
            && let Some(cmd) = crate::adhoc::explicit_profile_command(&snapshot, &harness)
            && !crate::adhoc::profile_command_exists(cmd)
        {
            preflight.profile_command_refusal.get_or_insert_with(|| {
                crate::adhoc::missing_profile_command_refusal(name, &harness, cmd, None)
            });
            return Ok(Err(RouteSkipReason::MissingProfileCommand));
        }
        let deadline = preflight
            .discovery_deadline
            .ok_or_else(|| Error::new(ErrorCode::Internal, "routing has no discovery deadline"))?;
        if command_bound {
            if !native_installed(&harness, &snapshot) {
                return Ok(Err(RouteSkipReason::NotInstalled));
            }
        } else {
            let cmd = snapshot["cmd"].as_str();
            match self
                .resolve_launch_executable(name, &harness, cmd, deadline)
                .await
            {
                Ok(candidate) => {
                    crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate)?;
                }
                Err(error) => {
                    let refusal = eliot_core::AdmissionRefusal::of_parts(
                        error.code.as_str(),
                        error.failure_where.as_deref(),
                        error.origin,
                    );
                    if refusal == Some(eliot_core::AdmissionRefusal::ProfileCommand) {
                        preflight.profile_command_refusal.get_or_insert(error);
                        return Ok(Err(RouteSkipReason::MissingProfileCommand));
                    }
                    return Ok(Err(RouteSkipReason::NotInstalled));
                }
            }
        }
        if !command_bound {
            self.resolve_launch_default(&harness, name, &mut snapshot, deadline)
                .await?;
        }
        let quota = self
            .read_candidate_quota(name, &harness, &snapshot, deadline)
            .await;
        *quota_status = quota.status;
        // Passive reads can take time. Recheck live state before freezing.
        if preflight.check_candidate_holds() {
            if !preflight.preview {
                self.refresh_model_hold(name, &snapshot).await;
            }
            let store = self.inner.store.lock().await;
            let probe_at = preflight.offer_due_probe.then(now_ms);
            if let Some(error) = store.routing_refusal_with_reserve(
                name,
                &harness,
                &snapshot,
                probe_at,
                !preflight.automatic,
                preflight
                    .provider_source
                    .as_ref()
                    .or(preflight.handoff_source.as_ref()),
            )? {
                return Ok(Err(preflight.record(error)));
            }
        }
        Ok(Ok(AvailableRoute {
            name: name.to_owned(),
            harness,
            snapshot,
            quota,
        }))
    }

    async fn read_candidate_quota(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
        deadline: std::time::Instant,
    ) -> CandidateQuota {
        if known_no_quota_readback(snapshot) {
            return CandidateQuota {
                status: RouteQuotaStatus::Unsupported,
                unmapped: false,
                headroom: None,
            };
        }
        let evidence = self
            .quota_for_snapshot(
                harness.to_owned(),
                Some(snapshot.clone()),
                profile.to_owned(),
                deadline,
            )
            .await
            .ok();
        route_quota(evidence.as_ref(), snapshot, now_ms())
    }
}

fn account_identity(snapshot: &Value) -> Value {
    let mut identity = json!({"account":snapshot.get("account"), "native_store":snapshot.get("native_store_binding"),
        "native_route_identity":snapshot.get("native_route_identity"),
        "integration":snapshot.get("auth_integration"), "route":snapshot.get("route_binding"),
        "pass_env":snapshot.get("pass_env"), "api_key_env":snapshot.get("api_key_env"),
        "literal_env":snapshot.get("literal_env")});
    for (key, selector) in
        crate::config::frozen_store_environments().flat_map(|native| native.account_identity_keys)
    {
        identity[*key] = snapshot["pass_env_values"][*selector].clone();
    }
    identity
}

pub(super) fn switch_account_identity(snapshot: &Value) -> Value {
    let mut identity = account_identity(snapshot);
    // Compare the frozen selectors. The effective store binding is captured
    // at dispatch and exists on the source but not the prospective route.
    identity.as_object_mut().unwrap().remove("native_store");
    identity
}

fn native_installed(harness: &str, snapshot: &Value) -> bool {
    if crate::harness_capabilities::ProfileCapabilities::of(harness).latest_cmd {
        if let Some(pin) = crate::adhoc::explicit_profile_command(snapshot, harness) {
            return eliot_plugin::install::is_native_executable(std::path::Path::new(pin));
        }
        return crate::adhoc::ranked_candidate_available(harness);
    }
    let cmd = snapshot
        .get("cmd")
        .and_then(Value::as_str)
        .unwrap_or(harness);
    let path = std::path::Path::new(cmd);
    if path.is_absolute() || path.components().count() > 1 {
        return path.is_file();
    }
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|dir| {
            dir.join(cmd).is_file() || cfg!(windows) && dir.join(format!("{cmd}.exe")).is_file()
        })
    })
}

pub(super) fn route_quota(
    quota: Option<&catalog::ScopedQuota>,
    snapshot: &Value,
    now: i64,
) -> CandidateQuota {
    let model = snapshot["model"]
        .as_str()
        .or_else(|| snapshot["daemon_model"].as_str());
    if let Some(projection) = quota.and_then(|quota| catalog::projected_quota(quota, model, now)) {
        if projection.mapping == catalog::QuotaMapping::Unmapped {
            return CandidateQuota {
                status: RouteQuotaStatus::Unknown,
                unmapped: true,
                headroom: None,
            };
        }
        return CandidateQuota {
            status: if projection.exhausted || projection.headroom.max_used.is_some() {
                RouteQuotaStatus::Supported
            } else {
                RouteQuotaStatus::Unknown
            },
            unmapped: false,
            headroom: Some(projection.headroom),
        };
    }
    let status = if quota.is_some_and(|quota| quota.response.status == "unsupported") {
        RouteQuotaStatus::Unsupported
    } else {
        RouteQuotaStatus::Unknown
    };
    CandidateQuota {
        status,
        unmapped: false,
        headroom: None,
    }
}

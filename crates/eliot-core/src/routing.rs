//! Frozen nonsecret route and capacity inputs shared by the daemon and plugins.
//! Validation is pure; credentials are referenced only by environment-variable name.

use crate::ErrorCode;
use crate::{Agent, Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

/// Accepted route identity pinned to a specific effective process profile.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedRouteBinding {
    pub route_id: String,
    pub routes_rev: i64,
    pub harness: String,
    pub verified_version: String,
    pub model: String,
    pub account_id: String,
    pub process_profile_id: String,
    pub process_profile_rev: String,
}

impl AcceptedRouteBinding {
    pub const SNAPSHOT_FIELD: &str = "accepted_route_binding";

    pub fn scope(&self) -> Result<String> {
        let identity = (
            &self.route_id,
            &self.harness,
            &self.verified_version,
            &self.model,
            &self.account_id,
            &self.process_profile_id,
            &self.process_profile_rev,
        );
        let bytes = serde_json::to_vec(&identity)
            .map_err(|_| Error::new(ErrorCode::Internal, "route identity could not be encoded"))?;
        Ok(format!(
            "route:{}",
            crate::api::inference::sha256_hex(&bytes)
        ))
    }

    pub fn account_scope(account: &str) -> String {
        format!("account-id:{account}")
    }
}

/// The routing choice frozen at launch admission. `profile` is absent when
/// policy had no available candidate; `quota_status` keeps unsupported or
/// unavailable readback visible even when the selected candidate is usable.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingDecision {
    pub role: String,
    pub profile: Option<String>,
    pub source: String,
    pub reason: String,
    pub skipped: Vec<RouteSkip>,
    pub quota_status: RouteQuotaStatus,
    /// Frozen, ordered tail of an Owner's opted-in role launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_failover: Option<Vec<String>>,
    /// Preserve automation admission policy on a provider successor.
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub owner_automation: bool,
}

/// Why an ordered routing candidate was not selected.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteSkipReason {
    NotInstalled,
    MissingProfileCommand,
    ProviderHold,
    ProviderFailure,
    QuotaExhausted,
    QuotaReserve,
    QuotaUnknown,
    CapacityFull,
    Unauthorized,
    /// The candidate's frozen authority is not provably equal or narrower.
    WiderAuthority,
    /// This task already received a withheld provider response on this route
    /// or profile.
    ProviderWithheld,
    /// A sandboxed candidate could not commit on this worktree's branch.
    CannotCommit,
    InvalidProfile,
    HarnessCheckFailed,
}

impl RouteSkipReason {
    pub fn user_message(self) -> &'static str {
        match self {
            Self::NotInstalled => "not installed",
            Self::MissingProfileCommand => {
                "pinned executable missing (omit cmd to follow the installation)"
            }
            Self::ProviderHold => "provider on hold",
            Self::ProviderFailure => "provider refused the previous attempt",
            Self::QuotaExhausted => "quota used up",
            Self::QuotaReserve => "owner quota reserve",
            Self::QuotaUnknown => "quota unknown and profile requires a reading",
            Self::CapacityFull => "at capacity",
            Self::Unauthorized => "not allowed here",
            Self::WiderAuthority => "authority wider than the source",
            Self::ProviderWithheld => "provider withheld a response on this route for this task",
            Self::CannotCommit => "its sandbox cannot commit on this branch",
            Self::InvalidProfile => "profile does not resolve",
            Self::HarnessCheckFailed => "harness self-check failed and awaits a later pass",
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteQuotaStatus {
    Supported,
    Unsupported,
    Unknown,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSkip {
    pub profile: String,
    pub reason: RouteSkipReason,
    pub quota_status: RouteQuotaStatus,
}

/// Explicit selectors belong to an ad-hoc launch or a saved role profile.
pub const PROVIDER_LAUNCH_OVERRIDE_FIELDS: &[&str] = &[
    "model",
    "effort",
    "access",
    "auth",
    "cmd",
    "permissions",
    "approval_policy",
    "approval",
    "permission_mode",
    "mode",
    "dangerously_skip_permissions",
    "auth_integration",
    "workspace_mode",
    "inherit_env",
    "secret_env_names",
    "collaboration_mode",
    "native_subagents",
    "control",
    "child_profiles",
    "mcp",
    "mcp_allow",
    "sandbox",
    "account",
    "proxy",
    "route_binding",
    "api_key_env",
    "pass_env",
    "literal_env",
];

/// Authority must match exactly for an automatic switch. Profile order,
/// model and effort can vary. The normal launch still verifies native
/// readback against the selected frozen permissions and approval policy.
pub fn provider_switch_authority(snapshot: &Value) -> Result<[u8; 32]> {
    switch_authority(snapshot, true)
}

/// A growth switch follows the Owner's current account on the same preset.
/// All other frozen launch authority, including credentials and endpoint, is exact.
pub fn growth_switch_authority_matches(source: &Value, candidate: &Value) -> Result<bool> {
    Ok(switch_authority(source, false)? == switch_authority(candidate, false)?)
}

fn switch_authority(snapshot: &Value, include_account: bool) -> Result<[u8; 32]> {
    if !snapshot.is_object() || snapshot["harness"].as_str().is_none() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "provider switch has no frozen profile authority",
        ));
    }
    let fields = [
        "harness",
        "access",
        "permissions",
        "approval_policy",
        "approval",
        "permission_mode",
        "dangerously_skip_permissions",
        "mode",
        "sandbox",
        "native_subagents",
        "control",
        "child_profiles",
        "mcp",
        "mcp_allow",
        "mcp_cloud_hostname",
        "account",
        "proxy",
        "route_binding",
        "auth_integration",
        "native_route_identity",
        "api_key_env",
        "pass_env",
        "pass_env_values",
        "literal_env",
        "cmd",
        "setup",
        "collaboration_mode",
        "workspace_mode",
        "inherit_env",
        "secret_env_names",
    ];
    let authority = Value::Object(
        fields
            .into_iter()
            .filter(|key| include_account || *key != "account")
            .filter_map(|key| {
                snapshot
                    .get(key)
                    .map(|value| (key.to_owned(), value.clone()))
            })
            .collect(),
    );
    crate::canonical_json_sha256(&authority).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "provider switch authority could not be encoded",
        )
    })
}

/// Native access as a closed range on one ladder: 0 read-only, 1 every action
/// asks, 2 automatic approval, 3 full access. A range states what the frozen
/// fields can prove: a value that native settings can still change spans every
/// level it could resolve to. `None` is a value this check does not recognize.
fn native_access_range(snapshot: &Value) -> Option<crate::api::harness::NativeAccessBounds> {
    let harness = snapshot.get("harness")?.as_str()?;
    let read = crate::api::HarnessCapabilities::for_harness(harness)?.native_access_bounds?;
    read(snapshot)
}

fn names(snapshot: &Value, key: &str) -> Option<std::collections::BTreeSet<String>> {
    match snapshot.get(key) {
        None | Some(Value::Null) => Some(std::collections::BTreeSet::new()),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| value.as_str().map(str::to_owned))
            .collect(),
        Some(_) => None,
    }
}

/// Frozen Codex response route across aliases. Use the account and the selector
/// that supplies credentials for this route. Never hash or retain a credential.
pub fn provider_response_route_key(snapshot: &Value) -> Option<String> {
    let capabilities = crate::api::HarnessCapabilities::for_harness(snapshot["harness"].as_str()?)?;
    if !capabilities.provider_response_withholding {
        return None;
    }
    let identity = (capabilities.provider_response_route_identity?)(snapshot)?;
    serde_json::to_vec(&identity)
        .ok()
        .map(|bytes| crate::api::inference::sha256_hex(&bytes))
}

/// The withheld-route set entry that refuses a profile name for a task. Route
/// digests never start with `profile:`, so the two forms cannot collide.
pub fn provider_profile_refusal_marker(profile: &str) -> String {
    format!("profile:{profile}")
}

/// A fresh session on a withheld preset must retain its explicit native model.
/// A harness default cannot prove the same model across two sessions.
pub fn withheld_fresh_session_matches(source: &Value, candidate: &Value) -> bool {
    source["harness"]
        .as_str()
        .is_some_and(|harness| candidate["harness"] == harness)
        && source["model"]
            .as_str()
            .is_some_and(|model| !model.trim().is_empty() && candidate["model"] == model)
        && provider_response_route_key(source) == provider_response_route_key(candidate)
}

/// Why `candidate` may not take over work from `source` automatically or at a
/// manager's request; `None` when its authority is provably equal or narrower.
/// Credentials, model and executable belong to the candidate profile the Owner
/// named in policy. Everything that decides what the session may do is compared.
pub fn handoff_authority_refusal(source: &Value, candidate: &Value) -> Option<&'static str> {
    const ACCESS_FIELDS: [&str; 7] = [
        "harness",
        "permissions",
        "approval_policy",
        "approval",
        "permission_mode",
        "dangerously_skip_permissions",
        "mode",
    ];
    const EXACT_FIELDS: [&str; 7] = [
        "sandbox",
        "workspace_mode",
        "inherit_env",
        "secret_env_names",
        "literal_env",
        "collaboration_mode",
        "setup",
    ];
    let identical_access = ACCESS_FIELDS
        .iter()
        .all(|key| source.get(key) == candidate.get(key));
    if !identical_access {
        let (Some((source_floor, _)), Some((_, candidate_ceiling))) =
            (native_access_range(source), native_access_range(candidate))
        else {
            return Some("native access is not comparable");
        };
        if candidate_ceiling > source_floor {
            return Some("native access is wider");
        }
    }
    if EXACT_FIELDS
        .iter()
        .any(|key| source.get(key) != candidate.get(key))
    {
        return Some("sandbox, environment or setup differs");
    }
    let control = |snapshot: &Value| match snapshot.get("control") {
        None => Some(crate::AgentControl::Slf),
        Some(value) => crate::AgentControl::parse(value.as_str()?).ok(),
    };
    match (control(source), control(candidate)) {
        (Some(source), Some(candidate)) if candidate <= source => {}
        _ => return Some("Swarm control is wider"),
    }
    // An unset value is read as the narrower setting on the source and the
    // wider setting on the candidate.
    if candidate.get("native_subagents").and_then(Value::as_str) != Some("deny")
        && source.get("native_subagents").and_then(Value::as_str) != Some("allow")
    {
        return Some("native subagents are wider");
    }
    if candidate.get("mcp").and_then(Value::as_str) != Some("minimal")
        && source.get("mcp").and_then(Value::as_str) != Some("inherit")
    {
        return Some("MCP inheritance is wider");
    }
    if source.get("mcp").and_then(Value::as_str) != Some("inherit")
        && !subset(source, candidate, "mcp_allow")
    {
        return Some("MCP allow list is wider");
    }
    if !subset(source, candidate, "child_profiles") {
        return Some("child profiles are wider");
    }
    if !subset(source, candidate, "pass_env") {
        return Some("passed environment is wider");
    }
    if !subset(source, candidate, "scratch") {
        return Some("worktree cleanup paths are wider");
    }
    let identity = |snapshot: &Value| {
        snapshot
            .get("pass_agent_identity_to_shell")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    };
    if identity(candidate) && !identity(source) {
        return Some("shell receives the Agent identity");
    }
    None
}

fn subset(source: &Value, candidate: &Value, key: &str) -> bool {
    match (names(source, key), names(candidate, key)) {
        (Some(source), Some(candidate)) => candidate.is_subset(&source),
        _ => false,
    }
}

const MAX_NAME_BYTES: usize = 128;
const MAX_ENV_NAME_BYTES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteBinding {
    /// Name used as the Codex provider ID.
    pub name: String,
    /// Owner-run endpoint used for bounded readiness reads.
    pub endpoint: String,
    /// Explicit absolute path for readiness reads.
    pub readiness_path: String,
    /// Explicit Responses-compatible provider base URL.
    pub provider_base_url: String,
    /// Runtime-only credential reference; its value is never part of this DTO.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_key_env_name: Option<String>,
}

impl RouteBinding {
    /// Canonical generic URL components used when an adapter declares a route
    /// identity based on an HTTP endpoint.
    pub fn provider_url_identity(value: &str) -> Option<(String, String)> {
        let url = validate_http_url(value).ok()?;
        Some((
            url.origin().ascii_serialization(),
            url.path().trim_end_matches('/').to_owned(),
        ))
    }

    pub fn validate(&self) -> Result<()> {
        if !valid_name(&self.name) {
            return Err(invalid_route("invalid route name"));
        }

        let endpoint = validate_http_url(&self.endpoint)
            .map_err(|_| invalid_route("invalid route endpoint"))?;
        validate_http_url(&self.provider_base_url)
            .map_err(|_| invalid_route("invalid provider base URL"))?;

        if !valid_readiness_path(&self.readiness_path, &endpoint) {
            return Err(invalid_route("invalid route readiness path"));
        }

        if self
            .client_key_env_name
            .as_deref()
            .is_some_and(|name| !valid_client_key_env_name(name))
        {
            return Err(invalid_route("invalid route client key environment name"));
        }

        Ok(())
    }

    /// Validate against the owning adapter's route-selector environment names.
    pub fn validate_for(&self, harness: &str) -> Result<()> {
        self.validate()?;
        let selector = crate::api::HarnessCapabilities::for_harness(harness)
            .and_then(|capabilities| capabilities.route_client_key_env_selector);
        if self
            .client_key_env_name
            .as_deref()
            .is_some_and(|name| selector.is_some_and(|is_selector| is_selector(name)))
        {
            return Err(invalid_route(
                "route client key environment name selects the route",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityScope {
    /// Stable local key, such as `profile:codex-luna` or `proxy:opencodex`.
    pub scope: String,
    /// `None` is unlimited; zero disables admission to the scope.
    #[serde(default)]
    pub max_live: Option<u64>,
}

impl CapacityScope {
    pub fn validate(&self) -> Result<()> {
        let Some((kind, name)) = self.scope.split_once(':') else {
            return Err(invalid_capacity_scope());
        };
        match kind {
            "profile" | "account" | "proxy" => {
                if !valid_name(name) {
                    return Err(invalid_capacity_scope());
                }
            }
            "global" => {
                if name != "swarm" {
                    return Err(invalid_capacity_scope());
                }
            }
            "project" | "manager_assignment" => {
                if !valid_project_scope_name(name) {
                    return Err(invalid_capacity_scope());
                }
            }
            _ => return Err(invalid_capacity_scope()),
        }
        Ok(())
    }

    /// Stable scope key for this daemon's controlled load.
    pub fn global_scope() -> String {
        "global:swarm".to_owned()
    }

    /// Stable scope key for one registered project.
    pub fn is_daemon_owned(scope: &str) -> bool {
        scope == "global:swarm"
            || scope.starts_with("project:")
            || scope.starts_with("manager_assignment:")
    }

    pub fn project_scope(project: &str) -> String {
        format!("project:{project}")
    }

    /// Stable scope key for one project manager assignment.
    pub fn manager_assignment_scope(project: &str) -> String {
        format!("manager_assignment:{project}")
    }
}

/// Project and manager-assignment scope names ride the registered project id
/// when one is discovered, else the launch scope label, which defaults to the
/// canonical workspace path. Names only need to be non-empty, bounded and
/// free of control characters; the kind/name split is always the first colon.
/// Project and manager-assignment scope names ride the registered project id
/// when one is discovered, else the launch scope label, which defaults to the
/// canonical workspace path. Names only need to be non-empty, bounded and
/// free of control characters; the kind/name split is always the first colon.
fn valid_project_scope_name(value: &str) -> bool {
    if value.is_empty() || value.len() > 1024 {
        return false;
    }
    !value.contains(char::is_control)
}

/// Structured provider restriction facts accepted from an exact native result.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderRestrictionKind {
    RateLimit,
    Quota,
    Auth,
    ModelRemoved,
    ModelMismatch,
    Breaker,
    Outage,
}

impl ProviderRestrictionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RateLimit => "rate_limit",
            Self::Quota => "quota",
            Self::Auth => "auth",
            Self::ModelRemoved => "model_removed",
            Self::ModelMismatch => "model_mismatch",
            Self::Breaker => "breaker",
            Self::Outage => "outage",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderRestriction {
    pub kind: ProviderRestrictionKind,
    /// Vendor-supplied reset time in Unix milliseconds.
    pub retry_after: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
}

impl ProviderRestriction {
    pub fn validate(&self) -> Result<()> {
        if self.kind == ProviderRestrictionKind::Breaker
            || self.retry_after.is_some_and(|at| at < 0)
            || !valid_refusal_metadata(self.code.as_deref(), self.http_status)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid provider restriction",
            ));
        }
        Ok(())
    }
}

fn valid_refusal_metadata(code: Option<&str>, http_status: Option<u16>) -> bool {
    code.is_none_or(|code| {
        !code.is_empty()
            && code.len() <= 128
            && code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte))
    }) && http_status.is_none_or(|status| (100..=599).contains(&status))
}

/// Origin of the latest refusal recorded for a hold.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderHoldSource {
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_mismatch: Option<ProviderModelMismatch>,
}

pub const PROVIDER_MODEL_UNNAMED: &str = "provider did not name a model";

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModelMismatch {
    pub requested_model: String,
    pub reported_model: String,
    /// Digest of the installed build and settings at mismatch observation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

impl ProviderModelMismatch {
    pub fn validate(&self) -> Result<()> {
        let valid_id = |model: &str| {
            !model.trim().is_empty() && model.len() <= 256 && !model.chars().any(char::is_control)
        };
        if !valid_id(&self.requested_model)
            || !valid_id(&self.reported_model)
            || self.requested_model == self.reported_model
            || self.revision.as_ref().is_some_and(|value| {
                value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid provider model mismatch evidence",
            ));
        }
        Ok(())
    }

    pub fn reason(&self) -> String {
        format!(
            "model_mismatch: requested {}, provider reported {}",
            self.requested_model, self.reported_model
        )
    }
}

/// Separate profile model holds from account/quota holds on the same route.
pub fn model_hold_scope(profile: &str) -> String {
    format!("model:{profile}")
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderHoldState {
    Held,
    Probing,
}

/// Reserved launch argument set only by daemon-owned provider maintenance.
pub const PROVIDER_PROBE_LAUNCH_ARG: &str = "_provider_probe";
/// Fixed task sent by the isolated maintenance probe Agent.
pub const PROVIDER_PROBE_PROMPT: &str = "Reply with exactly OK. Do not use tools or modify files.";

impl ProviderHoldState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Held => "held",
            Self::Probing => "probing",
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderHold {
    /// Frozen account-and-harness key or exact-profile key.
    pub scope: String,
    pub kind: ProviderRestrictionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ProviderHoldSource>,
    pub retry_after: Option<i64>,
    pub probe_command: Option<String>,
    pub state: ProviderHoldState,
    pub updated_at: i64,
    /// Next automatic minimal probe time when no provider reset is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_probe_at: Option<i64>,
    /// Timestamp when the current uninterrupted hold began.
    #[serde(default)]
    pub held_since: i64,
    #[serde(default)]
    pub automatic_probes: u32,
    #[serde(default)]
    pub probe_outcome_unknown: bool,
}

pub const MAX_AUTOMATIC_PROVIDER_PROBES: u32 = 6;
pub const UNATTRIBUTED_PROVIDER_HOLD_REASON: &str =
    "legacy account hold has no attributable harness";
/// Allows weekly quota windows while bounding untrusted vendor deadlines.
pub const MAX_PROVIDER_RESET_HORIZON_MS: i64 = 8 * 24 * 60 * 60 * 1_000;

impl ProviderHold {
    /// This subscription hold is eligible for a read-only allowance check.
    pub fn uses_passive_quota_readback(&self) -> bool {
        self.kind == ProviderRestrictionKind::Quota
            && self.source.as_ref().is_some_and(|source| {
                crate::api::HarnessCapabilities::of(&source.harness)
                    .retained_quota
                    .is_some()
            })
    }

    pub fn validate(&self) -> Result<()> {
        validate_provider_scope(&self.scope)?;
        let mismatch = self
            .source
            .as_ref()
            .and_then(|source| source.model_mismatch.as_ref());
        if (self.kind == ProviderRestrictionKind::ModelMismatch) != mismatch.is_some()
            || (mismatch.is_some()
                && (self.retry_after.is_some()
                    || self.next_probe_at.is_some()
                    || self.state != ProviderHoldState::Held
                    || !self.scope.starts_with("model:")))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid model mismatch hold",
            ));
        }
        if let Some(mismatch) = mismatch {
            mismatch.validate()?;
        }
        let latest_reset = self
            .updated_at
            .saturating_add(MAX_PROVIDER_RESET_HORIZON_MS);
        if self.source.as_ref().is_some_and(|source| {
            source.harness.trim().is_empty()
                || source.harness.chars().any(char::is_control)
                || !valid_refusal_metadata(source.code.as_deref(), source.http_status)
        }) || self
            .retry_after
            .is_some_and(|at| at < 0 || at > latest_reset)
            || self.next_probe_at.is_some_and(|at| at < 0)
            || self.automatic_probes > MAX_AUTOMATIC_PROVIDER_PROBES
            || self.held_since < 0
            || self.held_since > self.updated_at
            || (self.retry_after.is_some() && self.next_probe_at.is_some())
            || (self.next_probe_at.is_some()
                && !matches!(
                    self.kind,
                    ProviderRestrictionKind::RateLimit
                        | ProviderRestrictionKind::Quota
                        | ProviderRestrictionKind::Breaker
                        | ProviderRestrictionKind::Auth
                        | ProviderRestrictionKind::Outage
                ))
            || self.probe_command.as_ref().is_some_and(|command| {
                command.trim().is_empty()
                    || command.len() > crate::limits::MAX_COMMAND_ID_BYTES
                    || command.chars().any(char::is_control)
            })
            || matches!(self.state, ProviderHoldState::Probing) != self.probe_command.is_some()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid provider hold state",
            ));
        }
        Ok(())
    }
}

pub fn is_unattributed_provider_hold(scope: &str) -> bool {
    scope
        .strip_prefix("account:")
        .is_some_and(|name| !name.contains('.'))
}

/// Resolve the hold scope from the Agent's frozen account and harness, or profile only.
/// A shared adopted proxy (`route_binding`/`proxy`) is a capacity scope, never
/// a provider-hold scope: a per-turn restriction proves only the admitted
/// account/profile restriction, not that the whole proxy service is held.
pub fn frozen_provider_scope(agent: &Agent) -> Result<String> {
    frozen_provider_scope_for(&agent.profile, &agent.harness, &agent.profile_snapshot)
}

/// Resolve the same frozen provider scope while projecting a compact Agent
/// row from the stored profile snapshot. Account scopes include its harness so
/// identically named accounts in different harnesses remain independent. The
/// canonical account key is `account:<name>.<harness>`.
pub fn frozen_provider_scope_for(
    profile: &str,
    harness: &str,
    profile_snapshot: &Value,
) -> Result<String> {
    let snapshot = profile_snapshot
        .as_object()
        .ok_or_else(invalid_provider_scope)?;

    let scope = match snapshot.get("account") {
        Some(account) => {
            let account = account.as_str().ok_or_else(invalid_provider_scope)?;
            format!("account:{account}.{harness}")
        }
        None => format!("profile:{profile}"),
    };

    validate_provider_scope(&scope).map_err(|_| invalid_provider_scope())?;
    Ok(scope)
}

pub(crate) fn validate_provider_scope(scope: &str) -> Result<()> {
    if let Some(route) = scope.strip_prefix("route:") {
        return crate::is_lowercase_hex(route, 64)
            .then_some(())
            .ok_or_else(invalid_provider_scope);
    }
    if let Some(account) = scope.strip_prefix("account-id:") {
        return valid_name(account)
            .then_some(())
            .ok_or_else(invalid_provider_scope);
    }
    if let Some(profile) = scope.strip_prefix("model:") {
        return if valid_name(profile) {
            Ok(())
        } else {
            Err(invalid_provider_scope())
        };
    }
    if let Some(account) = scope.strip_prefix("account:")
        && let Some((name, harness)) = account.split_once('.')
    {
        // Profile/account names cannot contain '.', so this delimiter keeps
        // the harness-qualified key disjoint from legacy `account:<name>` keys.
        return if valid_name(name) && crate::api::is_supported_harness(harness) {
            Ok(())
        } else {
            Err(invalid_provider_scope())
        };
    }

    CapacityScope {
        scope: scope.to_owned(),
        max_live: None,
    }
    .validate()
}

fn invalid_provider_scope() -> Error {
    Error::new(ErrorCode::Invalid, "frozen provider scope is invalid")
}

fn validate_http_url(value: &str) -> std::result::Result<Url, ()> {
    if value.is_empty() || value.trim() != value || value.chars().any(char::is_control) {
        return Err(());
    }

    let url = Url::parse(value).map_err(|_| ())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || authority_has_userinfo(value)
    {
        return Err(());
    }
    Ok(url)
}

fn authority_has_userinfo(value: &str) -> bool {
    let Some((_, after_scheme)) = value.split_once("://") else {
        return false;
    };
    after_scheme
        .split(['/', '?', '#'])
        .next()
        .is_some_and(|authority| authority.contains('@'))
}

fn valid_readiness_path(path: &str, endpoint: &Url) -> bool {
    if path.is_empty()
        || path.trim() != path
        || !path.starts_with('/')
        || path.starts_with("//")
        || path.contains(['?', '#'])
        || path.chars().any(char::is_control)
    {
        return false;
    }

    let Ok(target) = endpoint.join(path) else {
        return false;
    };
    target.scheme() == endpoint.scheme()
        && target.host_str() == endpoint.host_str()
        && target.port_or_known_default() == endpoint.port_or_known_default()
        && target.query().is_none()
        && target.fragment().is_none()
        && target.username().is_empty()
        && target.password().is_none()
}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NAME_BYTES
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
}

fn valid_client_key_env_name(value: &str) -> bool {
    let mut characters = value.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    let valid_syntax = value.len() <= MAX_ENV_NAME_BYTES
        && (first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_');
    valid_syntax && !value.to_ascii_uppercase().starts_with("ELIOT_AGENT_")
}

fn invalid_route(message: &str) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

fn invalid_capacity_scope() -> Error {
    Error::new(ErrorCode::Invalid, "invalid capacity scope")
}

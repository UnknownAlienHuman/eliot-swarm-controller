//! Typed Owner definitions for the accepted workflow and route policies.

use super::{Error, ErrorCode, MAX_TASK_DEFINITION_BYTES, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MAX_DEFINITION_ENTRIES: usize = 256;
pub const MAX_TRIGGERS: usize = 256;
const MAX_ROUTING_ENTRIES: usize = 512;
const MAX_ID_BYTES: usize = 128;
const MAX_TEXT_BYTES: usize = 4096;

pub fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_ID_BYTES
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// Return the exact route ID selected by a project cloud-route allowlist entry.
///
/// The suffix uses the same bounded identifier syntax as RouteDefinition::id.
pub fn cloud_route_selector(value: &str) -> Option<&str> {
    let route_id = value.strip_prefix("cloud:")?;
    valid_id(route_id).then_some(route_id)
}

fn require_id(value: &str, field: &str) -> Result<()> {
    if valid_id(value) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} is not a valid bounded identifier"),
        ))
    }
}

fn require_text(value: &str, field: &str) -> Result<()> {
    if !value.is_empty() && value.len() <= MAX_TEXT_BYTES && !value.contains('\0') {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} is empty or exceeds its bound"),
        ))
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesGetRequest {}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesGetResponse {
    pub routes_rev: i64,
    pub definition: Option<RoutesDefinition>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesEditRequest {
    pub id: String,
    pub expected_rev: i64,
    pub definition: RoutesDefinition,
}

pub type RoutesEditResponse = RoutesGetResponse;

#[derive(schemars::JsonSchema, Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesQualificationRequest {}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesQualificationResponse {
    pub routes_rev: i64,
    pub routes: BTreeMap<String, RouteQualificationView>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteQualifyRequest {
    pub id: String,
    pub route_id: String,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteQualificationStatus {
    Qualified,
    Stale,
    Refused,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteQualificationView {
    pub status: RouteQualificationStatus,
    pub record: Option<RouteQualification>,
}

/// Qualification inputs that can be inspected without starting the harness.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteQualificationTarget {
    pub route_id: String,
    pub harness: String,
    pub model: String,
    pub account_id: String,
    pub process_profile_id: String,
    pub process_profile_rev: Option<String>,
    pub credential_selector: Option<CredentialRouteSelector>,
    pub executable: Option<RouteExecutableIdentity>,
    #[serde(default, skip_serializing_if = "ProcessRestrictions::is_empty")]
    pub restrictions: ProcessRestrictions,
}

/// The single process-profile revision for Task qualification and Agent route
/// binding. It covers exactly the process inputs: the executable, the
/// environment allowlist and literals, the native route identity and binding,
/// the setup steps, and the verified Codex cyber access program when the
/// profile sets one. Identity already pinned beside the revision (harness,
/// model, account, executable, restrictions, credential selector) and
/// freeze-evolved metadata (observed versions, resolved defaults, bindings,
/// launch selections) stay out, so the revision is stable from the raw
/// profile through the frozen launch snapshot to an executable refresh.
/// Qualification binds launch policy, while capacity is checked separately at admission.
pub fn process_profile_revision(
    snapshot: &serde_json::Value,
    previous: Option<&str>,
) -> Result<String> {
    let narrow_inputs = serde_json::Value::Array(
        [
            "cmd",
            "pass_env",
            "literal_env",
            "native_route_identity",
            "route_binding",
            "setup",
        ]
        .into_iter()
        .map(|field| {
            snapshot
                .get(field)
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        })
        .collect(),
    );
    let narrow = process_inputs_digest(&narrow_inputs)?;
    // Profiles without a cyber program keep their previous revision bytes:
    // the program binds only when set, so `Qualified` still means the
    // current program was verified.
    let revision = match snapshot
        .get("cyber_access_program")
        .filter(|program| !program.is_null())
    {
        None => narrow.clone(),
        Some(program) => {
            let mut inputs = narrow_inputs.as_array().cloned().unwrap_or_default();
            inputs.push(program.clone());
            process_inputs_digest(&serde_json::Value::Array(inputs))?
        }
    };
    let Some(previous) = previous else {
        return Ok(revision);
    };
    if previous == revision || previous == narrow {
        return Ok(previous.to_owned());
    }
    // Pin an existing revision while the snapshot still matches what issued
    // it: either broad Task digest (with or without the retired
    // `capacity_scopes`). Never issue a legacy digest on a fresh revision or
    // trust it after drift.
    let mut identity = snapshot.clone();
    if let Some(fields) = identity.as_object_mut() {
        fields.remove("capacity_scopes");
    }
    if previous == qualification_metadata_digest(&identity)? {
        return Ok(previous.to_owned());
    }
    if previous == qualification_metadata_digest(snapshot)? {
        return Ok(previous.to_owned());
    }
    Ok(revision)
}

/// Digest over the process inputs. The double SHA-256 preserves previously
/// issued Agent revisions byte for byte.
fn process_inputs_digest(value: &serde_json::Value) -> Result<String> {
    let digest = crate::canonical_json_sha256(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "qualification metadata could not be encoded",
        )
    })?;
    Ok(super::inference::sha256_hex(&digest))
}

pub fn qualification_metadata_digest(value: &serde_json::Value) -> Result<String> {
    use std::fmt::Write as _;
    let digest = crate::canonical_json_sha256(value).map_err(|_| {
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

impl RouteQualificationTarget {
    pub fn matches_route(&self, route: &RouteDefinition) -> bool {
        self.route_id == route.id
            && self.harness == route.harness
            && self.model == route.model
            && self.account_id == route.account
            && self.process_profile_id == route.qualification_profile()
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteExecutableIdentity {
    pub path: String,
    pub size: u64,
    pub modified: (u64, u32),
    /// Linux device, inode and status-change time (seconds, nanoseconds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linux_file_revision: Option<(u64, u64, i64, i64)>,
    /// SHA-256 of the executable accepted by an Owner qualification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

impl RouteExecutableIdentity {
    pub fn file_revision_matches(&self, current: &Self) -> bool {
        self.path == current.path
            && self.size == current.size
            && self.modified == current.modified
            && self.linux_file_revision == current.linux_file_revision
    }
}

/// Platform capabilities explicitly required by the Owner's launch profile.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(default, deny_unknown_fields)]
pub struct ProcessRestrictions {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub require_os_isolation: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub require_network_isolation: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub require_detached_custody: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub require_shell_credential_protection: bool,
}

impl ProcessRestrictions {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Nonsecret inputs to the existing qualified harness process profile.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessProcessProfile {
    /// Owner-approved environment additions to the platform's base allowlist.
    pub pass_env: Vec<String>,
    /// Selected environment lookups, never their resolved values.
    pub secret_refs: Vec<String>,
}

/// Operations declared by the adapter. A version probe does not exercise them.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessLaunchCapabilities {
    pub launch: bool,
    pub resume: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRouteSelector {
    /// Digest of route metadata, such as the native home or external provider
    /// and admitted environment-variable name. It contains no credential value.
    pub identity: String,
    pub applicable: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteQualificationBinding {
    pub target: RouteQualificationTarget,
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_hook_config: Option<[u8; 32]>,
}

impl RouteQualificationBinding {
    pub fn accepted_route(&self, routes_rev: i64) -> Option<crate::AcceptedRouteBinding> {
        Some(crate::AcceptedRouteBinding {
            route_id: self.target.route_id.clone(),
            routes_rev,
            harness: self.target.harness.clone(),
            verified_version: self.version.clone()?,
            model: self.target.model.clone(),
            account_id: self.target.account_id.clone(),
            process_profile_id: self.target.process_profile_id.clone(),
            process_profile_rev: self.target.process_profile_rev.clone()?,
        })
    }

    pub fn task_hook_surface(&self) -> Option<TaskHookSurface> {
        let version = self.version.as_deref()?;
        super::HarnessCapabilities::of(&self.target.harness)
            .task_hook_surfaces
            .iter()
            .find_map(|(candidate, surface)| (*candidate == version).then_some(*surface))
    }
}

/// A tagged adapter surface eligible for a live configuration readback.
/// The version probe alone does not qualify any callback.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskHookSurface {
    CodexAppServer0172,
    CodexAppServer0173,
    CodexAppServer0174,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteQualification {
    pub binding: RouteQualificationBinding,
    pub checked_at_ms: i64,
    pub refusal: Option<RouteQualificationRefusal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_profile: Option<HarnessProcessProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_capabilities: Option<HarnessLaunchCapabilities>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_hook_surface: Option<TaskHookSurface>,
}

impl RouteQualification {
    pub fn status_for(&self, binding: &RouteQualificationBinding) -> RouteQualificationStatus {
        if &self.binding != binding {
            RouteQualificationStatus::Stale
        } else if self.refusal.is_some() {
            RouteQualificationStatus::Refused
        } else {
            RouteQualificationStatus::Qualified
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteQualificationRefusal {
    NoStageTwoMinimum,
    ProcessProfileUnavailable,
    ExecutableMissing,
    VersionUnavailable,
    ExecutableIdentityUnverified,
    VersionBelowMinimum { minimum: String },
    CapabilityMissing { capability: TaskRouteCapability },
    TaskRouteProbeUnverified,
    CyberAccessProgramUnverified { program: crate::CyberAccessProgram },
    OsIsolationUnverified,
    NetworkIsolationUnverified,
    DetachedCustodyUnverified,
    ClaudeShellProtectionNativeWindows,
    ShellCredentialProtectionUnsupported,
    ShellCredentialProtectionUnverified,
    ShellCredentialProtectionVersionUnverified,
    CredentialRouteNotApplicable,
}

impl RouteQualificationRefusal {
    pub fn description(&self) -> String {
        match self {
            Self::NoStageTwoMinimum => "the harness has no stage 2 minimum version".into(),
            Self::ProcessProfileUnavailable => "the selected process profile is unavailable".into(),
            Self::ExecutableMissing => "the selected executable is missing or unusable".into(),
            Self::VersionUnavailable => "the executable version could not be verified".into(),
            Self::ExecutableIdentityUnverified => {
                "the executable could not be verified against the current vendor release".into()
            }
            Self::VersionBelowMinimum { minimum } => {
                format!("the executable requires version {minimum} or later")
            }
            Self::CapabilityMissing { capability } => {
                format!("the adapter lacks {}", capability.description())
            }
            Self::TaskRouteProbeUnverified => {
                "the selected harness task capabilities could not be verified".into()
            }
            Self::CyberAccessProgramUnverified { program } => {
                format!("Codex model/list did not verify cyber access program {program} for the selected model")
            }
            Self::OsIsolationUnverified => "the requested OS isolation is unverified".into(),
            Self::NetworkIsolationUnverified => {
                "the requested network isolation is unverified".into()
            }
            Self::DetachedCustodyUnverified => {
                "the requested detached process custody is unverified".into()
            }
            Self::ClaudeShellProtectionNativeWindows => {
                "Claude Code has no native Windows shell sandbox. Select a qualified Claude Code Linux route".into()
            }
            Self::ShellCredentialProtectionUnsupported => {
                "the requested shell credential protection is unsupported on this harness and OS. Select a qualified Claude Code Linux route".into()
            }
            Self::ShellCredentialProtectionUnverified => {
                "Claude shell credential protection could not be verified. Check bubblewrap, socat and Linux namespace permissions, then retry".into()
            }
            Self::ShellCredentialProtectionVersionUnverified => {
                "the selected Claude Code version has no shell credential protection qualification. Select the qualified 2.1.335 executable".into()
            }
            Self::CredentialRouteNotApplicable => {
                "the selected credential route is not applicable".into()
            }
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskRouteCapability {
    StartWithExplicitEnvironment,
    StructuredTurnCompletion,
    Stop,
    ReadSessionById,
    ResumeSessionById,
}

impl TaskRouteCapability {
    pub const REQUIRED: [Self; 5] = [
        Self::StartWithExplicitEnvironment,
        Self::StructuredTurnCompletion,
        Self::Stop,
        Self::ReadSessionById,
        Self::ResumeSessionById,
    ];

    fn description(self) -> &'static str {
        match self {
            Self::StartWithExplicitEnvironment => "start with an explicit environment",
            Self::StructuredTurnCompletion => "structured turn completion",
            Self::Stop => "stop",
            Self::ReadSessionById => "session readback by id",
            Self::ResumeSessionById => "same-session resume by id",
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowGetRequest {}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowGetResponse {
    pub workflow_rev: i64,
    pub definition: Option<WorkflowDefinition>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowEditRequest {
    pub id: String,
    pub expected_rev: i64,
    pub definition: WorkflowDefinition,
}

pub type WorkflowEditResponse = WorkflowGetResponse;

/// Accepted owner-authored schedules and event subscriptions.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersDefinition {
    #[serde(default, rename = "trigger")]
    pub triggers: Vec<TriggerDefinition>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerDefinition {
    pub id: String,
    #[serde(default = "trigger_enabled")]
    pub enabled: bool,
    #[serde(default = "default_workflow")]
    pub workflow: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<TriggerCron>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_event: Option<TriggerOnEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<TriggerFolderSource>,
    pub action: TriggerAction,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerFolderSource {
    pub key: String,
    pub path: String,
}

fn trigger_enabled() -> bool {
    true
}
fn default_workflow() -> String {
    "default".to_owned()
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerCron {
    pub expression: String,
    pub timezone: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerOnEvent {
    pub kind: String,
    #[serde(default)]
    pub filter: BTreeMap<String, serde_json::Value>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TriggerAction {
    Task {
        definition: Box<super::TaskDefinition>,
    },
    Message {
        to: String,
        text: String,
    },
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersGetRequest {}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersGetResponse {
    pub triggers_rev: i64,
    pub definition: Option<TriggersDefinition>,
    #[serde(default)]
    pub checkpoints: Vec<TriggerCheckpointView>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerCheckpointView {
    pub trigger_id: String,
    pub revision: i64,
    pub cursor: i64,
    pub pending: Option<TriggerFiringView>,
    pub disabled_reason: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerFiringView {
    pub id: String,
    pub revision: i64,
    pub cursor: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersEditRequest {
    pub id: String,
    pub expected_rev: i64,
    pub definition: TriggersDefinition,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersEditResponse {
    pub triggers_rev: i64,
    pub definition: TriggersDefinition,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerFolderIntakeRequest {
    pub id: String,
    pub trigger_id: String,
    pub expected_rev: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutesDefinition {
    #[serde(default)]
    pub account: BTreeMap<String, AccountDefinition>,
    #[serde(default)]
    pub route: Vec<RouteDefinition>,
    #[serde(default)]
    pub legacy_account: Vec<LegacyAccountMapping>,
    #[serde(default)]
    pub probe: Option<ProbeDefinition>,
}

/// Encode one accepted definition as TOML from the same serde schema that
/// `from_toml` reads, so there is no second schema. TOML has no null value,
/// so null fields are omitted; `from_toml` reads the output back unchanged.
fn definition_to_toml(definition: &impl Serialize) -> Result<String> {
    let mut value = serde_json::to_value(definition)
        .map_err(|_| Error::new(ErrorCode::Invalid, "definition could not be encoded"))?;
    strip_json_nulls(&mut value);
    let document = toml::Value::try_from(value).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "definition could not be encoded as TOML",
        )
    })?;
    toml::to_string(&document).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "definition could not be encoded as TOML",
        )
    })
}

fn strip_json_nulls(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(fields) => {
            fields.retain(|_, field| !field.is_null());
            for field in fields.values_mut() {
                strip_json_nulls(field);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                strip_json_nulls(item);
            }
        }
        _ => {}
    }
}

impl RoutesDefinition {
    pub fn from_toml(source: &str) -> Result<Self> {
        let definition: Self = toml::from_str(source)
            .map_err(|_| Error::new(ErrorCode::Invalid, "routes.toml is invalid"))?;
        definition.validate()?;
        Ok(definition)
    }

    pub fn to_toml(&self) -> Result<String> {
        definition_to_toml(self)
    }

    pub fn validate(&self) -> Result<()> {
        if self.account.is_empty() || self.account.len() > MAX_ROUTING_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routes must define bounded accounts",
            ));
        }
        if self.route.is_empty() || self.route.len() > MAX_ROUTING_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routes must define a bounded set of routes",
            ));
        }
        if self.legacy_account.len() > MAX_ROUTING_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "too many legacy account mappings",
            ));
        }
        for (id, account) in &self.account {
            require_id(id, "account id")?;
            account.validate()?;
        }
        let mut ids = BTreeSet::new();
        let mut legacy_profiles = BTreeSet::new();
        for route in &self.route {
            route.validate(&self.account, &mut ids)?;
            if let Some(profile) = &route.legacy_profile
                && !legacy_profiles.insert((&route.harness, profile, &route.account))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "duplicate legacy profile route",
                ));
            }
            for fallback in &route.fallback {
                if !ids.contains(fallback)
                    && !self.route.iter().any(|candidate| candidate.id == *fallback)
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "fallback references an unknown route",
                    ));
                }
            }
        }
        for mapping in &self.legacy_account {
            mapping.validate(&self.account)?;
        }
        let mut mappings = BTreeSet::new();
        for mapping in &self.legacy_account {
            if !mappings.insert((&mapping.harness, &mapping.legacy_account)) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "legacy account mappings must be unique",
                ));
            }
        }
        let fallback = self
            .route
            .iter()
            .map(|route| {
                (
                    route.id.as_str(),
                    route
                        .fallback
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        fn visit<'a>(
            node: &'a str,
            graph: &BTreeMap<&'a str, Vec<&'a str>>,
            active: &mut BTreeSet<&'a str>,
            done: &mut BTreeSet<&'a str>,
        ) -> bool {
            if active.contains(node) {
                return true;
            }
            if !done.insert(node) {
                return false;
            }
            active.insert(node);
            let cycle = graph
                .get(node)
                .is_some_and(|edges| edges.iter().any(|next| visit(next, graph, active, done)));
            active.remove(node);
            cycle
        }
        let mut active = BTreeSet::new();
        let mut done = BTreeSet::new();
        if fallback
            .keys()
            .any(|node| visit(node, &fallback, &mut active, &mut done))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "route fallback contains a cycle",
            ));
        }
        if let Some(probe) = &self.probe {
            probe.validate()?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountDefinition {
    pub max_live: u64,
    #[serde(default)]
    pub reserve: u64,
}

impl AccountDefinition {
    fn validate(&self) -> Result<()> {
        if self.max_live > i64::MAX as u64 || self.reserve > self.max_live {
            return Err(Error::new(
                ErrorCode::Invalid,
                "account max_live must be bounded, and reserve must not exceed max_live",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteDefinition {
    pub id: String,
    pub harness: String,
    pub model: String,
    pub family: String,
    pub account: String,
    pub priority: i64,
    #[serde(default)]
    pub fallback: Vec<String>,
    pub price: serde_json::Value,
    /// Retained Agent route metadata. Task qualification reads the measured
    /// version from the Store qualification binding.
    pub verified_version: String,
    /// A migrated profile retains its native model selection until the Owner
    /// replaces this route with a concrete definition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_profile: Option<String>,
}

impl RouteDefinition {
    pub fn qualification_profile(&self) -> &str {
        self.legacy_profile.as_deref().unwrap_or(&self.id)
    }

    /// A Task needs a concrete model and a named qualifying ProcessProfile.
    pub fn has_task_model(&self) -> bool {
        self.legacy_profile.is_none()
            && self.model != NATIVE_DEFAULT_ROUTE_MODEL
            && !is_scoped_profile_route_id(&self.id)
    }

    fn validate(
        &self,
        accounts: &BTreeMap<String, AccountDefinition>,
        ids: &mut BTreeSet<String>,
    ) -> Result<()> {
        require_id(&self.id, "route id")?;
        if !ids.insert(self.id.clone()) {
            return Err(Error::new(ErrorCode::Invalid, "route ids must be unique"));
        }
        require_text(&self.harness, "route harness")?;
        if !super::is_supported_harness(&self.harness) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "route harness is unsupported",
            ));
        }
        require_text(&self.model, "route model")?;
        require_text(&self.family, "route family")?;
        require_id(&self.account, "route account")?;
        if !accounts.contains_key(&self.account) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "route references an unknown account",
            ));
        }
        if self.priority < 0 || self.fallback.len() > MAX_DEFINITION_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "route priority or fallback is invalid",
            ));
        }
        for fallback in &self.fallback {
            require_id(fallback, "fallback route id")?;
            if fallback == &self.id {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "route cannot fall back to itself",
                ));
            }
        }
        require_text(&self.verified_version, "verified_version")?;
        if let Some(profile) = &self.legacy_profile {
            require_id(profile, "legacy profile")?;
            if self.verified_version != UNVERIFIED_ROUTE_VERSION {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "a legacy profile route cannot declare a verified version",
                ));
            }
        }
        validate_price(&self.price)
    }
}

pub const UNVERIFIED_ROUTE_VERSION: &str = "unverified";
pub const NATIVE_DEFAULT_ROUTE_MODEL: &str = "native-default";

pub fn default_legacy_account_id(harness: &str, account: &str) -> String {
    let digest = super::inference::sha256_hex(format!("{harness}\0{account}").as_bytes());
    format!("legacy-{digest}")
}

pub fn default_legacy_profile_account_id(harness: &str, profile: &str) -> String {
    let digest = super::inference::sha256_hex(format!("{harness}\0{profile}").as_bytes());
    format!("profile-{digest}")
}

pub fn seeded_profile_route_id(harness: &str, profile: &str, account: &str, model: &str) -> String {
    let digest = super::inference::sha256_hex(
        format!("{harness}\0{profile}\0{account}\0{model}").as_bytes(),
    );
    format!("profile-route-{digest}")
}

pub fn is_scoped_profile_route_id(id: &str) -> bool {
    id.strip_prefix("profile-route-")
        .is_some_and(|digest| crate::is_lowercase_hex(digest, 64))
}

impl RoutesDefinition {
    /// Seed a profile and its historical capacity principal, using only
    /// nonsecret fields. Retained routes stay available under their original IDs.
    /// A native-default profile still needs its legacy binding so an older
    /// daemon can dispatch an omitted model after rollback.
    pub fn seed_profile_route(
        &mut self,
        profile: &str,
        harness: &str,
        model: Option<&str>,
        legacy_account: Option<&str>,
        max_live: Option<u64>,
    ) {
        let account = if let Some(name) = legacy_account {
            if let Some(mapping) = self
                .legacy_account
                .iter()
                .find(|mapping| mapping.harness == harness && mapping.legacy_account == name)
            {
                mapping.account.clone()
            } else {
                let id = default_legacy_account_id(harness, name);
                self.legacy_account.push(LegacyAccountMapping {
                    harness: harness.to_owned(),
                    legacy_account: name.to_owned(),
                    account: id.clone(),
                });
                id
            }
        } else {
            default_legacy_profile_account_id(harness, profile)
        };
        self.account
            .entry(account.clone())
            .or_insert(AccountDefinition {
                max_live: max_live.unwrap_or(i64::MAX as u64),
                reserve: 0,
            });
        let family = model
            .and_then(super::model_family)
            .unwrap_or_else(|| harness.to_owned());
        let native_default = model.is_none();
        let model = model.unwrap_or(NATIVE_DEFAULT_ROUTE_MODEL);
        let scoped = seeded_profile_route_id(harness, profile, &account, model);
        if self.route.iter().any(|route| {
            let same_account = route.harness == harness && route.account == account;
            if native_default {
                return same_account && route.legacy_profile.as_deref() == Some(profile);
            }
            route.id == scoped
                || same_account
                    && route.model == model
                    && (route.id == profile || route.legacy_profile.as_deref() == Some(profile))
        }) {
            return;
        }
        let id = if native_default {
            let digest =
                super::inference::sha256_hex(format!("{harness}\0{profile}\0{account}").as_bytes());
            format!("legacy-route-{digest}")
        } else if valid_id(profile)
            && self.route.iter().all(|route| {
                route.id != profile && route.legacy_profile.as_deref() != Some(profile)
            })
        {
            profile.to_owned()
        } else {
            scoped
        };
        self.route.push(RouteDefinition {
            id,
            harness: harness.to_owned(),
            model: model.to_owned(),
            family,
            account,
            priority: i64::from(native_default),
            fallback: Vec::new(),
            price: serde_json::Value::String("unknown".into()),
            verified_version: UNVERIFIED_ROUTE_VERSION.into(),
            legacy_profile: native_default.then(|| profile.to_owned()),
        });
    }

    /// A fresh publication can carry or remove legacy bindings from its
    /// predecessor. It cannot introduce or change one.
    pub fn require_retained_profile_routes(&self, previous: Option<&Self>) -> Result<()> {
        let retained = |route: &RouteDefinition| {
            previous.is_some_and(|previous| previous.route.contains(route))
        };
        if self
            .route
            .iter()
            .any(|route| route.legacy_profile.is_some() && !retained(route))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "new or changed routes require an explicit model and account without legacy_profile",
            ));
        }
        Ok(())
    }
}

fn validate_price(value: &serde_json::Value) -> Result<()> {
    match value {
        serde_json::Value::String(value) if value == "unknown" => Ok(()),
        serde_json::Value::Array(values) if values.len() == 2 => {
            if values.iter().all(|value| {
                value
                    .as_f64()
                    .is_some_and(|number| number.is_finite() && number >= 0.0)
            }) {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Invalid,
                    "route price values must be finite and nonnegative",
                ))
            }
        }
        _ => Err(Error::new(
            ErrorCode::Invalid,
            "route price must be unknown or [input, output]",
        )),
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeDefinition {
    #[serde(default = "default_probe_min")]
    pub probe_min: u64,
    #[serde(default = "default_probe_max")]
    pub probe_max_min: u64,
    #[serde(default = "default_breaker_turns")]
    pub breaker_turns: u64,
}
fn default_probe_min() -> u64 {
    15
}
fn default_probe_max() -> u64 {
    120
}
fn default_breaker_turns() -> u64 {
    3
}
impl ProbeDefinition {
    fn validate(&self) -> Result<()> {
        if self.probe_min == 0 || self.probe_max_min < self.probe_min || self.breaker_turns == 0 {
            Err(Error::new(ErrorCode::Invalid, "probe bounds are invalid"))
        } else {
            Ok(())
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyAccountMapping {
    pub harness: String,
    pub legacy_account: String,
    pub account: String,
}

impl LegacyAccountMapping {
    fn validate(&self, accounts: &BTreeMap<String, AccountDefinition>) -> Result<()> {
        require_text(&self.harness, "legacy harness")?;
        require_id(&self.legacy_account, "legacy account")?;
        require_id(&self.account, "mapped account")?;
        if !accounts.contains_key(&self.account) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "legacy mapping references an unknown account",
            ));
        }
        Ok(())
    }
}

// Accept the retired key when reading retained definitions or an older file.
pub(super) fn ignore_retired_field<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<(), D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| ())
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowDefinition {
    #[serde(default)]
    pub checks: BTreeMap<String, CheckDefinition>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub external_ci: BTreeMap<String, BTreeMap<String, ExternalCiCheck>>,
    #[serde(default)]
    pub review: ReviewDefinition,
    #[serde(default)]
    pub plan: PlanDefinition,
    #[serde(default)]
    pub merge: MergeDefinition,
    #[serde(default)]
    pub gate: GateDefinition,
    #[serde(default)]
    pub limits: LimitsDefinition,
    #[serde(
        default,
        skip_serializing,
        rename = "budget",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_budget: (),
}

impl WorkflowDefinition {
    pub fn from_toml(source: &str) -> Result<Self> {
        let definition: Self = toml::from_str(source)
            .map_err(|_| Error::new(ErrorCode::Invalid, "workflow.toml is invalid"))?;
        definition.validate()?;
        Ok(definition)
    }

    pub fn to_toml(&self) -> Result<String> {
        definition_to_toml(self)
    }

    pub fn validate(&self) -> Result<()> {
        if self.checks.len() > MAX_DEFINITION_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workflow has too many checks",
            ));
        }
        for (name, check) in &self.checks {
            require_id(name, "check id")?;
            check.validate()?;
        }
        let mut external_ci_requirements = 0usize;
        if self.external_ci.len() > MAX_DEFINITION_ENTRIES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workflow has too many external CI projects",
            ));
        }
        for (project, checks) in &self.external_ci {
            require_id(project, "external CI project id")?;
            external_ci_requirements = external_ci_requirements
                .checked_add(checks.len())
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "too many external CI requirements")
                })?;
            if external_ci_requirements > MAX_DEFINITION_ENTRIES {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "workflow has too many external CI requirements",
                ));
            }
            for (check_id, check) in checks {
                require_id(check_id, "external CI check id")?;
                check.validate()?;
            }
        }
        self.review.validate()?;
        self.plan.validate()?;
        self.merge.validate()?;
        self.gate.validate()?;
        self.limits.validate()
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckDefinition {
    pub run: String,
    pub gate: String,
    pub artifact: String,
    #[serde(default)]
    pub exclusive: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<CheckEvidence>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckEvidence {
    CargoTests,
}

impl CheckDefinition {
    fn validate(&self) -> Result<()> {
        require_text(&self.run, "check run")?;
        if !matches!(
            self.gate.as_str(),
            "claim"
                | "replace_executor"
                | "accept_review"
                | "merge"
                | "cleanup"
                | "analysis_verdict"
                | "dependency"
        ) || self.artifact != "subject.commit"
            || self.run.trim().is_empty()
            || self.run.contains(['{', '}'])
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workflow check requires a supported gate, subject.commit, and a complete command",
            ));
        }
        if let Some(resource) = &self.exclusive {
            require_id(resource, "check exclusive resource")?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCiKind {
    CheckRun,
    CommitStatus,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCiCheck {
    pub kind: ExternalCiKind,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_id: Option<u64>,
}

impl ExternalCiCheck {
    fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty()
            || self.name.len() > 255
            || self.name.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "external CI check name must be nonblank, bounded, and contain no controls",
            ));
        }
        if self
            .producer_id
            .is_some_and(|producer| producer == 0 || producer > i64::MAX as u64)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "external CI producer id must be positive and fit in i64",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewDefinition {
    pub enabled: bool,
    pub independence: String,
}
impl Default for ReviewDefinition {
    fn default() -> Self {
        Self {
            enabled: true,
            independence: "prefer".into(),
        }
    }
}
impl ReviewDefinition {
    fn validate(&self) -> Result<()> {
        if matches!(self.independence.as_str(), "prefer" | "require") {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::Invalid,
                "review independence is invalid",
            ))
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanDefinition {
    pub manager: String,
}
impl Default for PlanDefinition {
    fn default() -> Self {
        Self {
            manager: "auto".into(),
        }
    }
}
impl PlanDefinition {
    fn validate(&self) -> Result<()> {
        if matches!(self.manager.as_str(), "auto" | "owner") {
            Ok(())
        } else {
            Err(Error::new(ErrorCode::Invalid, "plan manager is invalid"))
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MergeDefinition {
    pub mode: String,
}
impl Default for MergeDefinition {
    fn default() -> Self {
        Self {
            mode: "squash".into(),
        }
    }
}
impl MergeDefinition {
    fn validate(&self) -> Result<()> {
        if self.mode == "squash" {
            Ok(())
        } else {
            Err(Error::new(ErrorCode::Invalid, "merge mode is invalid"))
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateDefinition {
    #[serde(default = "auto")]
    pub claim: String,
    #[serde(default = "auto")]
    pub replace_executor: String,
    #[serde(default = "auto")]
    pub accept_review: String,
    #[serde(default = "auto")]
    pub merge: String,
    #[serde(default = "auto")]
    pub cleanup: String,
    #[serde(
        default,
        skip_serializing,
        rename = "deploy",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_deploy: (),
    #[serde(default = "auto")]
    pub analysis_verdict: String,
    #[serde(default = "auto")]
    pub dependency: String,
    #[serde(
        default,
        skip_serializing,
        rename = "budget_extend",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_budget_extend: (),
}
fn auto() -> String {
    "auto".into()
}
impl Default for GateDefinition {
    fn default() -> Self {
        Self {
            claim: auto(),
            replace_executor: auto(),
            accept_review: auto(),
            merge: auto(),
            cleanup: auto(),
            legacy_deploy: (),
            analysis_verdict: auto(),
            dependency: auto(),
            legacy_budget_extend: (),
        }
    }
}
impl GateDefinition {
    fn validate(&self) -> Result<()> {
        for value in [
            &self.claim,
            &self.replace_executor,
            &self.accept_review,
            &self.merge,
            &self.cleanup,
            &self.analysis_verdict,
            &self.dependency,
        ] {
            if !matches!(value.as_str(), "auto" | "owner") {
                return Err(Error::new(ErrorCode::Invalid, "gate must be auto or owner"));
            }
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsDefinition {
    #[serde(default = "default_daemon_lost")]
    pub daemon_lost_min: u64,
    #[serde(default = "default_check_output")]
    pub check_output_max_mib: u64,
    /// Removed wall-clock TTLs, retained only so stored workflow
    /// definitions that still carry the keys keep decoding under
    /// `deny_unknown_fields`. Never read, never written: checks, claims,
    /// integrations and reviews end on process exit or lost progress,
    /// never on a fixed clock.
    #[serde(
        default,
        skip_serializing,
        rename = "held_ttl_min",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_held_ttl_min: (),
    #[serde(
        default,
        skip_serializing,
        rename = "claim_ttl_min",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_claim_ttl_min: (),
    #[serde(
        default,
        skip_serializing,
        rename = "check_ttl_min",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_check_ttl_min: (),
    #[serde(
        default,
        skip_serializing,
        rename = "review_ttl_min",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_review_ttl_min: (),
    #[serde(
        default,
        skip_serializing,
        rename = "integrate_ttl_min",
        deserialize_with = "ignore_retired_field"
    )]
    #[schemars(skip)]
    #[doc(hidden)]
    pub legacy_integrate_ttl_min: (),
    #[serde(default = "default_disk_reserve")]
    pub disk_reserve_mb: u64,
}
fn default_daemon_lost() -> u64 {
    10
}
fn default_check_output() -> u64 {
    64
}
fn default_disk_reserve() -> u64 {
    256
}
impl Default for LimitsDefinition {
    fn default() -> Self {
        Self {
            daemon_lost_min: default_daemon_lost(),
            check_output_max_mib: default_check_output(),
            legacy_held_ttl_min: (),
            legacy_claim_ttl_min: (),
            legacy_check_ttl_min: (),
            legacy_review_ttl_min: (),
            legacy_integrate_ttl_min: (),
            disk_reserve_mb: default_disk_reserve(),
        }
    }
}
impl LimitsDefinition {
    fn validate(&self) -> Result<()> {
        if !(1..=i64::MAX as u64 / 60_000).contains(&self.daemon_lost_min)
            || [self.check_output_max_mib, self.disk_reserve_mb]
                .iter()
                .any(|value| !(1..=i64::MAX as u64 / (1024 * 1024)).contains(value))
        {
            Err(Error::new(
                ErrorCode::Invalid,
                "workflow limits must be positive and fit runtime units",
            ))
        } else {
            Ok(())
        }
    }
}

impl RoutesGetRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
    pub fn validate_response(&self, r: &RoutesGetResponse) -> Result<()> {
        if r.routes_rev < 0 || (r.routes_rev == 0) != r.definition.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routes revision does not match definition presence",
            ));
        }
        if let Some(d) = &r.definition {
            d.validate()?;
        }
        Ok(())
    }
}
impl RoutesEditRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_ulid(&self.id)?;
        if self.expected_rev < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "expected revision is negative",
            ));
        }
        self.definition.validate()
    }
    pub fn validate_response(&self, r: &RoutesEditResponse) -> Result<()> {
        RoutesGetRequest {}.validate_response(r)?;
        if self.expected_rev.checked_add(1) != Some(r.routes_rev)
            || r.definition.as_ref() != Some(&self.definition)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routes edit receipt differs from the submitted revision",
            ));
        }
        Ok(())
    }
}
impl WorkflowGetRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
    pub fn validate_response(&self, r: &WorkflowGetResponse) -> Result<()> {
        if r.workflow_rev < 0 || (r.workflow_rev == 0) != r.definition.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workflow revision does not match definition presence",
            ));
        }
        if let Some(d) = &r.definition {
            d.validate()?;
        }
        Ok(())
    }
}
impl WorkflowEditRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_ulid(&self.id)?;
        if self.expected_rev < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "expected revision is negative",
            ));
        }
        self.definition.validate()
    }
    pub fn validate_response(&self, r: &WorkflowEditResponse) -> Result<()> {
        WorkflowGetRequest {}.validate_response(r)?;
        if self.expected_rev.checked_add(1) != Some(r.workflow_rev)
            || r.definition.as_ref() != Some(&self.definition)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workflow edit receipt differs from the submitted revision",
            ));
        }
        Ok(())
    }
}

impl TriggersDefinition {
    pub fn from_toml(
        source: &str,
        mut read_template: impl FnMut(&str) -> Result<super::TaskDefinition>,
    ) -> Result<Self> {
        if source.len() > MAX_TASK_DEFINITION_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "trigger definition exceeds the byte limit",
            ));
        }
        let invalid_toml = |_| Error::new(ErrorCode::Invalid, "triggers.toml is invalid");
        let mut document: toml::Value = toml::from_str(source).map_err(invalid_toml)?;
        if let Some(triggers) = document
            .get_mut("trigger")
            .and_then(toml::Value::as_array_mut)
        {
            if triggers.len() > MAX_TRIGGERS {
                return Err(Error::new(ErrorCode::Invalid, "too many triggers"));
            }
            for trigger in triggers {
                let Some(action) = trigger
                    .get_mut("action")
                    .and_then(toml::Value::as_table_mut)
                else {
                    continue;
                };
                if action.get("kind").and_then(toml::Value::as_str) != Some("task") {
                    continue;
                }
                if let Some(template) = action.remove("template") {
                    let path = template
                        .as_str()
                        .filter(|path| !path.trim().is_empty())
                        .ok_or_else(|| {
                            Error::invalid_field("action.template", "nonblank Task definition path")
                        })?;
                    if action.contains_key("definition") {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "task action accepts one of template or definition",
                        ));
                    }
                    let definition = read_template(path)?;
                    definition.validate()?;
                    let frozen = toml::Value::try_from(definition).map_err(|_| {
                        Error::new(ErrorCode::Invalid, "trigger template could not be encoded")
                    })?;
                    action.insert("definition".into(), frozen);
                }
            }
        }
        let definition: Self = document.try_into().map_err(invalid_toml)?;
        definition.validate()?;
        Ok(definition)
    }

    pub fn to_toml(&self) -> Result<String> {
        definition_to_toml(self)
    }

    pub fn validate(&self) -> Result<()> {
        if self.triggers.len() > MAX_TRIGGERS {
            return Err(Error::new(ErrorCode::Invalid, "too many triggers"));
        }
        let mut ids = BTreeSet::new();
        let mut folder_keys = BTreeSet::new();
        for trigger in &self.triggers {
            require_id(&trigger.id, "trigger id")?;
            if !ids.insert(&trigger.id) {
                return Err(Error::new(ErrorCode::Invalid, "duplicate trigger id"));
            }
            if trigger.workflow != "default" {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "only the default workflow is supported",
                ));
            }
            if trigger.cron.is_some() == trigger.on_event.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "trigger requires exactly one of cron or on_event",
                ));
            }
            if let Some(folder) = &trigger.folder {
                if !folder_keys.insert(&folder.key)
                    || folder.key.is_empty()
                    || folder.key.len() > 128
                    || !folder
                        .key
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
                    || folder.path.len() > 4096
                    || folder.path.chars().any(char::is_control)
                    || !std::path::Path::new(&folder.path).is_absolute()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "invalid folder trigger source",
                    ));
                }
                if trigger.cron.is_none()
                    || !matches!(&trigger.action, TriggerAction::Task { definition }
                        if definition.kind == super::TaskKind::Change
                            && definition.mode == super::TaskMode::Direct
                            && !definition.checks.is_empty())
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "folder source requires a cron trigger with a direct change Task and checks",
                    ));
                }
            }
            if let Some(cron) = &trigger.cron
                && (cron.expression.trim().is_empty()
                    || cron.expression.len() > 256
                    || cron.expression.contains('\0')
                    || cron.timezone.trim().is_empty()
                    || cron.timezone.len() > 128
                    || cron.timezone.contains('\0'))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "trigger cron fields are invalid or overlong",
                ));
            }
            if let Some(event) = &trigger.on_event {
                if event.kind.trim().is_empty()
                    || event.kind.len() > 128
                    || event.kind.contains('\0')
                    || event.filter.len() > 64
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "trigger event filter is invalid or overlong",
                    ));
                }
                for (key, value) in &event.filter {
                    let allowed = matches!(
                        key.as_str(),
                        "source"
                            | "agent"
                            | "generation"
                            | "subject.project"
                            | "subject.harness"
                            | "subject.profile"
                            | "subject.state"
                            | "subject.workspace"
                            | "cause.command_id"
                            | "cause.rule"
                            | "cause.depth"
                    ) || key.strip_prefix("data.").is_some_and(|name| {
                        name.split('.')
                            .all(|part| !part.is_empty() && part.chars().all(|c| !c.is_control()))
                    });
                    if !allowed
                        || key.len() > 256
                        || !(value.is_string() || value.is_number() || value.is_boolean())
                        || serde_json::to_vec(value)
                            .map_or(true, |bytes| bytes.len() > MAX_TEXT_BYTES)
                    {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "trigger filter must use bounded equality keys and scalar values",
                        ));
                    }
                }
            }
            match &trigger.action {
                TriggerAction::Task { definition } => definition.validate()?,
                TriggerAction::Message { to, text } => {
                    require_text(to, "trigger message recipient")?;
                    require_text(text, "trigger message text")?;
                    crate::parse_agent_id(to)?;
                    super::coordination::validate_mail_text(text)?;
                }
            }
        }
        let encoded = serde_json::to_vec(self)
            .map_err(|_| Error::new(ErrorCode::Internal, "trigger definition encoding failed"))?;
        if encoded.len() > MAX_TASK_DEFINITION_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "trigger definition exceeds the byte limit",
            ));
        }
        Ok(())
    }
}

impl TriggersGetRequest {
    pub fn validate_response(&self, response: &TriggersGetResponse) -> Result<()> {
        if response.triggers_rev < 0
            || (response.triggers_rev == 0) != response.definition.is_none()
            || response.checkpoints.len() > MAX_TRIGGERS
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "trigger revision or checkpoint list is invalid",
            ));
        }
        if let Some(definition) = &response.definition {
            definition.validate()?;
        }
        let mut ids = BTreeSet::new();
        for checkpoint in &response.checkpoints {
            require_id(&checkpoint.trigger_id, "trigger id")?;
            if !ids.insert(&checkpoint.trigger_id)
                || checkpoint.revision <= 0
                || checkpoint.revision > response.triggers_rev
                || checkpoint.cursor < 0
                || checkpoint.pending.as_ref().is_some_and(|pending| {
                    pending.revision <= 0
                        || pending.revision > checkpoint.revision
                        || pending.cursor < 0
                })
                || checkpoint
                    .disabled_reason
                    .as_ref()
                    .is_some_and(|reason| reason.len() > MAX_TEXT_BYTES || reason.contains('\0'))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "trigger checkpoint is invalid",
                ));
            }
            if let Some(pending) = &checkpoint.pending {
                crate::ids::validate_ulid(&pending.id)?;
            }
        }
        Ok(())
    }
}

impl TriggersEditRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_ulid(&self.id)?;
        if self.expected_rev < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "expected revision is negative",
            ));
        }
        self.definition.validate()
    }
    pub fn validate_response(&self, response: &TriggersEditResponse) -> Result<()> {
        response.definition.validate()?;
        if self.expected_rev.checked_add(1) != Some(response.triggers_rev)
            || self.definition != response.definition
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "trigger edit receipt differs from the submitted revision",
            ));
        }
        Ok(())
    }
}

impl super::discovery::Checked for RoutesQualificationRequest {
    type Reply = RoutesQualificationResponse;
    const METHOD: &'static str = super::discovery::MethodHandler::RoutesQualification.name();
    fn check(&self) -> Result<()> {
        Ok(())
    }
    fn check_reply(&self, reply: &Self::Reply) -> Result<()> {
        for (id, view) in &reply.routes {
            require_id(id, "route id")?;
            if view
                .record
                .as_ref()
                .is_some_and(|record| record.binding.target.route_id != *id)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "qualification refers to another route",
                ));
            }
        }
        Ok(())
    }
}

impl super::discovery::Checked for RouteQualifyRequest {
    type Reply = RouteQualification;
    const METHOD: &'static str = super::discovery::MethodHandler::RouteQualify.name();
    fn check(&self) -> Result<()> {
        crate::ids::validate_ulid(&self.id)?;
        require_id(&self.route_id, "route id")
    }
    fn check_reply(&self, reply: &Self::Reply) -> Result<()> {
        if reply.binding.target.route_id != self.route_id {
            return Err(Error::new(
                ErrorCode::Invalid,
                "qualification refers to another route",
            ));
        }
        Ok(())
    }
}

impl super::discovery::Checked for TriggersGetRequest {
    type Reply = TriggersGetResponse;
    const METHOD: &'static str = super::discovery::MethodHandler::TriggersGet.name();
    fn check(&self) -> Result<()> {
        Ok(())
    }
    fn check_reply(&self, reply: &Self::Reply) -> Result<()> {
        self.validate_response(reply)
    }
}

impl TriggerFolderIntakeRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_ulid(&self.id)?;
        require_id(&self.trigger_id, "trigger id")?;
        if self.expected_rev < 1 {
            return Err(Error::invalid_field(
                "expected_rev",
                "positive trigger revision",
            ));
        }
        if self.include.as_ref().is_some_and(|brief| {
            brief.is_empty()
                || brief.len() > 255
                || brief.contains(['/', '\\'])
                || brief.chars().any(char::is_control)
        }) {
            return Err(Error::invalid_field("include", "a single brief filename"));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &super::TaskMutationResponse) -> Result<()> {
        crate::ids::validate_ulid(&reply.task_id)?;
        if reply.id != reply.task_id
            || reply.rev != 1
            || reply.status != super::TaskStatus::Ready
            || reply.held_reason.is_some()
            || reply.plan_ready
            || reply.edit_disposition.is_some()
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid folder Task receipt",
            ));
        }
        Ok(())
    }
}

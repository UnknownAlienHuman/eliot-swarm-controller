//! Read-only harness installation, native model catalogue and quota DTOs.
//!
//! `harness.list` reports per-harness installation facts without starting a
//! model turn and without inference. `harness.models` returns the harness's
//! own read-only catalogue (Codex/Muse native `model/list`, OpenCode
//! `opencode models` provider/model ids, Antigravity `agy models`; Claude
//! prefers its native `initialize` inventory and falls back to its documented
//! aliases and full model ids plus the CLI default, each fallback entry
//! carrying `source = "documented_alias"`, only when the native read is
//! unavailable), cached per native
//! route/account with a freshness
//! timestamp and a nonsecret credential identity. `harness.quota`
//! reports provider-supported account quota readback with timestamp, scope,
//! an explicit supported/unsupported/unknown status and provider-verbatim
//! `details` when supported. The adapter declares how to interpret details
//! and read account windows. The query performs no inference and never polls
//! per Agent.

use super::instructions::{InstructionInventoryPath, normalize_instruction_inventory};
use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin, sync::OnceLock, time::Instant};

pub mod profile_blocks;

pub use super::instructions::{ProjectInstructionRead, UserInstructionFiles};

/// The native and remote execution adapters the controller supports.
pub const SUPPORTED_HARNESSES: &[&str] = &[
    "codex",
    "claude",
    "muse",
    "opencode",
    "antigravity",
    "copilot",
];

/// How `configure` switches the live native session before Store records an overlay.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConfigureSessionMode {
    /// Never switches the live native session at configure time.
    #[default]
    Never,
    /// Always switches the live native session at configure time.
    Always,
    /// Switches the live native session only when `model` is requested.
    WhenModelPresent,
}

/// Relationship between retained input counters and separate cache counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InputTokenAccounting {
    #[default]
    Uncached,
    IncludesCacheReads,
    ExcludesCacheWrites,
}

/// How the dedicated reader binds an archive request to the retained native store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeArchiveBinding {
    FrozenStore,
    Workspace,
}

/// A readback capable of proving one exact native turn's terminal outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnHistoryReadback {
    HistoryFile,
    OwnedSnapshot,
}

/// Inclusive native access bounds from a frozen profile. Levels are read-only
/// (0), requires approval (1), automatic approval (2) and full access (3).
pub type NativeAccessBounds = (u8, u8);
type NativeAccessReader = fn(&serde_json::Value) -> Option<NativeAccessBounds>;
/// Access levels accepted by an Owner's ad-hoc launch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdhocAccess {
    Ask,
    Auto,
    Full,
}

impl AdhocAccess {
    pub fn parse(access: &str) -> Result<Self> {
        match access.trim() {
            "ask" => Ok(Self::Ask),
            "auto" => Ok(Self::Auto),
            "full" => Ok(Self::Full),
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "ad-hoc access must be ask, auto or full",
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Auto => "auto",
            Self::Full => "full",
        }
    }
}

/// Native permission fields selected by the three ad-hoc access levels.
#[derive(Clone, Copy, Debug)]
pub enum AdhocPermissions {
    Sandbox {
        full_changes_sandbox: bool,
        field: &'static str,
        values: [&'static str; 3],
    },
    FullFlag(&'static str),
    RefuseFull(&'static str),
}

/// Model and auth syntax for an ad-hoc launch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AdhocModel {
    #[default]
    NativeDefault,
    Explicit,
    ProviderIntegration,
}

/// Defaults the native adapter can enforce for a launch without a saved profile.
#[derive(Clone, Copy, Debug)]
pub struct AdhocLaunchDefaults {
    pub permissions: AdhocPermissions,
    pub model: AdhocModel,
    pub mcp: crate::McpPolicy,
    pub pass_env: &'static [&'static str],
    pub installed_profile_mcp: crate::McpPolicy,
}

/// Bounded metadata-only native integration inventory.
pub type NativeAuthEnvironment = Vec<(std::ffi::OsString, std::ffi::OsString)>;

#[derive(Clone, Copy, Debug)]
pub struct NativeAuthInventory {
    pub arguments: &'static [&'static str],
    pub decode_ids: fn(&[u8]) -> Option<Vec<String>>,
    /// Optional environment roots for an Owner login store owned by the harness.
    pub environment: Option<fn(&std::path::Path) -> NativeAuthEnvironment>,
}

/// Reasoning effort accepted by an ad-hoc launch.
#[derive(Clone, Copy, Debug)]
pub enum AdhocEffort {
    Freeform,
    Choices {
        values: &'static [&'static str],
        refusal: &'static str,
    },
}

/// Resolution of an omitted launch model from native catalogue evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LaunchDefaultPolicy {
    #[default]
    None,
    NativeMarkedDefault,
    OmitForServerDefault,
}

/// Vendor quota evidence for an optional exact model selector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaMapping {
    /// A bucket keyed by the exact requested model id.
    ExactId,
    /// A documented provider group window applying to this model
    /// (`account` for unlabeled account-scope windows).
    Group(&'static str),
    /// No documented mapping: the window constrains no model.
    Unmapped,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct QuotaWindowFacts {
    pub used_percent: Option<f64>,
    pub reset_ms: Option<i64>,
    pub weekly: bool,
}

/// Provider evidence scoped to the selected route and optional model.
#[derive(Debug)]
pub enum QuotaEvidence {
    Windows {
        applicable: Vec<(QuotaWindowFacts, QuotaMapping)>,
        complete: bool,
    },
    Tiered(TieredQuotaWindows),
}

/// Account windows and optional model-specific windows, with native usage signals.
#[derive(Debug)]
pub struct TieredQuotaWindows {
    pub account: [QuotaWindowFacts; 2],
    pub model: Option<[QuotaWindowFacts; 2]>,
    pub model_limits_reported: bool,
    pub spend_control_reached: bool,
    pub limit_reached: bool,
    pub remaining_percent: Option<i64>,
    pub credits_present: bool,
    pub ordinary_usage_allowed: bool,
}

pub type QuotaEvidenceReader = fn(&serde_json::Value, Option<&str>) -> Option<QuotaEvidence>;
/// Adapter-owned identity for a native response route whose withheld responses
/// must be scoped across profiles.
pub type ProviderResponseRouteIdentity = fn(&serde_json::Value) -> Option<serde_json::Value>;
pub type RouteClientKeyEnvSelector = fn(&str) -> bool;
pub type QuotaUsageWindows = fn(&serde_json::Value, i64) -> Vec<QuotaWindowBounds>;

#[derive(Clone, Copy, Debug)]
pub enum QuotaResetUnit {
    Milliseconds,
    Seconds,
}

/// Adapter-declared mapping from typed observation labels to provider detail slots.
#[derive(Clone, Copy, Debug)]
pub struct QuotaWindowSlot {
    pub label: &'static str,
    pub selector_key: &'static str,
    pub used_percent_key: &'static str,
    pub reset_key: Option<&'static str>,
    pub reset_unit: QuotaResetUnit,
    pub duration_mins_key: Option<&'static str>,
}

/// Provider detail keys needed to merge typed sparse observations without
/// exposing provider wire names to the daemon.
#[derive(Clone, Copy, Debug)]
pub struct QuotaWindowProjection {
    pub container_key: &'static str,
    pub observed_at_key: &'static str,
    pub slots: &'static [QuotaWindowSlot],
}

/// Mark every projected window unknown after a truncated sparse range. A
/// partial range must not present stale windows as live; null is the
/// established unknown representation for these detail keys.
pub fn mark_quota_windows_unknown(
    details: &mut serde_json::Value,
    projection: QuotaWindowProjection,
) {
    let Some(details) = details.as_object_mut() else {
        return;
    };
    let Some(container) = details
        .get_mut(projection.container_key)
        .and_then(serde_json::Value::as_object_mut)
    else {
        return;
    };
    for slot in projection.slots {
        let entry = container
            .entry(slot.selector_key.to_owned())
            .or_insert_with(|| serde_json::json!({}));
        let Some(fields) = entry.as_object_mut() else {
            continue;
        };
        fields.insert(slot.used_percent_key.to_owned(), serde_json::Value::Null);
        if let Some(key) = slot.reset_key {
            fields.insert(key.to_owned(), serde_json::Value::Null);
        }
        if let Some(key) = slot.duration_mins_key {
            fields.insert(key.to_owned(), serde_json::Value::Null);
        }
    }
}

pub type QuotaRouteRefusal = fn(&serde_json::Value, &serde_json::Value) -> Option<&'static str>;

/// Adapter readback shape and route preflight for provider quota.
#[derive(Clone, Copy, Debug)]
pub struct NativeQuotaReadback {
    pub evidence: QuotaEvidenceReader,
    pub usage_windows: QuotaUsageWindows,
    pub method: &'static str,
    pub adhoc_integration: Option<&'static str>,
    pub description: fn(&serde_json::Value) -> &'static str,
    pub unsupported_note: Option<&'static str>,
    /// Adapter-declared mapping for typed sparse window observations.
    pub window_projection: Option<QuotaWindowProjection>,
}

/// Native account scope and diagnostics for a reader with retained turn evidence.
#[derive(Clone, Copy, Debug)]
pub struct RetainedQuotaReadback {
    pub account_key: fn(&serde_json::Value) -> Option<String>,
    pub source: &'static str,
    pub unavailable: fn(code: &str, reason: &str) -> Option<Error>,
}

/// A documented model list usable when a verified native read is unavailable.
#[derive(Clone, Copy, Debug)]
pub struct DocumentedModelCatalog {
    pub entries: fn() -> Vec<HarnessModelEntry>,
    pub note: &'static str,
    pub unverified_route: &'static str,
    pub empty_native_inventory: &'static str,
}

/// Public catalogue status and note for an adapter's translated model list.
pub type ModelCataloguePresentation = fn(
    cmd: &str,
    provenance: &str,
    empty: bool,
    default: Option<&str>,
) -> (&'static str, Option<String>);

/// Requirements for a dedicated native catalogue reader.
#[derive(Clone, Copy, Debug, Default)]
pub struct ModelReaderOptions {
    pub budget_seconds: Option<u64>,
    pub separate_variant_reader: bool,
    pub interruption_code: Option<&'static ErrorCode>,
}

/// Local metadata that changes when an adapter's effective login changes.
#[derive(Clone, Copy, Debug)]
pub enum ModelLoginSource {
    Files {
        root_env: &'static str,
        default_root: &'static str,
        files: &'static [&'static str],
    },
}

/// Environment vocabulary contributed by an adapter. Stable selector names
/// are retained in snapshots and in the opaque route identity.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProfileEnvironment {
    pub store_paths: &'static [&'static str],
    pub legacy_captured_paths: &'static [&'static str],
    pub route_values: &'static [&'static str],
    pub binary_modes: &'static [&'static str],
    pub credential_presence: &'static [&'static str],
    pub model_pins: &'static [&'static str],
    pub credential_directory: Option<&'static str>,
    pub managed_update: &'static [&'static str],
    pub forwarded_update: Option<&'static str>,
    pub auth_scope: &'static [&'static str],
    pub protected_cleanup_names: &'static [&'static str],
    pub cleanup_roots: &'static [&'static str],
    pub protected_env: &'static [&'static str],
    pub protected_home_paths: &'static [&'static str],
    pub local_provider_reserved_env: &'static [&'static str],
}

#[derive(Clone, Copy, Debug)]
pub struct FrozenStoreEnvironment {
    pub display_name: &'static str,
    pub selectors: &'static [&'static str],
    pub account_identity_keys: &'static [(&'static str, &'static str)],
    pub private_directory: &'static str,
    pub guard_file: &'static str,
    pub direct_login_refusal: (&'static ErrorCode, &'static str),
    pub binding_refusal: &'static str,
}

/// Native MCP config locations and JSON keys translated by the adapter.
/// The host owns bounded scanning, reserved identities and private publication.
#[derive(Clone, Copy, Debug)]
pub struct NativeMcpSources {
    pub name: &'static str,
    pub file: &'static str,
    pub global_dir: &'static str,
    pub workspace_layers: &'static [&'static str],
    pub workspace_settings: &'static str,
    pub redirected_home_key: &'static str,
    pub plugins_directory: &'static str,
    pub plugins_manifest: &'static str,
    pub redirect_keys: &'static [&'static str],
    pub servers_key: &'static str,
    pub disabled_key: &'static str,
    pub http_keys: &'static [&'static str],
}

#[derive(Clone, Copy, Debug)]
pub struct NativeSkillWrapper {
    pub directory: &'static str,
    pub filename: &'static str,
    pub manifest: fn() -> Result<String>,
}

/// Adapter-specific diagnostic vocabulary retained by older turn and gap records.
#[derive(Clone, Copy, Debug)]
pub struct ViewProjectionRecovery {
    pub unavailable_prefix: &'static str,
    pub unresolved_reason: &'static str,
}

/// Native profile vocabulary used by the daemon and the desktop editor.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProfileCapabilities {
    pub fields: &'static [ProfileFieldDeclaration],
    pub environment: ProfileEnvironment,
    /// The adapter's subscription is designated for the Owner's automatic-launch reserve.
    pub owner_subscription_reserve: bool,
    pub named_profile: Option<super::native_profile::NativeProfileMapping>,
    pub read_only_markers: &'static [(&'static str, &'static str)],
    pub route_selectors_resolved: bool,
    pub route_scope_secret_names: &'static [&'static str],
    pub latest_cmd: bool,
    pub script_wrapper_cmd: bool,
    pub command_refusal: Option<fn(&str) -> Option<&'static str>>,
    pub local_provider: Option<LocalProviderProfile>,
    pub launch_model_scope: LaunchModelScope,
    pub project_doc_max_bytes: bool,
    pub cyber_access_program: bool,
    /// Native approval selector in profile summaries. The default field is `approval_policy`.
    pub approval_field: Option<&'static str>,
    pub native_subagents_policy: Option<super::native_profile::NativeSubagentsPolicy>,
}

/// One profile editor field declared by the adapter.
#[derive(Clone, Copy, Debug)]
pub struct ProfileFieldDeclaration {
    pub key: &'static str,
    pub label: &'static str,
    pub values: &'static [&'static str],
    pub use_catalogue_efforts: bool,
}

/// The adapter's schema and safety checks for the opaque local provider payload.
#[derive(Clone, Copy, Debug)]
pub struct LocalProviderProfile {
    pub check_shape: fn(&serde_json::Value) -> std::result::Result<(), serde_json::Error>,
    pub validate: fn(&serde_json::Value, &[String]) -> std::result::Result<(), String>,
}

/// Adapter proof that a model selected from an Owner profile stays on its route.
#[derive(Clone, Copy, Debug, Default)]
pub enum LaunchModelScope {
    #[default]
    Unsupported,
    /// The native model selector cannot change the profile's frozen route.
    FixedRoute,
    /// The native model identifier also encodes provider authority.
    Check(fn(&super::native_profile::NativeProfileInput<'_>, &str) -> Result<bool>),
}

impl ProfileCapabilities {
    pub fn of(harness: &str) -> Self {
        HarnessCapabilities::of(harness).profile
    }
}

/// How an adapter binds and describes its native provider route.
#[derive(Clone, Copy, Debug, Default)]
pub enum NativeRoute {
    #[default]
    Unspecified,
    FixedCredential(&'static str),
    ResponsesProxy {
        reserved_providers: &'static [&'static str],
        endpoint_keys: &'static [&'static str],
    },
    AuthIntegration,
}

impl NativeRoute {
    pub fn reserves_proxy_provider(self, name: &str) -> bool {
        match self {
            Self::ResponsesProxy {
                reserved_providers, ..
            } => reserved_providers
                .iter()
                .any(|provider| name.eq_ignore_ascii_case(provider)),
            _ => false,
        }
    }

    pub fn proxy_endpoint_keys(self) -> &'static [&'static str] {
        match self {
            Self::ResponsesProxy { endpoint_keys, .. } => endpoint_keys,
            _ => &[],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeAuthState {
    SignedIn,
    SignedOut,
    Unknown,
}

pub type NativeAuthInvocation = (std::path::PathBuf, Vec<std::ffi::OsString>);

/// Resolve the current Owner installation and its fixed vendor argv in the caller's session.
#[derive(Clone, Copy, Debug)]
pub struct NativeAuthCommand {
    pub resolve: fn() -> Option<NativeAuthInvocation>,
}

#[derive(Clone, Copy, Debug)]
pub struct NativeAuthCheck {
    pub command: NativeAuthCommand,
    pub classify: fn(Option<i32>, &[u8], &[u8]) -> NativeAuthState,
}

#[derive(Clone, Copy, Debug)]
pub struct NativeAuthCapability {
    pub login: Option<NativeAuthCommand>,
    pub signed_in_check: Option<NativeAuthCheck>,
}

/// Legacy outcomes whose original preparation gates prove no native write.
#[derive(Clone, Debug)]
pub enum LegacyPreWriteRefusal {
    StaleTurn(crate::CommandVerb, &'static str),
    SendStreamUnresolved(&'static str),
    SendSourceGate {
        location: &'static str,
        origin_evidence: &'static str,
    },
    SteerContextRendering,
}

/// Bounded check of host prerequisites for the adapter's shell protection.
pub type ShellCredentialProbe =
    fn(
        std::time::Instant,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>;

/// Negotiates the version-specific capabilities of the pinned executable.
/// The returned set is intersected with the adapter's static declarations.
pub type TaskRouteCapabilityProbe =
    fn(
        super::RouteExecutableIdentity,
        Instant,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<super::TaskRouteCapability>>> + Send>>;

/// Prelaunch capability declaration supplied by each built-in adapter.
#[derive(Clone, Copy, Debug, Default)]
pub struct HarnessCapabilities {
    /// Native profile vocabulary supplied by this adapter.
    pub profile: ProfileCapabilities,
    pub native_route: NativeRoute,
    pub task_route_minimum: Option<[u64; 3]>,
    pub task_route_capabilities: &'static [super::TaskRouteCapability],
    /// Runs a bounded, read-only native negotiation for Task route support.
    pub task_route_capability_probe: Option<TaskRouteCapabilityProbe>,
    /// Task routes require Attempt-scoped shell identity: a profile with
    /// `pass_agent_identity_to_shell = false` cannot serve Tasks.
    pub task_route_requires_shell_identity: bool,
    /// Task-qualified profile `permissions` values. `None` leaves any
    /// declared value Task-eligible; otherwise only listed values qualify.
    pub task_route_qualified_permissions: Option<&'static [&'static str]>,
    /// Recognize a stable vendor build suffix after the dash in a normalized version.
    pub release_build_suffix: Option<fn(&str) -> bool>,
    pub launch_capabilities: Option<super::HarnessLaunchCapabilities>,
    /// Exact version and bounded OS prerequisite probe for shell credential denial.
    pub shell_credential_protection: Option<(&'static str, ShellCredentialProbe)>,
    /// Exact executable versions eligible for effective Task hook readback.
    pub task_hook_surfaces: &'static [(&'static str, super::TaskHookSurface)],
    pub native_auth: Option<NativeAuthCapability>,
    pub auth_inventory: Option<NativeAuthInventory>,
    /// How to freeze a launch without a saved profile and seed its installed preset.
    pub adhoc_launch: Option<AdhocLaunchDefaults>,
    /// `None` when the adapter has no ad-hoc effort mapping.
    pub adhoc_effort: Option<AdhocEffort>,
    /// Translates native permission selectors for cross-harness handoff.
    pub native_access_bounds: Option<NativeAccessReader>,
    /// Workspace-write sessions need extra Git metadata roots to commit.
    pub workspace_write_commit_roots: bool,
    /// Accepts the explicit `compact` verb.
    pub compact: bool,
    /// Native compaction exposes a recoverable boundary after a stream gap.
    pub compaction_gap_recovery: bool,
    /// An unrecoverable controlled stream failure closes input for the generation.
    pub stream_failure_closes_input: bool,
    /// Applies workflow turn, tool and daemon-loss deadlines to ordinary managed Agent turns.
    pub agent_runtime_deadlines: bool,
    /// Enforces one fresh read-only audit turn via native controls.
    pub goal_audit_read_only: bool,
    /// `harness.models` accepts a `workspace` launch-preview argument.
    pub models_workspace_preview: bool,
    /// Published native aliases used when a verified live catalogue is unavailable.
    pub documented_models: Option<DocumentedModelCatalog>,
    pub catalogue_provider: CatalogueProvider,
    pub model_catalogue_presentation: Option<ModelCataloguePresentation>,
    pub model_reader: ModelReaderOptions,
    pub model_login_source: Option<ModelLoginSource>,
    /// Refuses native-login operations when the frozen route is external or ambiguous.
    pub external_route: Option<QuotaRouteRefusal>,
    /// Clears only retired text-only quota holds without a reset.
    /// Disable before introducing structured quota data.
    pub retired_text_quota_holds: bool,
    /// Preview each configured auth integration in its own native store.
    pub models_preview_auth_integrations: bool,
    /// The native model refusal permits cleanup before any initial turn work.
    pub initial_model_refusal_cleanup: bool,
    /// Supported reasoning-effort vocabulary when `configure` restricts it.
    pub allowed_configure_efforts: Option<&'static [&'static str]>,
    pub configure_invalid_effort: Option<&'static str>,
    /// How `configure` interacts with the live native session.
    pub configure_session_mode: ConfigureSessionMode,
    /// Live native `configure` requires an idle session with no active turn.
    pub configure_requires_idle_turn: bool,
    /// `configure` carries forward unrequested `model`/`effort` from the previous revision.
    pub configure_carries_previous_overlay: bool,
    /// `configure` applies `effort` via per-turn overlay rather than a live native setter.
    pub configure_effort_per_turn_overlay: bool,
    /// Unknown native `configure` commands can be resolved via live `probe_snapshot` readback.
    pub configure_resolution_readback: bool,
    /// `turn.completed` events may carry `effective_model`.
    pub turn_completed_reports_effective_model: bool,
    /// Each turn needs independent provider response evidence for its model.
    pub provider_response_model_verification: bool,
    /// Controlled terminal events can carry a provider response-withheld fact.
    pub provider_response_withholding: bool,
    /// Builds the adapter-specific, nonsecret identity encoded by the stable
    /// core route digest API.
    pub provider_response_route_identity: Option<ProviderResponseRouteIdentity>,
    /// Identifies adapter-owned environment names that select the route itself
    /// and therefore cannot also serve as its client credential.
    pub route_client_key_env_selector: Option<RouteClientKeyEnvSelector>,
    /// Failed turns backfill `native_error_message` / `effective_model` on readback.
    pub backfill_failed_turn_readback: bool,
    pub turn_history_readback: Option<TurnHistoryReadback>,
    pub legacy_pre_write_refusals: &'static [LegacyPreWriteRefusal],
    /// Supports `source.gap` view-projection recovery on active turns.
    pub view_projection_recovery: Option<ViewProjectionRecovery>,
    pub oversized_frame_prefixes: &'static [&'static str],
    /// Stream families granted for `observe` attachment.
    pub observed_families: &'static [&'static str],
    /// Stream families granted for live `observe` publication.
    pub observed_live_families: &'static [&'static str],
    /// Observation stream families supported for registered native children.
    pub native_child_families: &'static [&'static str],
    /// Exact refusal for native child history when only its live facts are available.
    pub native_child_history_refusal: Option<&'static str>,
    /// Process executable stems owned by this harness runtime.
    pub executable_stems: &'static [&'static str],
    /// This adapter can run in a separately owned Runtime on qualified platforms.
    pub detached_runtime: bool,
    /// Product prefixes stripped when normalizing `--version` strings.
    pub version_prefixes: &'static [&'static str],
    /// Retained turn status can be a native print result subtype.
    pub legacy_result_status: Option<fn(Option<&str>) -> crate::TurnOutcome>,
    /// Interpretation of retained input counts before normalization.
    pub input_token_accounting: InputTokenAccounting,
    /// Native output and reasoning counts are disjoint.
    pub output_excludes_reasoning: bool,
    /// The cumulative session prompt includes cache reads.
    pub session_input_includes_cache_reads: bool,
    /// Supports automatic minimal provider probes.
    pub provider_probe: bool,
    /// The adapter's delivery mechanism for committed owner rules.
    pub owner_rules_delivery: super::OwnerRulesDeliveryMethod,
    /// Native project instruction-file behavior for the frozen profile.
    pub project_instruction_read: Option<ProjectInstructionRead>,
    /// Project instruction candidates contributed to the composed inventory.
    pub instruction_inventory: &'static [InstructionInventoryPath],
    /// User instruction files that doctor may compare with committed owner rules.
    pub user_instruction_files: Option<UserInstructionFiles>,
    /// MCP identity comes only from data-root values, not the full target
    /// environment.
    pub data_root_only_mcp: bool,
    /// The adapter is waiting on a route repair before unattended checks.
    pub defer_harness_check: bool,
    /// Writes a prepared MCP configuration before start.
    pub prepared_mcp_config: Option<NativeMcpSources>,
    pub skill_wrapper: Option<NativeSkillWrapper>,
    /// Resolves the launch executable through reader discovery.
    pub reader_executable_discovery: bool,
    /// Resumes with a command-scoped config overlay.
    pub resume_config: bool,
    /// A busy session must reach a native terminal while the old daemon is writable.
    pub restart_requires_idle: bool,
    /// Resume preflight uses the newest retained turn across promptless generations.
    pub resume_previous_turn: bool,
    /// Exact Store recovery closes retained tool starts when the stream cannot.
    pub reconcile_unfinished_tools: bool,
    /// A live commandless turn can accept and bind a newly dispatched SEND.
    pub accepts_send_during_native_turn: bool,
    /// Accepts a reasoning-effort setting.
    pub effort: bool,
    /// Reports the accepted model on a `configure` result.
    pub configure_reports_accepted_model: bool,
    /// Reports separate reasoning-effort verification on a `configure` result.
    pub configure_reports_effort_verification: bool,
    /// Profiles must carry an explicit `pass_env` array.
    pub requires_pass_env: bool,
    /// Profiles that have a frozen store input must carry it.
    pub frozen_store_environment: Option<FrozenStoreEnvironment>,
    /// Supports discovering existing native sessions through a dedicated reader.
    pub native_discovery: bool,
    /// This adapter can verify external writer release and load into a Task Workspace.
    pub task_external_adoption: bool,
    /// Native archive support and the binding required by its reader.
    pub native_archive: Option<NativeArchiveBinding>,
    /// Read quota evidence retained from an actual turn.
    pub retained_quota: Option<RetainedQuotaReadback>,
    /// Native shapes accepted for read-only quota projection.
    pub quota_readback: Option<NativeQuotaReadback>,
    /// Passes the Agent identity variables to the native process.
    pub agent_identity_env: bool,
    /// Resolves a default for a launch command that omits model.
    pub launch_default_policy: LaunchDefaultPolicy,
    /// Injection point for a guard refusal on a live stream, if any.
    pub guard_refusal_point: Option<crate::InjectPoint>,
    /// A guarded denial requires one uniquely identified native option.
    pub guard_refusal_choice_error: Option<&'static str>,
    /// Manifest verbs this adapter may declare without implementing.
    pub manifest_extra_verbs: &'static [&'static str],
    /// Hot-start manager order among harnesses that can deny native subagents;
    /// lower is preferred.
    pub manager_preference: Option<u8>,
    /// Documentation section describing this adapter's native sources.
    pub documentation_section: Option<&'static str>,
    /// Exact configure refusal when reasoning effort cannot change mid-session.
    pub configure_effort_refusal: Option<&'static str>,
}

type Declarations = Box<[(&'static str, HarnessCapabilities)]>;
struct RegisteredAdapters {
    declarations: Declarations,
    instructions: Vec<InstructionInventoryPath>,
}
static BUILTIN_CAPABILITIES: OnceLock<RegisteredAdapters> = OnceLock::new();

/// Register the adapter declarations once before starting the executable.
pub fn register_harness_capabilities(
    declarations: impl IntoIterator<Item = (&'static str, HarnessCapabilities)>,
) -> crate::Result<()> {
    let declarations: Declarations = declarations.into_iter().collect();
    if declarations.len() != SUPPORTED_HARNESSES.len()
        || SUPPORTED_HARNESSES.iter().any(|supported| {
            declarations
                .iter()
                .filter(|(name, _)| name == supported)
                .count()
                != 1
        })
    {
        return Err(Error::new(
            ErrorCode::Internal,
            "built-in adapter declarations do not match supported harnesses",
        ));
    }
    if declarations.iter().any(|(_, capabilities)| {
        capabilities
            .documentation_section
            .is_none_or(|section| section.trim().is_empty())
            || capabilities.profile.native_subagents_policy.is_none()
    }) {
        return Err(Error::new(
            ErrorCode::Internal,
            "built-in adapter declaration is missing its documentation section or native-subagent policy",
        ));
    }
    let instructions: Vec<_> = declarations
        .iter()
        .flat_map(|(_, caps)| caps.instruction_inventory.iter().copied())
        .collect();
    let instructions = normalize_instruction_inventory(&instructions)?;
    BUILTIN_CAPABILITIES
        .set(RegisteredAdapters {
            declarations,
            instructions,
        })
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "built-in adapter capabilities already registered",
            )
        })
}

impl HarnessCapabilities {
    fn registration() -> &'static RegisteredAdapters {
        BUILTIN_CAPABILITIES
            .get()
            .expect("built-in adapter capabilities must be registered at the entry point")
    }

    fn registered() -> &'static Declarations {
        &Self::registration().declarations
    }

    /// Adapter declarations in composition order, including those with no
    /// persisted Agent. Root protection applies to all installed adapters.
    pub fn declarations() -> &'static [(&'static str, Self)] {
        Self::registered()
    }

    /// Project instruction candidates in stable catalogue order.
    pub fn project_instruction_inventory() -> &'static [InstructionInventoryPath] {
        &Self::registration().instructions
    }

    /// Require registration before the daemon can open its Store.
    pub fn require_registered() -> Result<()> {
        BUILTIN_CAPABILITIES.get().map(|_| ()).ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "built-in adapter capabilities were not registered",
            )
        })
    }

    /// Capabilities of `harness`; an unknown name has none.
    pub fn of(harness: &str) -> Self {
        Self::for_harness(harness).unwrap_or_default()
    }

    /// Look up an adapter when this process has registered its declarations.
    pub fn for_harness(harness: &str) -> Option<Self> {
        BUILTIN_CAPABILITIES
            .get()?
            .declarations
            .iter()
            .find_map(|(name, caps)| (*name == harness).then_some(*caps))
    }

    /// Whether `stem` (lowercased executable basename without extension) belongs
    /// to one of the supported harness executables.
    pub fn is_harness_executable_stem(stem: &str) -> bool {
        Self::registered()
            .iter()
            .any(|(_, caps)| caps.executable_stems.contains(&stem))
    }

    /// Whether `family` belongs to any supported harness's native-child grant.
    pub fn is_native_child_family(family: &str) -> bool {
        Self::registered()
            .iter()
            .any(|(_, caps)| caps.native_child_families.contains(&family))
    }

    /// Exact registered provider label for a reserved route name.
    pub fn reserved_proxy_provider(name: &str) -> Option<&'static str> {
        Self::registered().iter().find_map(|(harness, caps)| {
            caps.native_route.reserves_proxy_provider(name).then(|| {
                caps.profile
                    .named_profile
                    .map_or(*harness, |profile| profile.name)
            })
        })
    }
}

/// Whether `name` is one of the supported native harnesses.
pub fn is_supported_harness(name: &str) -> bool {
    SUPPORTED_HARNESSES.contains(&name)
}

/// Maximum harness name length.
pub const MAX_HARNESS_NAME_BYTES: usize = 32;
/// Maximum models returned in one catalogue page.
pub const MAX_HARNESS_MODELS: usize = 1024;
/// Maximum model id length.
pub const MAX_HARNESS_MODEL_ID_BYTES: usize = 256;
/// Maximum native model display name length in UTF-8 bytes.
pub const MAX_HARNESS_MODEL_DISPLAY_NAME_BYTES: usize = 512;
/// Maximum profile name length on catalogue/quota reads.
pub const MAX_HARNESS_PROFILE_BYTES: usize = 256;
/// Maximum native route/account scope key length.
pub const MAX_HARNESS_SCOPE_BYTES: usize = 512;
/// Maximum credential identity length (a name, never a secret value).
pub const MAX_HARNESS_CREDENTIAL_BYTES: usize = 256;
/// Maximum catalogue entry source marker length.
pub const MAX_HARNESS_SOURCE_BYTES: usize = 64;
/// Maximum quota note length.
pub const MAX_HARNESS_QUOTA_NOTE_BYTES: usize = 1024;

/// Maximum encoded bytes for structured quota details (provider-verbatim
/// quota signals, never secrets or personal data).
pub const MAX_HARNESS_QUOTA_DETAILS_BYTES: usize = 8192;
/// Recommended reserve shown by the quota CLI; not a measured provider value.
pub const RECOMMENDED_QUOTA_RESERVE_PERCENT: u8 = 20;
/// Maximum provider quota windows carried with observed turn usage.
pub const MAX_QUOTA_USAGE_WINDOWS: usize = 32;
/// Freshness bound for cached catalogue/quota readback: five minutes.
pub const HARNESS_READ_TTL_MS: u64 = 300_000;
/// Maximum freshness bound the daemon may serve.
pub const MAX_HARNESS_READ_TTL_MS: u64 = 3_600_000;

/// Request for `harness.list`. Empty object: no parameters.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessListRequest {}

impl HarnessListRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }

    pub fn validate_response(&self, reply: &HarnessListResponse) -> Result<()> {
        if reply.harnesses.is_empty() || reply.harnesses.len() > 16 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness list response is empty or oversized",
            ));
        }
        for entry in &reply.harnesses {
            if entry.harness.trim().is_empty() || entry.harness.len() > MAX_HARNESS_NAME_BYTES {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness list entry names an invalid harness",
                ));
            }
        }
        Ok(())
    }
}

/// Version of the data-only harness UI projection.
pub const HARNESS_UI_PROTOCOL_VERSION: u32 = 1;

/// Adapter vocabulary and availability for desktop controls.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessUiCapabilities {
    pub protocol_version: u32,
    pub profile_fields: Vec<HarnessProfileField>,
    pub native_subagents_policy: Option<super::native_profile::NativeSubagentsPolicy>,
    pub catalogue_provider: CatalogueProvider<String>,
    pub native_login: bool,
    pub signed_in_probe: bool,
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub native_discovery: bool,
}

impl HarnessUiCapabilities {
    pub fn profile_field(&self, key: &str) -> Option<&HarnessProfileField> {
        self.profile_fields.iter().find(|field| field.key == key)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessProfileField {
    pub key: String,
    pub label: String,
    pub values: Vec<String>,
    pub use_catalogue_efforts: bool,
}

impl HarnessProfileField {
    pub fn values_for<'a>(&'a self, catalogue_efforts: Option<&'a [String]>) -> &'a [String] {
        catalogue_efforts
            .filter(|values| self.use_catalogue_efforts && !values.is_empty())
            .unwrap_or(&self.values)
    }
}

fn decode_ui_capabilities<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<HarnessUiCapabilities>, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value::<HarnessUiCapabilities>(value)
        .ok()
        .filter(|ui| ui.protocol_version == HARNESS_UI_PROTOCOL_VERSION))
}

/// One harness installation fact.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessEntry {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    pub harness: String,
    /// True when the installed native executable was found.
    pub installed: bool,
    /// Resolved absolute native path, or null (Codex resolves `codex` by
    /// name at spawn; absent means not found).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<String>,
    /// Bounded `<exe> --version` first line, or null when unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Machine-readable failure code when not installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Human-readable searched-locations detail when not installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Every discovered Claude native install, newest first by its reported
    /// version. Versioned vendor roots are considered before PATH. Absent for other harnesses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidates: Option<Vec<HarnessCandidate>>,
    /// UI vocabulary is independently optional for compatibility with older daemons.
    #[serde(
        default,
        deserialize_with = "decode_ui_capabilities",
        skip_serializing_if = "Option::is_none"
    )]
    pub ui: Option<HarnessUiCapabilities>,
}

/// One discovered native install for a harness.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCandidate {
    /// Absolute native executable path.
    pub cmd: String,
    /// Bounded `<exe> --version` first line, or null when unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// Response for `harness.list`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessListResponse {
    pub harnesses: Vec<HarnessEntry>,
}

impl HarnessListResponse {
    pub fn ui_for(&self, harness: &str) -> Option<&HarnessUiCapabilities> {
        self.harnesses
            .iter()
            .find(|entry| entry.harness == harness)?
            .ui
            .as_ref()
    }
}

/// Request for `harness.models`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessModelsRequest {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    pub harness: String,
    /// Optional named profile selecting the native route/account. Omitted or
    /// null means ad-hoc daemon defaults for the harness. A supplied profile
    /// must exist and its frozen harness must match `harness`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Optional Agent whose frozen launch snapshot selects the route/account
    /// (for OpenCode, the owned generation's live catalogue). Exclusive
    /// with `profile`; the Agent's harness must match `harness`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Existing workspace for an OpenCode launch preview. The live Agent
    /// already supplies its own workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

impl HarnessModelsRequest {
    pub fn validate(&self) -> Result<()> {
        validate_harness(&self.harness)?;
        validate_profile_opt(self.profile.as_deref())?;
        if let Some(workspace) = self.workspace.as_deref()
            && (self.agent.is_some()
                || workspace.is_empty()
                || workspace.len() > 4096
                || workspace.chars().any(char::is_control))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workspace requires a valid path and cannot be combined with an Agent route",
            ));
        }
        if let Some(agent) = self.agent.as_deref() {
            if self.profile.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "name a profile or an Agent route, not both",
                ));
            }
            crate::parse_agent_id(agent)?;
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &HarnessModelsResponse) -> Result<()> {
        if reply.harness.trim() != self.harness.trim() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness models response names another harness",
            ));
        }
        reply.validate()
    }
}

fn validate_harness(harness: &str) -> Result<()> {
    let trimmed = harness.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_HARNESS_NAME_BYTES {
        return Err(Error::new(
            ErrorCode::Invalid,
            "harness must be a non-empty string of at most 32 characters",
        ));
    }
    if !is_supported_harness(trimmed) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!("unsupported harness {harness}"),
        ));
    }
    Ok(())
}

fn validate_profile_opt(profile: Option<&str>) -> Result<()> {
    if let Some(profile) = profile {
        let trimmed = profile.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_HARNESS_PROFILE_BYTES
            || trimmed.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "profile must be a non-empty string of at most 256 characters with no controls",
            ));
        }
    }
    Ok(())
}

fn validate_scope(scope: &str) -> Result<()> {
    if scope.trim().is_empty()
        || scope.len() > MAX_HARNESS_SCOPE_BYTES
        || scope.chars().any(char::is_control)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "harness scope must be a non-empty string of at most 512 characters with no controls",
        ));
    }
    Ok(())
}

fn validate_credential(credential: &str) -> Result<()> {
    if credential.trim().is_empty()
        || credential.len() > MAX_HARNESS_CREDENTIAL_BYTES
        || credential.chars().any(char::is_control)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "credential identity must be a non-empty name of at most 256 characters with no controls",
        ));
    }
    Ok(())
}

fn validate_source(source: Option<&str>) -> Result<()> {
    if let Some(source) = source {
        let trimmed = source.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_HARNESS_SOURCE_BYTES
            || trimmed.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue entry source must be a non-empty string of at most 64 characters with no controls",
            ));
        }
    }
    Ok(())
}

fn validate_freshness(fetched_at_ms: i64, ttl_ms: u64) -> Result<()> {
    if fetched_at_ms < 0 || ttl_ms == 0 || ttl_ms > MAX_HARNESS_READ_TTL_MS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "catalogue freshness must carry a non-negative fetch time and a positive TTL of at most one hour",
        ));
    }
    Ok(())
}

/// One catalogue model.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessModelEntry {
    /// Native model id (`provider/model` for OpenCode).
    pub id: String,
    /// Verbatim native presentation label, when reported and valid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// True for the harness native default entry.
    #[serde(default)]
    pub default: bool,
    /// Supported reasoning efforts, when the harness reports them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efforts: Option<Vec<String>>,
    /// The harness default reasoning effort, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    /// Provenance of this entry: absent for a live native read, or
    /// documented_alias for the frozen Claude alias and id list, used only
    /// when the native initialize inventory is unavailable. Availability is
    /// never asserted from catalogue membership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl HarnessModelEntry {
    /// Presentation label with the native model id as the default label.
    pub fn display_name(&self) -> &str {
        self.display_name.as_deref().unwrap_or(&self.id)
    }
}

/// Accept a native catalogue label as-is when it fits the display contract.
pub fn native_model_display_name(name: &str) -> Option<&str> {
    (name.len() <= MAX_HARNESS_MODEL_DISPLAY_NAME_BYTES
        && !name.trim().is_empty()
        && !name.chars().any(char::is_control))
    .then_some(name)
}

/// Response for `harness.models`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessModelsResponse {
    pub harness: String,
    /// `native` (live catalogue, including Claude `initialize`), `aliases`
    /// (Claude fallback, with `source = "documented_alias"`), `empty` (the
    /// native read listed no models), or `none` (no catalogue). For OpenCode
    /// `note` identifies the live session or the launch preview source.
    pub catalogue: String,
    pub models: Vec<HarnessModelEntry>,
    /// Native default model id, when the harness names one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// Human-readable provenance note (aliases, CLI default, unsupported).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Nonsecret native route/account scope the catalogue was read under
    /// (harness, profile label and route selectors; never a credential value).
    pub scope: String,
    /// Milliseconds since the Unix epoch when the native read completed.
    /// A cached entry keeps its original fetch time; callers compute age as
    /// `now_ms - fetched_at_ms` against `ttl_ms`.
    pub fetched_at_ms: i64,
    /// Freshness bound in milliseconds for this entry.
    pub ttl_ms: u64,
    /// The catalogue is being served past its freshness bound.
    #[serde(default)]
    pub stale: bool,
    /// The last settled refresh failure for this stale catalogue, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_failure: Option<ModelsCatalogFailure>,
    /// Nonsecret credential identity the read ran under (an environment
    /// name, integration name or ambient marker; never a secret value).
    pub credential: String,
    /// Which mid-session `configure` fields this harness applies.
    #[serde(default)]
    pub configure: ConfigureSupport,
}

/// Mid-session `configure` support of one harness: `None` when the field
/// has a verified native mechanism, otherwise the exact refusal that
/// `configure` admission returns (`unsupported`) for it. Admission and the
/// `harness.models` readback share this one table.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigureSupport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_refusal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_refusal: Option<String>,
}

impl ConfigureSupport {
    /// Codex carries model and effort per turn; Muse switches the live
    /// session model through `session/setModel` and carries effort per
    /// turn; Claude switches the live session model through the
    /// stream-json `set_model` control request between turns; OpenCode
    /// sets the session model and its `Model.Ref.variant` natively;
    /// Antigravity sets `model` and `thought_level` natively. Anything
    /// else has no verified mechanism. Claude effort applies only at
    /// launch (`--effort`), with no verified live switch.
    pub fn from_capabilities(harness: &str, capabilities: Option<HarnessCapabilities>) -> Self {
        let Some(capabilities) = capabilities else {
            let reason = format!("configure is not supported for the {harness} harness");
            return Self {
                model_refusal: Some(reason.clone()),
                effort_refusal: Some(reason),
            };
        };
        Self {
            model_refusal: None,
            effort_refusal: capabilities.configure_effort_refusal.map(str::to_owned),
        }
    }
}

/// A replacement Codex app-server could not prove the retained provider Account.
pub const CODEX_ACCOUNT_FENCE_LOCATION: &str = "plugin.codex.restart.account_fence";

pub fn is_codex_account_fence(error: &crate::Error) -> bool {
    error.code == crate::ErrorCode::NativeNotDispatched
        && error.failure_where.as_deref() == Some(CODEX_ACCOUNT_FENCE_LOCATION)
}

/// Whether a dispatched `configure` must switch the live native session
/// through the owned plugin with native proof before the Router stores
/// anything. Mirrors [`ConfigureSupport`]: OpenCode and Antigravity always
/// switch natively; Claude and Muse switch natively only for a model
/// change (Muse effort-only stays a Store-only per-turn overlay; Claude
/// effort has no live switch and is refused at admission). Codex and
/// harnesses without a verified mechanism never switch natively, even
/// when a model is named.
pub fn configure_uses_native_session(harness: &str, args: &serde_json::Value) -> bool {
    match HarnessCapabilities::of(harness).configure_session_mode {
        ConfigureSessionMode::Always => true,
        ConfigureSessionMode::WhenModelPresent => args
            .get("model")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|model| !model.trim().is_empty()),
        ConfigureSessionMode::Never => false,
    }
}

impl HarnessModelsResponse {
    pub fn validate(&self) -> Result<()> {
        if self.models.len() > MAX_HARNESS_MODELS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness model catalogue exceeds 1024 entries",
            ));
        }
        for model in &self.models {
            if model.id.trim().is_empty()
                || model.id.len() > MAX_HARNESS_MODEL_ID_BYTES
                || model.id.chars().any(char::is_control)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness model id must be non-empty of at most 256 characters",
                ));
            }
            if model
                .display_name
                .as_deref()
                .is_some_and(|name| native_model_display_name(name).is_none())
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness model display name must be non-blank, control-free and at most 512 bytes",
                ));
            }
            validate_source(model.source.as_deref())?;
        }
        validate_scope(&self.scope)?;
        validate_credential(&self.credential)?;
        validate_freshness(self.fetched_at_ms, self.ttl_ms)?;
        if let Some(failure) = &self.refresh_failure {
            failure.validate()?;
            if !self.stale || failure.harness != self.harness {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "refresh failure must match the stale harness catalogue",
                ));
            }
        }
        Ok(())
    }
}

/// Request for `harness.quota`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessQuotaRequest {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    pub harness: String,
    /// Optional named profile selecting the native route/account. Omitted or
    /// null means ad-hoc daemon defaults for the harness. A supplied profile
    /// must exist and its frozen harness must match `harness`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
}

impl HarnessQuotaRequest {
    pub fn validate(&self) -> Result<()> {
        validate_harness(&self.harness)?;
        validate_profile_opt(self.profile.as_deref())?;
        Ok(())
    }

    pub fn validate_response(&self, reply: &HarnessQuotaResponse) -> Result<()> {
        if reply.harness.trim() != self.harness.trim() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness quota response names another harness",
            ));
        }
        reply.validate()
    }
}

/// Quota readback status: `supported` (known source; details state is ready or error),
/// `unsupported` (the installed harness exposes no read-only quota surface)
/// or `unknown` (support could not be determined without an inference probe
/// or per-Agent read, so none was attempted).
pub const HARNESS_QUOTA_SUPPORTED: &str = "supported";
/// See [`HARNESS_QUOTA_SUPPORTED`].
pub const HARNESS_QUOTA_UNSUPPORTED: &str = "unsupported";
/// See [`HARNESS_QUOTA_SUPPORTED`].
pub const HARNESS_QUOTA_UNKNOWN: &str = "unknown";

/// Response for `harness.quota`: provider-supported account quota readback.
/// Carries only read-only provider signals with timestamp, scope and status;
/// it starts no model turn, performs no inference and never polls per Agent.
/// A `supported` response carries projected provider quota signals or a sanitized error in
/// `details` (Codex rate-limit windows with used percent, reset time,
/// credits and plan; Muse subscription usage windows with used percent,
/// reset time and tier); never secrets or personal data.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessQuotaResponse {
    pub harness: String,
    /// Nonsecret native route/account scope the quota was read under.
    pub scope: String,
    /// Milliseconds since the Unix epoch when support was determined.
    /// A cached entry keeps its original time; callers compute age as
    /// `now_ms - fetched_at_ms` against `ttl_ms`.
    pub fetched_at_ms: i64,
    /// Freshness bound in milliseconds for this entry.
    pub ttl_ms: u64,
    /// Nonsecret credential identity the read ran under (a name, never a value).
    pub credential: String,
    /// One of `supported`, `unsupported` or `unknown`.
    pub status: String,
    /// Human-readable detail: which native surface was checked, or the
    /// unsupported reason. Never a credential value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Provider-verbatim quota signals for `supported` reads (an object:
    /// Codex `rateLimits` windows or Muse `usage` windows). Omitted unless
    /// `status` is `supported`; never carries secrets, emails, labels or
    /// other personal data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
    /// Effective configured reserve. Missing fields from older peers mean zero.
    #[serde(default)]
    pub effective_reserve_percent: u8,
    /// How the current route's quota evidence applies to the reserve.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_readback: Option<QuotaReserveReadback>,
    /// Retained native turn usage grouped by provider quota window. This is
    /// observed token usage, not a split of the provider-reported percentage.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observed_usage: Vec<QuotaWindowUsage>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaReserveReadback {
    pub status: crate::RouteQuotaStatus,
    pub unmapped: bool,
    pub hold_unknown: bool,
}

/// Bounds normalized from one provider-reported account quota window.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct QuotaWindowBounds {
    pub label: String,
    pub starts_at_ms: Option<i64>,
    pub through_ms: i64,
}

impl QuotaWindowBounds {
    pub fn validate(&self) -> Result<()> {
        if self.label.trim().is_empty()
            || self.label.len() > 128
            || self.label.chars().any(char::is_control)
            || self.through_ms < 0
            || self
                .starts_at_ms
                .is_some_and(|start| start < 0 || start > self.through_ms)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "quota window bounds are invalid",
            ));
        }
        Ok(())
    }
}

/// Observed retained turn usage for one provider quota window.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaWindowUsage {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starts_at_ms: Option<i64>,
    pub through_ms: i64,
    pub by_origin: QuotaUsageSplit,
    pub coverage: QuotaUsageCoverage,
}

/// Native turns grouped by the exact command principal and automation cause.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaUsageSplit {
    pub owner: QuotaUsageOrigin,
    pub automation: QuotaUsageOrigin,
    pub other: QuotaUsageOrigin,
    pub unattributed: QuotaUsageOrigin,
}

/// Native counters for one origin, kept separate by native usage scope.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaUsageOrigin {
    pub turns_counted: usize,
    pub turns_without_usage: usize,
    pub by_scope: Vec<super::usage::TurnScopeTotals>,
}

/// Coverage applies only to retained turns matched to this route identity.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaUsageCoverage {
    pub route_identity_available: bool,
    pub window_bounds_available: bool,
    pub agents_matched: usize,
    pub turns_overlapping: usize,
    pub turns_counted: usize,
    pub turns_without_usage: usize,
    pub turns_unknown_excluded: usize,
    pub turns_running_excluded: usize,
    pub turns_crossing_window: usize,
    pub turns_missing_time: usize,
    pub turns_missing_command: usize,
    pub older_generations_excluded: bool,
    pub history_complete: bool,
    pub history_reason: String,
}

impl QuotaWindowUsage {
    pub fn validate(&self) -> Result<()> {
        if self.label.trim().is_empty()
            || self.label.len() > 128
            || self.label.chars().any(char::is_control)
            || self.through_ms < 0
            || self
                .starts_at_ms
                .is_some_and(|start| start < 0 || start > self.through_ms)
            || self.coverage.history_reason.trim().is_empty()
            || self.coverage.window_bounds_available != self.starts_at_ms.is_some()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "quota usage window is invalid",
            ));
        }
        let origins = [
            &self.by_origin.owner,
            &self.by_origin.automation,
            &self.by_origin.other,
            &self.by_origin.unattributed,
        ];
        let mut counted = 0_usize;
        let mut without_usage = 0_usize;
        for origin in origins {
            if origin.turns_without_usage > origin.turns_counted {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "quota usage coverage is invalid",
                ));
            }
            let scoped = origin.by_scope.iter().try_fold(0_usize, |total, scope| {
                total.checked_add(scope.turns_counted)
            });
            if scoped != Some(origin.turns_counted - origin.turns_without_usage) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "quota usage scopes are invalid",
                ));
            }
            let mut names = std::collections::BTreeSet::new();
            for scope in &origin.by_scope {
                if scope.scope.trim().is_empty()
                    || !names.insert(scope.scope.as_str())
                    || [
                        scope.totals.input_tokens,
                        scope.totals.output_tokens,
                        scope.totals.reasoning_tokens,
                        scope.totals.thinking_tokens,
                        scope.totals.cache_read_tokens,
                        scope.totals.cache_write_tokens,
                        scope.totals.total_tokens,
                    ]
                    .into_iter()
                    .flatten()
                    .any(|value| value < 0)
                    || [
                        scope.turns_missing.input_tokens,
                        scope.turns_missing.output_tokens,
                        scope.turns_missing.reasoning_tokens,
                        scope.turns_missing.thinking_tokens,
                        scope.turns_missing.cache_read_tokens,
                        scope.turns_missing.cache_write_tokens,
                        scope.turns_missing.total_tokens,
                    ]
                    .into_iter()
                    .any(|missing| missing > scope.turns_counted)
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "quota usage scope is invalid",
                    ));
                }
            }
            counted = counted.saturating_add(origin.turns_counted);
            without_usage = without_usage.saturating_add(origin.turns_without_usage);
        }
        if counted != self.coverage.turns_counted
            || without_usage != self.coverage.turns_without_usage
            || self.coverage.turns_without_usage > self.coverage.turns_counted
            || self.coverage.turns_missing_command > self.coverage.turns_counted
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "quota usage coverage is invalid",
            ));
        }
        Ok(())
    }
}

impl HarnessQuotaResponse {
    pub fn validate(&self) -> Result<()> {
        if !matches!(
            self.status.as_str(),
            HARNESS_QUOTA_SUPPORTED | HARNESS_QUOTA_UNSUPPORTED | HARNESS_QUOTA_UNKNOWN
        ) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness quota status must be supported, unsupported or unknown",
            ));
        }
        if let Some(note) = self.note.as_deref()
            && (note.len() > MAX_HARNESS_QUOTA_NOTE_BYTES || note.chars().any(char::is_control))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness quota note must be at most 1024 characters with no controls",
            ));
        }
        if let Some(details) = self.details.as_ref() {
            if !details.is_object() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness quota details must be an object",
                ));
            }
            let encoded = serde_json::to_vec(details).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "harness quota details could not be encoded",
                )
            })?;
            if encoded.len() > MAX_HARNESS_QUOTA_DETAILS_BYTES {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "harness quota details exceeds 8192 encoded bytes",
                ));
            }
        }
        if self.status.as_str() != HARNESS_QUOTA_SUPPORTED && self.details.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness quota details requires supported status",
            ));
        }
        if self.effective_reserve_percent > 100
            || self.observed_usage.len() > MAX_QUOTA_USAGE_WINDOWS
            || self
                .observed_usage
                .iter()
                .any(|usage| usage.validate().is_err())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "harness quota usage is invalid",
            ));
        }
        validate_scope(&self.scope)?;
        validate_credential(&self.credential)?;
        validate_freshness(self.fetched_at_ms, self.ttl_ms)?;
        Ok(())
    }
}

/// Maximum `models.catalog` query length in bytes.
pub const MAX_CATALOG_QUERY_BYTES: usize = 128;
/// Maximum `models.catalog` page size.
pub const MAX_CATALOG_LIMIT: usize = 100;
/// Default `models.catalog` page size.
pub const DEFAULT_CATALOG_LIMIT: usize = 50;
/// Maximum models in one `models.catalog` response (a validation bound on a
/// single page). A listing spans pages, so it has no total bound here.
pub const MAX_CATALOG_MODELS: usize = 1024;

/// Availability of one catalogue model: `available` (provider quota supports
/// it and no hold covers it), `held` (a provider hold covers its harness
/// scope) or `unknown` (no hold/quota signal is known).
pub const CATALOG_AVAILABLE: &str = "available";
/// See [`CATALOG_AVAILABLE`].
pub const CATALOG_HELD: &str = "held";
/// See [`CATALOG_AVAILABLE`].
pub const CATALOG_UNKNOWN: &str = "unknown";

/// Request for `models.catalog`: one owner-scoped read-only search over every
/// installed harness catalogue. `query` filters case-insensitively over model
/// id, display name, provider and harness. `after` is the last returned
/// cursor of the same selection. Results are bounded and
/// paginated.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsCatalogRequest {
    /// Case-insensitive substring over model id, display name, provider and
    /// harness (at most 128 bytes). Omitted or empty means no filtering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Continue after the last cursor returned for the same selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Page size, 1..=100; default 50.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

impl ModelsCatalogRequest {
    pub fn effective_limit(&self) -> usize {
        self.limit.unwrap_or(DEFAULT_CATALOG_LIMIT)
    }

    pub fn validate(&self) -> Result<()> {
        if self
            .query
            .as_deref()
            .is_some_and(|query| query.len() > MAX_CATALOG_QUERY_BYTES)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue query must be at most 128 bytes",
            ));
        }
        if self.after.as_deref().is_some_and(|after| {
            after.trim().is_empty() || after.len() > 512 || after.chars().any(char::is_control)
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue cursor must be non-empty and at most 512 bytes",
            ));
        }
        if !(1..=MAX_CATALOG_LIMIT).contains(&self.effective_limit()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue limit must be from 1 through 100",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ModelsCatalogResponse) -> Result<()> {
        if reply.models.len() > self.effective_limit() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue page exceeds its limit",
            ));
        }
        reply.validate()
    }
}

/// One unified catalogue model.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelsCatalogEntry {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    pub harness: String,
    /// Native model id verbatim (`provider/model` for OpenCode).
    pub id: String,
    /// Verbatim native display name, or the native model id when absent.
    pub display_name: String,
    /// Provider (`openai` for Codex, `anthropic` for Claude, `meta` for Muse,
    /// the `provider/` prefix for OpenCode, the leading family for
    /// Antigravity, otherwise the harness code).
    pub provider: String,
    /// Supported reasoning efforts or variants, when the harness reports them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efforts: Option<Vec<String>>,
    /// The harness default reasoning effort, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    /// True for the harness native default entry.
    #[serde(default)]
    pub default: bool,
    /// One of `available`, `held` or `unknown`.
    pub availability: String,
    /// Provenance of this entry, copied from the harness catalogue:
    /// absent for a live native read, or `documented_alias` for the
    /// frozen Claude alias/id list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Named profile preset, with the profile's frozen model and effort.
    /// Ad-hoc rows omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
}

impl ModelsCatalogEntry {
    pub fn cursor(&self) -> String {
        match self.profile.as_deref() {
            Some(profile) => format!("profile:{}:{profile}", self.harness),
            None => catalog_cursor(&self.harness, &self.id),
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_harness(&self.harness)?;
        if self.id.trim().is_empty()
            || self.id.len() > MAX_HARNESS_MODEL_ID_BYTES
            || self.id.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue model id must be non-empty of at most 256 characters",
            ));
        }
        if native_model_display_name(&self.display_name).is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue display name must be non-blank, control-free and at most 512 bytes",
            ));
        }
        if self.provider.trim().is_empty() || self.provider.len() > 128 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue provider must be non-empty of at most 128 characters",
            ));
        }
        if !matches!(
            self.availability.as_str(),
            CATALOG_AVAILABLE | CATALOG_HELD | CATALOG_UNKNOWN
        ) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue availability must be available, held or unknown",
            ));
        }
        validate_source(self.source.as_deref())?;
        if let Some(profile) = self.profile.as_deref() {
            validate_profile_opt(Some(profile))?;
        }
        Ok(())
    }
}

/// Response for `models.catalog`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelsCatalogResponse {
    /// Revision of the daemon's settled aggregate, shared by every page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Every installed harness with its version and status.
    pub harnesses: Vec<HarnessEntry>,
    /// The bounded page of unified models, sorted by harness, id and profile.
    pub models: Vec<ModelsCatalogEntry>,
    /// Cursor after the last model on this page; absent at the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Milliseconds since the Unix epoch of the oldest included catalogue read.
    pub fetched_at_ms: i64,
    /// Freshness bound in milliseconds for the aggregate.
    pub ttl_ms: u64,
    /// The aggregate is being served past its freshness bound.
    #[serde(default)]
    pub stale: bool,
    /// Installed harnesses whose catalogue read failed during refresh
    /// (repeated on every page).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<ModelsCatalogFailure>,
}

/// Wait for a settled aggregate newer than the desktop's current revision.
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsCatalogWatchRequest {
    pub revision: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct ModelsCatalogWatchResponse {
    /// The new revision, or no change within the bounded wait.
    pub revision: Option<String>,
}

impl ModelsCatalogWatchRequest {
    pub fn validate(&self) -> Result<()> {
        validate_catalog_revision(self.revision.as_deref())
    }

    pub fn validate_response(&self, reply: &ModelsCatalogWatchResponse) -> Result<()> {
        self.validate()?;
        validate_catalog_revision(reply.revision.as_deref())?;
        if reply.revision.is_some() && reply.revision == self.revision {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue watch returned its current revision",
            ));
        }
        Ok(())
    }
}

fn validate_catalog_revision(revision: Option<&str>) -> Result<()> {
    if let Some(revision) = revision
        && (!matches!(revision.as_bytes().first(), Some(b'0'..=b'7'))
            || super::agent_lifecycle::validate_ulid(revision).is_err())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "catalogue revision must be a ULID",
        ));
    }
    Ok(())
}

/// Maximum `models.catalog` failure message length in bytes.
pub const MAX_CATALOG_FAILURE_MESSAGE_BYTES: usize = 512;

/// One installed harness whose `models.catalog` read failed: the typed
/// error of its `harness.models` read.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelsCatalogFailure {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    pub harness: String,
    /// The read's error code (`busy`, `unavailable`, `harness_error`, ...).
    pub code: String,
    /// The read's error message, bounded to 512 bytes, without controls.
    pub message: String,
    /// Who the failure is attributed to.
    pub origin: crate::FailureOrigin,
}

impl ModelsCatalogFailure {
    /// The failure of one harness's read, with its message bounded.
    pub fn from_error(harness: &str, error: &Error) -> Self {
        let mut message: String = error
            .message
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        if message.len() > MAX_CATALOG_FAILURE_MESSAGE_BYTES {
            let mut end = MAX_CATALOG_FAILURE_MESSAGE_BYTES;
            while !message.is_char_boundary(end) {
                end -= 1;
            }
            message.truncate(end);
        }
        Self {
            harness: harness.to_owned(),
            code: error.code.as_str().chars().take(64).collect(),
            message,
            origin: error.origin_or_unknown(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_harness(&self.harness)?;
        if self.code.trim().is_empty() || self.code.len() > 64 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue failure code must be non-empty of at most 64 bytes",
            ));
        }
        if self.message.len() > MAX_CATALOG_FAILURE_MESSAGE_BYTES
            || self.message.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue failure message must be at most 512 bytes with no controls",
            ));
        }
        Ok(())
    }
}

impl ModelsCatalogResponse {
    pub fn validate(&self) -> Result<()> {
        if self.harnesses.is_empty() || self.harnesses.len() > 16 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue harness list is empty or oversized",
            ));
        }
        if self.failures.len() > self.harnesses.len() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue failures exceed the harness list",
            ));
        }
        for failure in &self.failures {
            failure.validate()?;
        }
        if self.models.len() > MAX_CATALOG_MODELS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catalogue model list exceeds 1024 entries",
            ));
        }
        for model in &self.models {
            model.validate()?;
        }
        validate_freshness(self.fetched_at_ms, self.ttl_ms)?;
        Ok(())
    }
}

/// Adapter rule for model IDs without a nonempty provider prefix.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case", tag = "kind", content = "provider")]
pub enum CatalogueProvider<T = &'static str> {
    #[default]
    Harness,
    Fixed(T),
    ModelFamily,
    ModelPrefix,
}

/// Provider label for a model ID, resolved through the registered adapters.
/// Panics if the built-in adapter declarations are not registered.
pub fn catalog_provider(harness: &str, id: &str) -> String {
    HarnessCapabilities::of(harness)
        .catalogue_provider
        .label(harness, id)
        .to_owned()
}

impl<T: AsRef<str>> CatalogueProvider<T> {
    pub fn label<'a>(&'a self, harness: &'a str, id: &'a str) -> &'a str {
        let prefix = id.split_once('/').map(|(provider, _)| provider);
        if let Some(provider) = prefix.filter(|provider| !provider.trim().is_empty()) {
            return provider;
        }
        match self {
            Self::Harness => harness,
            Self::Fixed(provider) => provider.as_ref(),
            Self::ModelFamily => id
                .split(['-', '_'])
                .next()
                .filter(|family| !family.trim().is_empty())
                .unwrap_or(harness),
            Self::ModelPrefix => prefix.unwrap_or(harness),
        }
    }
}

/// Cursor for one catalogue entry: `harness:id`.
pub fn catalog_cursor(harness: &str, id: &str) -> String {
    format!("{harness}:{id}")
}

/// Lowercase model-family stem for reviewer-independence checks, derived from
/// the leading alphabetic stem of the model leaf (provider prefix stripped).
/// For example `qwen2.5-coder` yields `qwen` and `llama3.1-70b` yields
/// `llama`. Returns `None` when the id carries no usable stem: empty ids
/// and the `auto`/`default` placeholders.
pub fn model_family(id: &str) -> Option<String> {
    let leaf = id.rsplit('/').next()?.trim();
    let family: String = leaf
        .chars()
        .take_while(|ch| ch.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_lowercase();
    if family.is_empty() || matches!(family.as_str(), "auto" | "default") {
        return None;
    }
    Some(family)
}

/// Case-insensitive substring match over model id, display name, provider
/// and harness. An empty query matches everything.
pub fn catalog_matches(entry: &ModelsCatalogEntry, query: &str) -> bool {
    let query = query.trim();
    if query.is_empty() {
        return true;
    }
    let query = query.to_ascii_lowercase();
    [
        entry.id.as_str(),
        entry.display_name.as_str(),
        entry.provider.as_str(),
        entry.harness.as_str(),
    ]
    .iter()
    .any(|field| field.to_ascii_lowercase().contains(&query))
        || entry
            .profile
            .as_deref()
            .is_some_and(|profile| profile.to_ascii_lowercase().contains(&query))
}

/// Provider quota observed in a native stream, never inferred from token expenditure.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuotaObservation {
    pub observed_at_ms: i64,
    pub windows: Vec<QuotaWindow>,
}
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuotaWindow {
    pub label: String,
    pub used_percent: f64,
    pub resets_at_ms: Option<i64>,
    pub window_duration_mins: Option<i64>,
}
impl QuotaObservation {
    pub fn validate(&self) -> Result<()> {
        // Upstream MSP SubscriptionUsageWindow/Weekly allow integer
        // usedPercent >= 0 including values > 100 (over-quota is valid).
        // Canonical observations retain the finite nonnegative measurement;
        // only UI remaining-progress visualization clamps to 0..100.
        if self.observed_at_ms < 0
            || self.windows.is_empty()
            || self.windows.len() > 32
            || self.windows.iter().any(|w| {
                w.label.is_empty()
                    || w.label.len() > 128
                    || w.label.chars().any(char::is_control)
                    || !w.used_percent.is_finite()
                    || w.used_percent < 0.0
                    || w.resets_at_ms.is_some_and(|at| at < 0)
                    || w.window_duration_mins.is_some_and(|m| m <= 0)
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "quota observation is invalid",
            ));
        }
        Ok(())
    }
}

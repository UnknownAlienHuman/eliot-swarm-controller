//! Shared error codes, failure metadata and bounded wire representation.

use crate::{
    MAX_STDERR_DIAGNOSTIC_BYTES, RoutingDecision, SecretPolicy, StderrDiagnostic, StderrSnapshot,
    StderrSource, bound_stderr_diagnostics, diagnostics,
};
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display, Formatter};

/// Character bound for a failure message: every rejection, failure and
/// unknown outcome carries a bounded, `SecretPolicy`-redacted message.
pub const MAX_FAILURE_MESSAGE_CHARS: usize = 1024;
/// Character bound for a typed failure location (`where`).
pub const MAX_FAILURE_WHERE_CHARS: usize = 128;
/// Character bound for the redacted evidence behind a failure origin.
pub const MAX_FAILURE_ORIGIN_EVIDENCE_CHARS: usize = 512;
/// Character bound for an error code on the wire.
pub const MAX_FAILURE_CODE_CHARS: usize = 128;
/// Character bound for a Windows NTSTATUS hex string (`0xC0000005`).
pub const MAX_NTSTATUS_CHARS: usize = 16;

/// A captured process exit: the numeric code plus the Windows NTSTATUS hex
/// when the raw code is a crash status (for example `0xC0000005`). Numbers
/// only: no argv, environment or output ever rides along. The NTSTATUS
/// mapping is a heuristic by construction: negative `i32` codes on Windows
/// are crash statuses (`0x80000000` and up); ordinary application codes are
/// non-negative and Unix signals surface as no code at all.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessExit {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(
        default,
        deserialize_with = "deserialize_ntstatus",
        skip_serializing_if = "Option::is_none"
    )]
    pub ntstatus: Option<Box<str>>,
}

impl ProcessExit {
    pub fn from_code(code: Option<i32>) -> Self {
        Self {
            exit_code: code.map(|code| code as i64),
            ntstatus: code
                .filter(|code| *code < 0)
                .map(|code| format!("0x{:08X}", code as u32).into()),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.exit_code.is_none() && self.ntstatus.is_none()
    }
}

fn deserialize_ntstatus<'de, D>(deserializer: D) -> std::result::Result<Option<Box<str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let ntstatus: Option<String> =
        <Option<String> as serde::Deserialize>::deserialize(deserializer)?;
    Ok(ntstatus.map(|ntstatus| bound_chars(&ntstatus, MAX_NTSTATUS_CHARS).into()))
}

/// Where a failure originates, with the evidence for it. The main goal of
/// failure reporting is locating the origin: our Swarm core, bus, Router and
/// plugin code (`swarm`), the native harness process or protocol
/// (`harness`), the model provider behind the harness (`provider`), or the OS
/// and machine (`environment`). `harness_contract_mismatch` is the narrow
/// case where observed native behavior contradicts the documented contract in
/// `docs/harnesses/<h>.md`; it carries the doc section reference.
/// `unknown` means the evidence is insufficient, and its evidence note says
/// what is missing. Unmapped native errors stay `harness` (with a
/// `provider_suspected` note only when the native frame itself says the error
/// came from the upstream API); provider classes are mapped from structured
/// native error signals only, never guessed from free text.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureOrigin {
    Swarm,
    Harness,
    HarnessContractMismatch,
    Provider,
    /// The provider refused the request under a usage policy named by a
    /// structured code. This classifies the request, not the route: it is
    /// never an outage, a Hold or a breaker failure.
    ProviderPolicy,
    Environment,
    Unknown,
}

impl FailureOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Swarm => "swarm",
            Self::Harness => "harness",
            Self::HarnessContractMismatch => "harness_contract_mismatch",
            Self::Provider => "provider",
            Self::ProviderPolicy => "provider_policy",
            Self::Environment => "environment",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "swarm" => Some(Self::Swarm),
            "harness" => Some(Self::Harness),
            "harness_contract_mismatch" => Some(Self::HarnessContractMismatch),
            "provider" => Some(Self::Provider),
            "provider_policy" => Some(Self::ProviderPolicy),
            "environment" => Some(Self::Environment),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

/// An admission preflight refusal: a typed failure before any command exists.
/// [`Self::error`] builds the typed error at any layer; only the router's
/// preflight call site marks it with [`Self::at_preflight`], and only marked
/// errors produce the `command.refused` record `diagnose` can explain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionRefusal {
    /// A configured local capacity bound is reserved.
    Capacity,
    /// An explicit profile executable path does not exist.
    ProfileCommand,
}

impl AdmissionRefusal {
    const ALL: [Self; 2] = [Self::Capacity, Self::ProfileCommand];

    /// `(code, where, origin, evidence)`; schema-owned vocabulary only.
    pub fn parts(self) -> (ErrorCode, &'static str, FailureOrigin, &'static str) {
        match self {
            Self::Capacity => (
                ErrorCode::CapacityUnavailable,
                "store.admission.capacity",
                FailureOrigin::Swarm,
                "configured local capacity bound is reserved",
            ),
            Self::ProfileCommand => (
                ErrorCode::ProfileError,
                "router.admission.profile_cmd",
                FailureOrigin::Environment,
                "configured profile executable is missing",
            ),
        }
    }

    /// The typed refusal error, unmarked.
    pub fn error(self, message: impl Into<String>) -> Error {
        let (code, where_, origin, evidence) = self.parts();
        Error::new(code, message)
            .with_where(where_)
            .with_origin(origin, evidence)
    }

    /// Only a full Account can defer a launch. Other capacity refusals
    /// (such as a retained generation) carry no Account identity.
    pub fn account_capacity(account: &str, message: impl Into<String>) -> Error {
        let mut error = Self::Capacity.error(message);
        error.local.get_or_insert_default().wait_account = Some(account.into());
        error
    }

    /// Mark a typed refusal at the router's admission preflight call site,
    /// which calls this only after proving no command was admitted for the
    /// request. Any other error passes through unmarked.
    pub fn at_preflight(mut error: Error) -> Error {
        error.admission = Self::of_parts(
            error.code.as_str(),
            error.failure_where.as_deref(),
            error.origin,
        );
        error
    }

    /// Parse a retained `command.refused` record written for a marked refusal.
    pub fn of_parts(
        code: &str,
        where_: Option<&str>,
        origin: Option<FailureOrigin>,
    ) -> Option<Self> {
        Self::ALL.into_iter().find(|refusal| {
            let (expected_code, expected_where, expected_origin, _) = refusal.parts();
            code == expected_code.as_str()
                && where_ == Some(expected_where)
                && origin == Some(expected_origin)
        })
    }

    /// The refusal marked by [`Self::at_preflight`] in this process, if any.
    /// Matching by value never counts: only the private preflight marker does.
    pub fn of(error: &Error) -> Option<Self> {
        error.admission
    }
}

/// The loss reason of a daemon restart: Swarm fences every live generation.
pub const DAEMON_RESTART_REASON: &str = "daemon_restart";

/// The loss reason for a spontaneous plugin root exit: the plugin process
/// exited without a native session terminal, so the running turn is unknown
/// and the generation is lost. The detailed drain cause stays on `source.gap`.
pub const PLUGIN_ROOT_EXITED_REASON: &str = "root_exited";

/// Location of an owned plugin process exit.
pub const PLUGIN_EXIT_WHERE: &str = "plugin.exit";

/// The loss reason for an explicit Owner/host assertion of loss. Only that
/// assertion path may record it; daemon telemetry of a spontaneous exit
/// passes its truthful cause instead.
pub const OWNER_MARKED_LOST_REASON: &str = "owner_marked_lost";

/// Default attribution for a typed loss reason. A recorded producer origin
/// takes precedence. Closure of the daemon's own control channel alone says
/// nothing about the plugin's cause of exit.
pub fn swarm_loss_location(reason: &str) -> Option<(FailureOrigin, &'static str)> {
    match reason {
        DAEMON_RESTART_REASON => Some((FailureOrigin::Swarm, "daemon.restart")),
        PLUGIN_ROOT_EXITED_REASON
        | "stream_eof_without_session_terminal"
        | "plugin_startup_exit" => Some((FailureOrigin::Harness, PLUGIN_EXIT_WHERE)),
        _ => None,
    }
}

/// Truncate to a character boundary; never splits UTF-8 mid-codepoint.
pub fn bound_chars(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// Normalize a typed failure location to a stable dotted
/// `component.phase[.detail]` lowercase ASCII path. Characters outside that
/// vocabulary fold into `_`; an empty result means the caller supplied no
/// location at all.
pub fn normalize_failure_where(where_: &str) -> String {
    let mut out = String::with_capacity(where_.len().min(MAX_FAILURE_WHERE_CHARS));
    for ch in where_.chars().take(MAX_FAILURE_WHERE_CHARS) {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() || lower == '.' || lower == '_' {
            out.push(lower);
        } else if !out.ends_with('_') && !out.is_empty() {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches(|c| c == '.' || c == '_');
    if trimmed.is_empty() {
        "unknown".to_owned()
    } else {
        trimmed.to_owned()
    }
}

// Boxed so the owning `Error.message` field stays 16 bytes.
#[allow(
    clippy::box_collection,
    reason = "The boxed error representation keeps the owning error structure small."
)]
fn deserialize_failure_message<'de, D>(
    deserializer: D,
) -> std::result::Result<Box<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let message = <String as serde::Deserialize>::deserialize(deserializer)?;
    // Keep the complete input until the owning boundary can redact it.
    Ok(message.into())
}

fn deserialize_failure_where<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Box<str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let where_: Option<String> = <Option<String> as serde::Deserialize>::deserialize(deserializer)?;
    Ok(where_.map(|where_| normalize_failure_where(&where_).into()))
}

fn deserialize_origin_evidence<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Box<str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let evidence: Option<String> =
        <Option<String> as serde::Deserialize>::deserialize(deserializer)?;
    Ok(evidence.map(Into::into))
}

/// A received wire code outside the known vocabulary.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::box_collection,
    reason = "The thin pointer keeps Error below the Result size limit."
)]
pub struct BoundedCode(Box<String>);

macro_rules! error_codes {
    ($($variant:ident => $wire:literal,)*) => {
        /// Stable error identity on the Swarm wire.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub enum ErrorCode {
            $($variant,)*
            /// Forward-compatible decoding of an older or newer peer's code.
            Unrecognized(BoundedCode),
        }

        impl ErrorCode {
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)*
                    Self::Unrecognized(code) => code.0.as_str(),
                }
            }

            /// Decode a received wire code. An overlong value is a protocol error.
            pub fn decode_wire(code: &str) -> Option<Self> {
                if code.chars().nth(MAX_FAILURE_CODE_CHARS).is_some() {
                    return None;
                }
                Some(match code {
                    $($wire => Self::$variant,)*
                    _ => Self::Unrecognized(BoundedCode(Box::new(code.to_owned()))),
                })
            }
        }
    };
}

error_codes! {
    AccountOnHold => "account_on_hold",
    AdmissionUnknown => "admission_unknown",
    AgentMissing => "agent_missing",
    AgentNotQuiescent => "agent_not_quiescent",
    AgentNotTerminal => "agent_not_terminal",
    Ahead => "ahead",
    AlreadyAbsent => "already_absent",
    AlreadyBound => "already_bound",
    AlreadyExists => "already_exists",
    ApiError => "api_error",
    ArchiveCollision => "archive_collision",
    ArtifactRootForeign => "artifact_root_foreign",
    ArtifactRootHasDescendants => "artifact_root_has_descendants",
    AssignmentBound => "assignment_bound",
    AssignmentOccupied => "assignment_occupied",
    AuditStopUnknown => "audit_stop_unknown",
    AuthRejected => "auth_rejected",
    AuthRequired => "auth_required",
    AuthenticationFailed => "authentication_failed",
    BackupIntegrity => "backup_integrity",
    BackupTimeout => "backup_timeout",
    BadState => "bad_state",
    BranchAbsent => "branch_absent",
    BranchCheckedOut => "branch_checked_out",
    BranchDeleteRefused => "branch_delete_refused",
    BranchReadFailed => "branch_read_failed",
    BriefRequiresInclude => "brief_requires_include",
    BriefSettling => "brief_settling",
    Busy => "busy",
    Cancelled => "cancelled",
    Capacity => "capacity",
    CapacityUnavailable => "capacity_unavailable",
    CheckOutputLimit => "check_output_limit",
    CheckSpawnRetryable => "check_spawn_retryable",
    CheckTimeout => "check_timeout",
    CheckUnrunnable => "check_unrunnable",
    CheckpointOutcomeUnrecorded => "checkpoint_outcome_unrecorded",
    ChildCleanupRebound => "child_cleanup_rebound",
    ChildCompletionOnly => "child_completion_only",
    ChildNotQuiescent => "child_not_quiescent",
    ClaimLimit => "claim_limit",
    CleanupDisabled => "cleanup_disabled",
    CleanupNoticeFailed => "cleanup_notice_failed",
    CleanupRefused => "cleanup_refused",
    CleanupStartupSweepPending => "cleanup_startup_sweep_pending",
    CloudCredentialError => "cloud_credential_error",
    CloudMcpAlreadyRunning => "cloud_mcp_already_running",
    CloudMcpCleanup => "cloud_mcp_cleanup",
    CloudMcpConfig => "cloud_mcp_config",
    CloudMcpEnvironment => "cloud_mcp_environment",
    CloudMcpHttpExit => "cloud_mcp_http_exit",
    CloudMcpReadyRead => "cloud_mcp_ready_read",
    CloudMcpReadyTimeout => "cloud_mcp_ready_timeout",
    CloudMcpSpawn => "cloud_mcp_spawn",
    CloudMcpStopped => "cloud_mcp_stopped",
    CloudMcpTaskFailed => "cloud_mcp_task_failed",
    CloudMcpTunnelExit => "cloud_mcp_tunnel_exit",
    CompactionLifecycleUnconfirmed => "compaction_lifecycle_unconfirmed",
    CompactionReadbackUnconfirmed => "compaction_readback_unconfirmed",
    ConfigError => "config_error",
    Conflict => "conflict",
    ConnectionTaskFailed => "connection_task_failed",
    ContentNotAtTip => "content_not_at_tip",
    ContentUnavailable => "content_unavailable",
    Corrupt => "corrupt",
    CursorMismatch => "cursor_mismatch",
    CustodyUnproven => "custody_unproven",
    DaemonPanicked => "daemon.panicked",
    DaemonAlreadyRunning => "daemon_already_running",
    DaemonLockHeld => "daemon_lock_held",
    DaemonLogBusy => "daemon_log_busy",
    DaemonLogIo => "daemon_log_io",
    DaemonMetadata => "daemon_metadata",
    DaemonUpdateInProgress => "daemon_update_in_progress",
    DataDirUnavailable => "data_dir_unavailable",
    DependencyProtected => "dependency_protected",
    DesktopBusy => "desktop_busy",
    Dirty => "dirty",
    EventBusClosed => "event bus closed",
    ExternalHardLink => "external_hard_link",
    Failed => "failed",
    FanoutLimit => "fanout_limit",
    FetchFailed => "fetch_failed",
    FrameTooLarge => "frame_too_large",
    GitCleanupUnconfirmed => "git_cleanup_unconfirmed",
    GitLeafFenceUnavailable => "git_leaf_fence_unavailable",
    GitListingLimit => "git_listing_limit",
    HandedOff => "handed_off",
    HandoffUnavailable => "handoff_unavailable",
    HardLink => "hard_link",
    HardLinkUnverified => "hard_link_unverified",
    HarnessCheckFailed => "harness_check_failed",
    HarnessContractMismatch => "harness_contract_mismatch",
    HarnessError => "harness_error",
    HarnessVendor => "harness_vendor",
    HistoryGap => "history_gap",
    IdConflict => "id_conflict",
    IdExpired => "id_expired",
    IdentityChanged => "identity_changed",
    InsufficientDiskSpace => "insufficient_disk_space",
    InsufficientSpace => "insufficient_space",
    Internal => "internal",
    Interrupted => "interrupted",
    Invalid => "invalid",
    InvalidArgument => "invalid_argument",
    InvalidBranch => "invalid_branch",
    InvalidCursor => "invalid_cursor",
    InvalidDaemonLock => "invalid_daemon_lock",
    InvalidDaemonMetadata => "invalid_daemon_metadata",
    InvalidDataDir => "invalid_data_dir",
    InvalidDataDirSelection => "invalid_data_dir_selection",
    InvalidEndpoint => "invalid_endpoint",
    InvalidFrame => "invalid_frame",
    InvalidLogPath => "invalid_log_path",
    InvalidOwnerToken => "invalid_owner_token",
    InvalidRemote => "invalid_remote",
    InvalidReply => "invalid_reply",
    InvalidRequest => "invalid_request",
    InvalidResponse => "invalid_response",
    InvalidStore => "invalid_store",
    InventoryTimeout => "inventory_timeout",
    Io => "io",
    IoError => "io_error",
    IpcAccept => "ipc_accept",
    IpcAcceptExhausted => "ipc_accept_exhausted",
    IpcBind => "ipc_bind",
    IpcDecode => "ipc_decode",
    IpcEof => "ipc_eof",
    IpcFrameOversized => "ipc_frame_oversized",
    IpcRead => "ipc_read",
    IpcWrite => "ipc_write",
    JsonEncode => "json_encode",
    LaunchNotReady => "launch_not_ready",
    LegacyProjectWriters => "legacy_project_writers",
    MailboxFull => "mailbox_full",
    ManagerStopRequired => "manager_stop_required",
    ManualOnly => "manual_only",
    ManualTags => "manual_tags",
    MaxOutputTokens => "max_output_tokens",
    MergeCheckFailed => "merge_check_failed",
    MergeProofUnavailable => "merge_proof_unavailable",
    MergeScanDeadline => "merge_scan_deadline",
    MergeScanLimit => "merge_scan_limit",
    ModelCatalogueChanged => "model_catalogue_changed",
    ModelMismatch => "model_mismatch",
    ModelNotFound => "model_not_found",
    ModelOutsideLaunchBounds => "model_outside_launch_bounds",
    ModelUnavailable => "model_unavailable",
    MonitorShutdownIncomplete => "monitor_shutdown_incomplete",
    MonitorSupervisorFailed => "monitor_supervisor_failed",
    NativeArchiveFailed => "native_archive_failed",
    NativeArchiveRefused => "native_archive_refused",
    NativeDeleteFailed => "native_delete_failed",
    NativeDeleteRefused => "native_delete_refused",
    NativeCompactionError => "native_compaction_error",
    NativeCompactionReply => "native_compaction_reply",
    NativeControlError => "native_control_error",
    NativeCreate => "native_create",
    NativeEncode => "native_encode",
    NativeEndpointExited => "native_endpoint_exited",
    NativeFailure => "native_failure",
    NativeModelUnavailable => "native_model_unavailable",
    NativeNotDispatched => "native_not_dispatched",
    NativeProcess => "native_process",
    NativeProtocol => "native_protocol",
    NativeReadback => "native_readback",
    NativeRejected => "native_rejected",
    NativeScopeUnverified => "native_scope_unverified",
    NativeSessionBroken => "native_session_broken",
    NativeSessionForeign => "native_session_foreign",
    NativeSessionKept => "native_session_kept",
    NativeSpawn => "native_spawn",
    NativeSpawnRefused => "native_spawn_refused",
    NativeStartFailed => "native_start_failed",
    NestedDaemonLock => "nested_daemon_lock",
    NoDefaultBranch => "no_default_branch",
    NoMatch => "no_match",
    NoNativeArchive => "no_native_archive",
    NoNativeDelete => "no_native_delete",
    NoUpstreamRemote => "no_upstream_remote",
    NotAllowed => "not_allowed",
    NotExpired => "not_expired",
    NotFound => "not_found",
    OauthOrgNotAllowed => "oauth_org_not_allowed",
    OncePerDuplicate => "once_per_duplicate",
    OperatorBusy => "operator_busy",
    OutputTooLarge => "output_too_large",
    OutsideManagedRoot => "outside_managed_root",
    Overloaded => "overloaded",
    OwnedRootScanStale => "owned_root_scan_stale",
    OwnerHold => "owner_hold",
    OwnerInput => "owner_input",
    OwnerReviewRequired => "owner_review_required",
    OwnerRulesUnavailable => "owner_rules_unavailable",
    OwnershipRoot => "ownership_root",
    OwnershipRootUnverified => "ownership_root_unverified",
    PendingWriteGuard => "pending_write_guard",
    PlatformAcl => "platform_acl",
    PlatformIo => "platform_io",
    PlatformUnsupported => "platform_unsupported",
    PluginRuntime => "plugin_runtime",
    PriorCleanupAttempt => "prior_cleanup_attempt",
    ProcessCustodyChanged => "process_custody_changed",
    ProcessCustodyConflict => "process_custody_conflict",
    ProcessCustodyForeign => "process_custody_foreign",
    ProcessCustodyLive => "process_custody_live",
    ProcessCustodyUnknown => "process_custody_unknown",
    ProcessCustodyUnproven => "process_custody_unproven",
    ProcessCustodyUnrecorded => "process_custody_unrecorded",
    ProcessGone => "process_gone",
    ProcessHandleUnavailable => "process_handle_unavailable",
    ProcessIdentity => "process_identity",
    ProcessIdentityUnsupported => "process_identity_unsupported",
    ProcessNestedJob => "process_nested_job",
    ProcessObservation => "process_observation",
    ProcessPipes => "process_pipes",
    ProcessRegistration => "process_registration",
    ProcessResumeFailed => "process_resume_failed",
    ProfileError => "profile_error",
    ProjectInUse => "project_in_use",
    ProjectPathPresent => "project_path_present",
    ProjectPathUnverified => "project_path_unverified",
    ProjectTransferChildCleanupBlocked => "project_transfer_child_cleanup_blocked",
    ProtectedContent => "protected_content",
    ProviderHeld => "provider_held",
    ProviderProbeArtifactUnknown => "provider_probe_artifact_unknown",
    ProviderRouteWithheld => "provider_route_withheld",
    ProviderUnauthorized => "provider_unauthorized",
    QuotaExhausted => "quota_exhausted",
    QuotaReserve => "quota_reserve",
    QuotaUnavailable => "quota_unavailable",
    QuotaUnknown => "quota_unknown",
    RateLimit => "rate_limit",
    RateLimited => "rate_limited",
    ReadOnlyStand => "read_only_stand",
    ReadbackUnavailable => "readback_unavailable",
    Registered => "registered",
    Rejected => "rejected",
    Released => "released",
    RemoteCheckFailed => "remote_check_failed",
    RemoteDeleteFailed => "remote_delete_failed",
    RemoteTransportUnsupported => "remote_transport_unsupported",
    Removed => "removed",
    RepositoryBusy => "repository_busy",
    RestartBusy => "restart_busy",
    RestartWatchdog => "restart_watchdog",
    ResumeEffortUnverified => "resume_effort_unverified",
    ResumeModelUnbound => "resume_model_unbound",
    ResumeRejected => "resume_rejected",
    RetentionAge => "retention_age",
    RollbackHeld => "rollback_held",
    RoutingUnavailable => "routing_unavailable",
    RpcError => "rpc_error",
    RpcResponseWriteFailed => "rpc_response_write_failed",
    RuleActionBindingInvalid => "rule_action_binding_invalid",
    RuleKeyUnavailable => "rule_key_unavailable",
    ScopeConflict => "scope_conflict",
    ScopeMismatch => "scope_mismatch",
    ScopeUnverified => "scope_unverified",
    SecretInConfig => "secret_in_config",
    SecretInPayload => "secret_in_payload",
    ServerError => "server_error",
    SetupInputChanged => "setup_input_changed",
    SidecarExists => "sidecar_exists",
    SkillUnavailable => "skill_unavailable",
    SourceIntegrity => "source_integrity",
    StaleAssignment => "stale_assignment",
    StaleCursor => "stale_cursor",
    StaleGeneration => "stale_generation",
    StaleGoal => "stale_goal",
    StaleItem => "stale_item",
    StaleRevision => "stale_revision",
    StaleRound => "stale_round",
    StaleSubject => "stale_subject",
    StaleTurn => "stale_turn",
    StaleWorkspace => "stale_workspace",
    StandCodexLoginUnsupported => "stand_codex_login_unsupported",
    StandCustodyUnsettled => "stand_custody_unsettled",
    StandExists => "stand_exists",
    StandExternalRetained => "stand_external_retained",
    StandNotExpired => "stand_not_expired",
    StandNotOwned => "stand_not_owned",
    StandOwnerUnknown => "stand_owner_unknown",
    StandScratchRetained => "stand_scratch_retained",
    StandUnprovenExit => "stand_unproven_exit",
    StandWorkspaceRetained => "stand_workspace_retained",
    StartRefused => "start_refused",
    StdinParse => "stdin_parse",
    StdinRead => "stdin_read",
    StdoutWrite => "stdout_write",
    Stopped => "stopped",
    Suppressed => "suppressed",
    SwitchBudgetUnavailable => "switch_budget_unavailable",
    TaskCancelled => "task_cancelled",
    TaskPanicked => "task_panicked",
    Timeout => "timeout",
    TrackedContent => "tracked_content",
    TransferInProgress => "transfer_in_progress",
    TransitionNotAllowed => "transition_not_allowed",
    TransportClosed => "transport_closed",
    TransportWrite => "transport_write",
    Unavailable => "unavailable",
    UnconfirmedTurn => "unconfirmed_turn",
    Unknown => "unknown",
    UnknownModel => "unknown_model",
    Unmerged => "unmerged",
    Unproven => "unproven",
    UnregisteredWorktree => "unregistered_worktree",
    UnsafeCleanupRoot => "unsafe_cleanup_root",
    UnsafeDataDir => "unsafe_data_dir",
    UnsafeIpcEndpoint => "unsafe_ipc_endpoint",
    UnsafePrivateFile => "unsafe_private_file",
    Unsupported => "unsupported",
    UnsupportedEffort => "unsupported_effort",
    UnsupportedPlatform => "unsupported_platform",
    UnsupportedProtocolVersion => "unsupported_protocol_version",
    UnverifiedStore => "unverified_store",
    VersionConflict => "version_conflict",
    WakeCancelPending => "wake_cancel_pending",
    WorkerCancelled => "worker_cancelled",
    WorkerExited => "worker_exited",
    WorkerPanicked => "worker_panicked",
    WorkerSupervisorFailed => "worker_supervisor_failed",
    WorkerTaskFailed => "worker_task_failed",
    WorkerTaskMissing => "worker_task_missing",
    WorkspaceBorrowed => "workspace_borrowed",
    WorkspaceBranchOtherAgent => "workspace_branch_other_agent",
    WorkspaceBranchPreserved => "workspace_branch_preserved",
    WorkspaceBranchUnattributed => "workspace_branch_unattributed",
    WorkspaceCommits => "workspace_commits",
    WorkspaceHasBorrowers => "workspace_has_borrowers",
    WorkspacePathBound => "workspace_path_bound",
    WorkspaceRecoveryTaskFailed => "workspace_recovery_task_failed",
    WorkspaceUnavailable => "workspace_unavailable",
    WorktreeAttached => "worktree_attached",
    WorktreeLocked => "worktree_locked",
    WorktreePresent => "worktree_present",
    WorktreeRemoveRefused => "worktree_remove_refused",
    WorktreeRootForeign => "worktree_root_foreign",
    WriteFailed => "write_failed",
}

impl ErrorCode {
    /// The inputs changed. Re-read them before retrying the operation.
    pub fn is_stale(&self) -> bool {
        matches!(
            self,
            Self::StaleAssignment
                | Self::StaleCursor
                | Self::StaleGeneration
                | Self::StaleGoal
                | Self::StaleItem
                | Self::StaleRevision
                | Self::StaleRound
                | Self::StaleSubject
                | Self::StaleTurn
                | Self::StaleWorkspace
                | Self::VersionConflict
        )
    }

    /// Can a controller try again with the same inputs? Unknown codes,
    /// including those from a newer peer, retry.
    /// This never authorizes repeating an effect whose outcome is unknown.
    pub fn is_transient(&self) -> bool {
        !matches!(
            self,
            Self::BadState
                | Self::BriefRequiresInclude
                | Self::Conflict
                | Self::FrameTooLarge
                | Self::HandedOff
                | Self::IdConflict
                | Self::IdExpired
                | Self::IdentityChanged
                | Self::Invalid
                | Self::ModelOutsideLaunchBounds
                | Self::NotAllowed
                | Self::NotFound
                | Self::OutputTooLarge
                | Self::ProfileError
                | Self::SecretInPayload
                | Self::SourceIntegrity
                | Self::StaleAssignment
                | Self::StaleGeneration
                | Self::StaleItem
                | Self::StaleRevision
                | Self::StaleSubject
                | Self::TransitionNotAllowed
                | Self::Unsupported
                | Self::VersionConflict
        )
    }
}

impl Display for ErrorCode {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for ErrorCode {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ErrorCode {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let code = String::deserialize(deserializer)?;
        Self::decode_wire(&code).ok_or_else(|| {
            serde::de::Error::custom(format_args!(
                "error code exceeds {MAX_FAILURE_CODE_CHARS} Unicode scalar values"
            ))
        })
    }
}

impl schemars::JsonSchema for ErrorCode {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ErrorCode".into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <String as schemars::JsonSchema>::json_schema(generator)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RpcErrorCode {
    number: i64,
    protocol_reply: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct LocalErrorDetails {
    rpc_code: Option<RpcErrorCode>,
    wait_account: Option<Box<str>>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize)]
// Boxed cold payloads keep `Error` below 128 bytes so every
// `Result<_, Error>` passes `clippy::result_large_err`; the extra
// allocation only happens on the error path. See
// `error_stays_small_enough_for_result_err`.
#[allow(
    clippy::box_collection,
    reason = "The boxed error representation keeps the owning error structure small."
)]
pub struct Error {
    pub code: ErrorCode,
    #[serde(deserialize_with = "deserialize_failure_message")]
    pub message: Box<String>,
    #[serde(default, deserialize_with = "diagnostics::deserialize_diagnostics")]
    #[schemars(skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Box<Vec<StderrDiagnostic>>,
    #[serde(default)]
    #[schemars(skip_serializing_if = "Option::is_none")]
    pub details: Option<Box<InvalidParam>>,
    /// Typed admission refusal; also used by desktop routing readback.
    #[serde(default)]
    #[schemars(skip_serializing_if = "Option::is_none")]
    pub routing: Option<Box<RoutingDecision>>,
    /// Typed failure location: stable dotted `component.phase[.detail]`
    /// path (for example `router.dispatch.profile_store`,
    /// `plugin.opencode.start.auth_list`,
    /// `store.dispatch.workspace_gate`). Present on rejections, failures and
    /// unknown outcomes; absent on success paths. Schema-owned vocabulary
    /// only: never a secret, parameter, prompt or model output.
    #[serde(
        default,
        deserialize_with = "deserialize_failure_where",
        rename = "where"
    )]
    #[schemars(skip_serializing_if = "Option::is_none")]
    pub failure_where: Option<Box<str>>,
    /// Where the failure originates, with the evidence for it.
    #[serde(default)]
    #[schemars(skip_serializing_if = "Option::is_none")]
    pub origin: Option<FailureOrigin>,
    /// Bounded, redacted evidence for `origin`: a doc section reference for
    /// `harness_contract_mismatch`, a structured provider class detail for
    /// `provider`, or a note naming the missing evidence for `unknown`.
    /// Never a secret, parameter, prompt or model output.
    #[serde(default, deserialize_with = "deserialize_origin_evidence")]
    #[schemars(skip_serializing_if = "Option::is_none")]
    pub origin_evidence: Option<Box<str>>,
    /// Captured process exit when the failure is a process exit: the
    /// harness or plugin exit code plus the Windows NTSTATUS hex for crash
    /// statuses. Recorded with the stderr tail on `agent.lost`/`agent.failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<Box<i64>>,
    /// Windows NTSTATUS hex for crash statuses (for example `0xC0000005`).
    /// See [`ProcessExit`] for the heuristic.
    #[serde(
        default,
        deserialize_with = "deserialize_ntstatus",
        skip_serializing_if = "Option::is_none"
    )]
    pub ntstatus: Option<Box<str>>,
    /// Private, in-process only: set solely by [`AdmissionRefusal::at_preflight`] at
    /// the preflight call site. Never serialized, deserialized or settable by
    /// value, so a later error with the same code/where/origin never counts.
    #[serde(skip)]
    #[schemars(skip)]
    admission: Option<AdmissionRefusal>,
    #[serde(skip)]
    #[schemars(skip)]
    local: Option<Box<LocalErrorDetails>>,
    /// In-process evidence from a storage driver. A retained or remote error
    /// with the same code and location cannot fault a live writer.
    #[serde(skip)]
    #[schemars(skip)]
    persistence_failure: bool,
}

/// Parameter diagnostics contain schema-owned names/expectations, never values.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvalidParam {
    pub field: String,
    #[serde(deserialize_with = "deserialize_expected_schema")]
    pub expected: serde_json::Value,
}

fn deserialize_expected_schema<'de, D>(
    deserializer: D,
) -> std::result::Result<serde_json::Value, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    let schema = match value {
        serde_json::Value::Object(_) => value,
        serde_json::Value::String(text) => match serde_json::from_str::<serde_json::Value>(&text) {
            Ok(schema @ serde_json::Value::Object(_)) => schema,
            _ => serde_json::json!({ "description": text }),
        },
        _ => return Err(serde::de::Error::custom("expected a field schema object")),
    };
    Ok(bound_invalid_param_schema(schema))
}

fn bound_invalid_param_schema(schema: serde_json::Value) -> serde_json::Value {
    const MAX_EXPECTED_SCHEMA_BYTES: usize = 512;
    if !schema.is_object()
        || serde_json::to_vec(&schema).map_or(true, |bytes| bytes.len() > MAX_EXPECTED_SCHEMA_BYTES)
    {
        serde_json::json!({ "description": "Use api.help for the field constraints." })
    } else {
        schema
    }
}

/// Failure location for retrying the same operation while the Store recovers.
pub const STORE_WRITER_RECOVERING: &str = "store.writer_recovering";

impl Error {
    pub fn windows_nested_job() -> Self {
        Self::new(
            ErrorCode::ProcessNestedJob,
            "Windows Job containment prevents Swarm from establishing independent process custody. Start the daemon from a terminal outside the enclosing Job, then retry.",
        )
        .with_where("platform.windows.job")
    }

    /// A bounded, schema-owned field path and expectation; never a rejected value.
    pub fn invalid_field(field: impl Into<String>, expected: impl Into<String>) -> Self {
        Self::new(ErrorCode::Invalid, "invalid parameters").with_field(field, expected)
    }

    /// Attach a compact JSON Schema fragment to a field error.
    pub fn invalid_field_schema(field: impl Into<String>, expected: serde_json::Value) -> Self {
        Self::new(ErrorCode::Invalid, "invalid parameters").with_field_schema(field, expected)
    }

    /// Explain the ULID format and the MCP omission rule for mutation IDs.
    pub fn invalid_mutation_id() -> Self {
        let mut error = Self::invalid_field(
            "params.id",
            "ULID (26 uppercase Crockford base32 characters); omit id on MCP and the server mints one, or mint a fresh ULID for a new write",
        );
        *error.message = "params.id must be a canonical uppercase Crockford ULID".to_owned();
        error
    }

    pub fn with_field(self, field: impl Into<String>, expected: impl Into<String>) -> Self {
        let description: String = expected.into().chars().take(400).collect();
        self.with_field_schema(field, serde_json::json!({ "description": description }))
    }

    pub fn with_field_schema(
        mut self,
        field: impl Into<String>,
        expected: serde_json::Value,
    ) -> Self {
        let field: String = field.into().chars().take(256).collect();
        let expected = bound_invalid_param_schema(expected);
        self.message = if self.code == ErrorCode::Invalid {
            format!("invalid parameter: {field}").into()
        } else {
            format!("{}: {field}", self.code).into()
        };
        self.details = Some(Box::new(InvalidParam { field, expected }));
        self
    }

    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into().into(),
            diagnostics: Box::default(),
            details: None,
            routing: None,
            exit_code: None,
            ntstatus: None,
            failure_where: None,
            origin: None,
            origin_evidence: None,
            admission: None,
            local: None,
            persistence_failure: false,
        }
    }

    /// Only a local Account capacity check can supply a launch wait.
    pub fn wait_account(&self) -> Option<&str> {
        self.local.as_ref()?.wait_account.as_deref()
    }

    pub fn with_persistence_failure(mut self) -> Self {
        self.persistence_failure = true;
        self
    }

    pub fn is_persistence_failure(&self) -> bool {
        self.persistence_failure
    }

    /// Retain the numeric JSON-RPC error alongside the received semantic code.
    /// A remote number does not select the response code for another request.
    pub fn with_received_rpc_code(mut self, number: i64) -> Self {
        self.local.get_or_insert_with(Default::default).rpc_code = Some(RpcErrorCode {
            number,
            protocol_reply: false,
        });
        self
    }

    /// Carry a locally selected JSON-RPC protocol reply code to its encoder.
    pub fn with_protocol_reply_code(mut self, number: i64) -> Self {
        self.local.get_or_insert_with(Default::default).rpc_code = Some(RpcErrorCode {
            number,
            protocol_reply: true,
        });
        self
    }

    /// Numeric code of a decoded peer error, never set by a local transport failure.
    pub fn received_rpc_code(&self) -> Option<i64> {
        self.local
            .as_ref()?
            .rpc_code
            .as_ref()
            .filter(|code| !code.protocol_reply)
            .map(|code| code.number)
    }

    pub fn protocol_reply_code(&self) -> Option<i64> {
        self.local
            .as_ref()?
            .rpc_code
            .as_ref()
            .filter(|code| code.protocol_reply)
            .map(|code| code.number)
    }

    /// Attach a typed failure location. The path is normalized to a stable
    /// dotted `component.phase[.detail]` vocabulary.
    pub fn with_where(mut self, where_: impl Into<String>) -> Self {
        self.failure_where = Some(normalize_failure_where(&where_.into()).into());
        self
    }

    /// Attach the failure origin with its evidence. Evidence must already be
    /// schema-owned vocabulary or a bounded observed-frame summary;
    /// [`Self::sanitized`] applies the [`SecretPolicy`] backstop at the
    /// boundary. Keep the complete evidence until redaction; serialization
    /// independently enforces the wire bound.
    pub fn with_origin(mut self, origin: FailureOrigin, evidence: impl Into<String>) -> Self {
        self.origin = Some(origin);
        self.origin_evidence = Some(evidence.into().into());
        self
    }

    /// A failure the native harness caused: crashed or exited process, native
    /// error frame, refused method, or unexpected/missing frame. `observed`
    /// is a bounded summary of the observed frame (method, direction, size,
    /// error class), never frame content.
    pub fn harness(harness: &str, where_: &str, observed: impl Into<String>) -> Self {
        Self::new(
            ErrorCode::HarnessError,
            format!("{harness} failed before reporting a usable result"),
        )
        .with_where(where_)
        .with_origin(FailureOrigin::Harness, observed.into())
    }

    /// The narrow contract-mismatch case: observed native behavior
    /// contradicts the documented contract in `docs/harnesses/<h>.md`.
    /// `doc` names the section (for example
    /// `docs/harnesses/muse.md#steer`); `observed` summarizes the offending
    /// frame in bounded, redacted form, never its content.
    pub fn harness_contract_mismatch(
        harness: &str,
        where_: &str,
        doc: &str,
        observed: impl Into<String>,
    ) -> Self {
        let doc = doc.chars().take(128).collect::<String>();
        let observed = observed.into();
        Self::new(
            ErrorCode::HarnessContractMismatch,
            format!("{harness} contradicted its documented contract"),
        )
        .with_where(where_)
        .with_origin(
            FailureOrigin::HarnessContractMismatch,
            format!("{doc}: {observed}"),
        )
    }

    /// A failure the model provider behind the harness caused, mapped from a
    /// structured native error signal only (never guessed from free text).
    /// `class` is the [`crate::ProviderRestrictionKind`] vocabulary (`rate_limit`,
    /// `quota`, `auth`, `model_removed`); `detail` carries the structured
    /// signal (harness name, status or error class, retry hint).
    pub fn provider(
        class: crate::ProviderRestrictionKind,
        where_: &str,
        detail: impl Into<String>,
    ) -> Self {
        let code = match class {
            crate::ProviderRestrictionKind::RateLimit => ErrorCode::RateLimited,
            crate::ProviderRestrictionKind::Quota => ErrorCode::QuotaExhausted,
            crate::ProviderRestrictionKind::Auth => ErrorCode::ProviderUnauthorized,
            crate::ProviderRestrictionKind::ModelRemoved => ErrorCode::ModelUnavailable,
            crate::ProviderRestrictionKind::ModelMismatch => ErrorCode::ModelMismatch,
            crate::ProviderRestrictionKind::Breaker => ErrorCode::ProviderHeld,
            crate::ProviderRestrictionKind::Outage => ErrorCode::ProviderHeld,
        };
        Self::new(
            code,
            format!(
                "model provider {verb} the request",
                verb = match class {
                    crate::ProviderRestrictionKind::RateLimit => "rate-limited",
                    crate::ProviderRestrictionKind::Quota => "refused for quota",
                    crate::ProviderRestrictionKind::Auth => "rejected the credentials for",
                    crate::ProviderRestrictionKind::ModelRemoved =>
                        "no longer serves the model for",
                    crate::ProviderRestrictionKind::ModelMismatch => "changed the model for",
                    crate::ProviderRestrictionKind::Breaker => "held the route for",
                    crate::ProviderRestrictionKind::Outage => "could not serve the request for",
                }
            ),
        )
        .with_where(where_)
        .with_origin(FailureOrigin::Provider, detail.into())
    }

    /// Attach a captured process exit. Numbers only: exit codes and crash
    /// statuses carry no secrets, parameters, prompts or model output.
    pub fn with_exit(mut self, code: Option<i32>) -> Self {
        let exit = ProcessExit::from_code(code);
        self.exit_code = exit.exit_code.map(Box::new);
        self.ntstatus = exit.ntstatus;
        self
    }

    /// Redact the message, origin evidence and stderr tails with the caller
    /// policy and re-apply every bound. `where` is already restricted
    /// vocabulary; it is normalized, never redacted. Call at the trust
    /// boundary before persisting an outcome, event or log record.
    pub fn sanitized(mut self, policy: &SecretPolicy) -> Self {
        self.message = bound_chars(
            &policy.redact_text(&self.message),
            MAX_FAILURE_MESSAGE_CHARS,
        )
        .into();
        if let Some(evidence) = self.origin_evidence.take() {
            self.origin_evidence = Some(
                bound_chars(
                    &policy.redact_text(&evidence),
                    MAX_FAILURE_ORIGIN_EVIDENCE_CHARS,
                )
                .into(),
            );
        }
        if let Some(where_) = self.failure_where.take() {
            self.failure_where = Some(normalize_failure_where(&where_).into());
        }
        for diagnostic in self.diagnostics.iter_mut() {
            diagnostic.snapshot.text = policy.redact_text(&diagnostic.snapshot.text);
        }
        self.bound_diagnostics();
        self
    }

    /// The failure origin, defaulting to `unknown` when no site classified
    /// it. Unknown origins must say what evidence is missing.
    pub fn origin_or_unknown(&self) -> FailureOrigin {
        self.origin.unwrap_or(FailureOrigin::Unknown)
    }

    /// Attach an already-sanitized tail, retaining the other stderr source.
    pub fn with_stderr(mut self, source: StderrSource, snapshot: StderrSnapshot) -> Self {
        let snapshot = snapshot.bounded();
        if let Some(existing) = self
            .diagnostics
            .iter_mut()
            .find(|tail| tail.source == source)
        {
            existing.snapshot = snapshot;
        } else {
            self.diagnostics.push(StderrDiagnostic { source, snapshot });
        }
        self.bound_diagnostics();
        self
    }

    pub fn with_code(mut self, code: ErrorCode) -> Self {
        self.code = code;
        self.bound_diagnostics();
        self
    }

    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        // Trusted caller text replaces the message verbatim, like HEAD:
        // callers pass bounded or arbitrary native text and the 64 KiB wire
        // cap is enforced at encode and persist boundaries, not here.
        self.message = message.into().into();
        self.bound_diagnostics();
        self
    }

    fn bound_diagnostics(&mut self) {
        let budget = error_diagnostic_budget(self.code.as_str(), &self.message);
        bound_stderr_diagnostics(&mut self.diagnostics, budget);
    }
}

fn error_diagnostic_budget(code: &str, message: &str) -> usize {
    let base = serde_json::json!({"code": code, "message": message});
    let base_bytes = serde_json::to_vec(&base).map_or(usize::MAX, |bytes| bytes.len());
    (64 * 1024_usize)
        .saturating_sub(base_bytes.saturating_add(",\"diagnostics\":".len()))
        .min(MAX_STDERR_DIAGNOSTIC_BYTES)
}

impl Serialize for Error {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct WireError<'a> {
            code: &'a str,
            message: &'a str,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            diagnostics: Vec<StderrDiagnostic>,
            #[serde(skip_serializing_if = "Option::is_none")]
            details: Option<InvalidParam>,
            #[serde(skip_serializing_if = "Option::is_none")]
            routing: Option<&'a RoutingDecision>,
            #[serde(rename = "where", skip_serializing_if = "Option::is_none")]
            failure_where: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            origin: Option<FailureOrigin>,
            #[serde(skip_serializing_if = "Option::is_none")]
            origin_evidence: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            exit_code: Option<i64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            ntstatus: Option<String>,
        }
        // Re-apply every bound at the wire so a hand-built struct literal
        // can never exceed the 64 KiB encoded error.
        let code = self.code.as_str();
        let message = bound_chars(&self.message, MAX_FAILURE_MESSAGE_CHARS);
        let ntstatus = self
            .ntstatus
            .as_deref()
            .map(|ntstatus| bound_chars(ntstatus, MAX_NTSTATUS_CHARS));
        let failure_where = self.failure_where.as_deref().map(normalize_failure_where);
        let origin_evidence = self
            .origin_evidence
            .as_deref()
            .map(|evidence| bound_chars(evidence, MAX_FAILURE_ORIGIN_EVIDENCE_CHARS));
        let mut diagnostics = (*self.diagnostics).clone();
        bound_stderr_diagnostics(&mut diagnostics, error_diagnostic_budget(code, &message));
        WireError {
            code,
            message: &message,
            diagnostics,
            failure_where,
            origin: self.origin,
            origin_evidence,
            exit_code: self.exit_code.as_deref().copied(),
            ntstatus,
            details: self.details.as_ref().map(|detail| InvalidParam {
                field: detail.field.chars().take(256).collect(),
                expected: bound_invalid_param_schema(detail.expected.clone()),
            }),
            routing: self.routing.as_deref(),
        }
        .serialize(serializer)
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

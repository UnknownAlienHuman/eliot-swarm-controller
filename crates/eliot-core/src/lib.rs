#![forbid(unsafe_code)]

pub mod api;
pub mod limits;
pub mod liveness;
pub mod requests;
pub mod rpc;

pub use api::{
    DEFAULT_GIT_FETCH_TIMEOUT_MS, DEFAULT_GIT_INTEGRATE_TIMEOUT_MS, FrozenGitFetch,
    FrozenGitIntegrate, GitFetchDefinitionArgs, GitFetchOutcome, GitIntegrateDefinitionArgs,
    GitIntegrateOutcome,
};

mod agent_start;
mod background_wake;
mod canonical;
mod command;
mod context;
mod diagnostics;
mod harness_check;
mod ids;
mod mcp_policy;
mod naming;
mod native_child;
mod native_data;
mod native_store;
mod observe;
mod presentation;
mod remote_call;
mod restart;
mod routing;
mod secrets;
mod source_handoff;
mod task_execution;
mod verbatim;

pub use agent_start::{
    AgentStartParams, RuntimeDeadlines, TaskAttemptInitialSendParams, TaskAttemptStartParams,
    TaskCorrectionBinding, TaskInputCorrections, TaskNativeSession, TaskRevisionAck,
    TaskRevisionChangedParams, TaskSendConfig, task_revision_digest,
};
pub use api::native_profile::CyberAccessProgram;
pub use background_wake::{
    BACKGROUND_SERVER_TOPIC, BACKGROUND_WAKE_AMBIGUOUS_TAIL, BACKGROUND_WAKE_NOTE_KIND,
    BACKGROUND_WAKE_PRINCIPAL, ConfiguredMcpServer, DEFAULT_BACKGROUND_WAKE_MAX_WAIT_SECS,
    MAX_BACKGROUND_WAKE_COMMAND_BYTES, MAX_BACKGROUND_WAKE_MAX_WAIT_SECS,
    MAX_BACKGROUND_WAKE_OUTPUT_TAIL_BYTES, NATIVE_WAKE_SCOPE_PROCESS_TREE,
    NATIVE_WAKE_SCOPE_TOOL_PROCESS, extract_configured_mcp_servers,
    format_background_wake_note_body, is_harness_owned_process, redact_secret_shapes,
};
pub use canonical::{canonical_json_sha256, fnv1a64, hex_digest, is_lowercase_hex};
pub use command::{
    CommandText, CommandVerb, ConfigureCommandArgs, ResumeCommandArgs, ResumeContinuationArgs,
    StopCommandArgs, classify_dispatched_error, command_transition_allowed,
    handoff_brief_resolution_allowed, is_attachment_verb, is_coordination_verb,
    is_deterministic_pre_admission_rejection, is_request_reply_verb, is_start_verb,
    is_user_event_verb, validate_command_id, validate_persisted_command_text_len,
    workspace_preparation_transition_allowed,
};
pub use context::{
    ContextEditPath, ContextItem, ContextNoteCounters, ContextOutcome, ContextWaitRequest,
    InjectArgs, InjectPoint, MAX_CONTEXT_EDIT_PATH_BYTES, RetainedInjectArgs, ReviewWorktreeState,
    STEER_DELIVERY_FIELD, TrustedReviewLabels, decode_retained_inject_args, turn_started_data,
};
pub use diagnostics::{
    CompactionFailure, CompactionFailureStage, MAX_STDERR_BYTES, MAX_STDERR_DIAGNOSTIC_BYTES,
    StderrDiagnostic, StderrSnapshot, StderrSource, bound_stderr_diagnostics,
};
pub use harness_check::{
    CHECK_STEPS, HARNESS_CHECK_BATCH_LIMIT, HARNESS_CHECK_INVENTORY_SECS, HARNESS_CHECK_LAUNCH_ARG,
    HARNESS_CHECK_MAX_ATTEMPTS, HARNESS_CHECK_QUOTA_RETRY_SECS, HARNESS_CHECK_RESUME_TEXT,
    HARNESS_CHECK_RETRY_SECS, HARNESS_CHECK_STEER_TEXT, HARNESS_CHECK_TICK_SECS,
    HARNESS_CHECK_TIMEOUT_SECS, HARNESS_CHECK_TOOL_PROMPT, MAX_HARNESS_CHECK_ERROR_BYTES,
    MAX_HARNESS_CHECK_VERSION_BYTES, NOT_CHECKED_ATTEMPT_LIMIT, NOT_CHECKED_NEW_VERSION,
    NOT_CHECKED_NO_CHEAP_PROFILE, NOT_CHECKED_QUOTA, NOT_CHECKED_ROUTE_UNAVAILABLE,
    NOT_CHECKED_TRANSIENT, NOT_CHECKED_UNCONFIRMED, OUTCOME_FAILED, OUTCOME_NOT_CHECKED,
    OUTCOME_PASSED, cheapest_model_rank, is_quota_refusal, is_terminal_outcome,
};
pub use ids::{parse_agent_id, parse_mutation_id};
pub use mcp_policy::{
    MAX_MCP_ALLOW_ENTRIES, MAX_MCP_SERVER_NAME_LEN, MCP_POLICY_INHERIT, MCP_POLICY_MINIMAL,
    McpPolicy, SWARM_RESERVED_SERVER_NAMES, is_owner_swarm_http, is_owner_swarm_server,
    is_owner_swarm_stdio, is_swarm_executable_command, is_swarm_reserved_server_name,
    parse_snapshot_allow_list, parse_snapshot_cloud_hostname, strip_jsonc_comments,
    strip_jsonc_trailing_commas, url_host_equals, validate_allow_list,
};
pub use naming::{
    FALLBACK_SLUG, MAX_PROJECT_SLUG_LEN, MAX_TASK_SLUG_LEN, is_windows_device_slug, project_slug,
    standard_branch, standard_leaf, task_slug,
};
pub use native_child::{
    ChildRegistration, ChildRegistrationAck, NativeChildActivity, NativeChildActivityState,
    native_child_families_for_harness,
};
pub use native_data::{
    MAX_NATIVE_WARNING_BYTES, NATIVE_WARNING_CONTENT_PREFIX, NATIVE_WARNING_EVENT, NativeWarning,
    UNCLASSIFIED_NATIVE_EVENT, is_native_discriminator, validate_unclassified_native_data,
};
pub use native_store::{NativeStoreBinding, ProfileStoreResult};
pub use observe::{
    ACTIVITY_HEAVY_KIND, ATTENTION_STEP_KIND, AttentionStep, BUILD_WORKER_PROGRAMS,
    CATEGORY_SOURCE_CMDLINE, CATEGORY_SOURCE_IMAGE, CONSOLE_HOST_PROGRAMS, DEFAULT_HEAVY_CPU_SECS,
    DEFAULT_HEAVY_RSS_BYTES, DEFAULT_HEAVY_WALL_SECS, HeavyEpisode, HeavyThresholds,
    OBSERVE_LEVEL_DEBUG, OBSERVED_ROLLOUT_FAMILIES, SHELL_WRAPPER_PROGRAMS, classify_heavy_command,
    harness_doc_section, merge_heavy_episodes, normalize_harness_version, resolve_heavy_category,
    same_harness_version, split_unix_cmdline, split_windows_command_line, unwrap_shell_command,
};
pub(crate) fn fence_width(text: &str) -> usize {
    let longest = text.split(|ch| ch != '`').map(str::len).max().unwrap_or(0);
    3.max(longest + 1)
}

pub(crate) fn fenced_untrusted_len(text: &str) -> usize {
    text.len() + 2 * fence_width(text) + "text\n\n".len()
}
pub use presentation::{
    count_words, elapsed_milliseconds_words, fence_untrusted_prefix, fence_untrusted_text,
    origin_words, parse_elapsed_duration, parse_rfc3339_epoch_nanos, parse_rfc3339_timestamp_ms,
    reason_message, reason_words, swarm_note, swarm_note_with_trusted_review_labels,
};
pub use remote_call::{
    REMOTE_ACCESS_PRINCIPAL_PREFIX, RemoteAccessGrant, RemoteCallContext, RemoteIdentity,
    RemoteManagerGrant, remote_scope_refusal,
};
pub use restart::{
    CONTINUE_FROM_STOP_ARG, RESTART_PRINCIPAL, UPDATE_STOP_PREPARATION_ARG, UPDATE_STOP_RESUME_ARG,
    format_restart_interrupted_turn_note_body,
};
pub(crate) fn validate_provider_scope(
    scope: &str,
    is_supported_harness: fn(&str) -> bool,
) -> Result<()> {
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
        return if valid_name(name) && is_supported_harness(harness) {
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

const MAX_NAME_BYTES: usize = 128;

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NAME_BYTES
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
}

fn invalid_provider_scope() -> Error {
    Error::new(ErrorCode::Invalid, "frozen provider scope is invalid")
}

/// An existing Hold key is opaque for Owner readback and correction.
pub(crate) fn validate_retained_provider_scope(scope: &str) -> Result<()> {
    if scope.is_empty()
        || scope.len() > 256
        || scope
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(invalid_provider_scope());
    }
    Ok(())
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

fn invalid_capacity_scope() -> Error {
    Error::new(ErrorCode::Invalid, "invalid capacity scope")
}
pub use routing::{
    AcceptedRouteBinding, CODEX_AMBIGUOUS_RESPONSE_429, CYBER_POLICY_REFUSAL,
    MAX_AUTOMATIC_PROVIDER_PROBES, MAX_PROVIDER_RESET_HORIZON_MS, PROVIDER_LAUNCH_OVERRIDE_FIELDS,
    PROVIDER_MODEL_UNNAMED, PROVIDER_PROBE_LAUNCH_ARG, PROVIDER_PROBE_PROMPT, ProviderHold,
    ProviderHoldSource, ProviderHoldState, ProviderModelMismatch, ProviderRestriction,
    ProviderRestrictionKind, RouteBinding, RouteQuotaStatus, RouteSkip, RouteSkipReason,
    RoutingDecision, UNATTRIBUTED_PROVIDER_HOLD_REASON, frozen_provider_scope,
    frozen_provider_scope_for, growth_switch_authority_matches, handoff_authority_refusal,
    is_unattributed_provider_hold, model_hold_scope, provider_failover_authority_matches,
    provider_profile_refusal_marker, provider_response_route_key, provider_switch_authority,
    withheld_fresh_session_matches,
};
pub use secrets::SecretPolicy;
pub use source_handoff::{SourceHandoff, SourceHandoffAck, SourceHandoffGap};
pub use task_execution::{
    AnalysisSubject, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason, ClaimFacts,
    CommandScope, ExecutionScope, ExecutorGateRevocation, IntegrationTaskOutcome,
    NativeWorkEvidence, RecoveryEvidence, RouteIndependence, TASK_REMOTE_INPUT_WAIT, TaskAttempt,
    TaskBlocker, TaskCheckContinuation, TaskCheckTransition, TaskDetectorAction,
    TaskDetectorCounters, TaskEditRuntime, TaskExecutionEvent, TaskExecutionFact,
    TaskExecutionIntent, TaskExecutionState, TaskExecutionTransition, TaskFactKind,
    TaskFactReceipt, TaskFactRequest, TaskResultTransition, TaskRouteWait, TaskSourceBatch,
    TaskStopCallbackRequest, TaskStopCallbackResponse, TaskTurnSnapshot, is_task_stop_secret,
    reduce_task_execution, task_execution_transition_table,
};
pub use verbatim::{display_path, verbatim_path, workspace_path_key};

use crate::api::AgentConfigView;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt::{self, Display, Formatter};

fn empty_object() -> Value {
    Value::Object(serde_json::Map::new())
}

/// Daemon-derived launch argument carrying the resolved launch Goal.
pub const PROJECT_CHECK_GOAL_ARG: &str = "_project_check_goal";
/// Daemon-derived launch argument marking the use of a project policy default.
pub const PROJECT_POLICY_APPLIED_ARG: &str = "_project_policy_applied";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenSetupFile {
    pub canonical_path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum WorkspaceSetupArg {
    Literal(String),
    File(FrozenSetupFile),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSetup {
    pub program: FrozenSetupFile,
    pub args: Vec<WorkspaceSetupArg>,
    pub timeout_ms: u64,
}

/// Naming parts for a daemon-prepared standard worktree directory. The
/// Store finalizes the directory (and, for generated branches, the branch)
/// with the admitted Agent ID, so the standard never derives from caller
/// command-id syntax. An absent value means a legacy preparation without a
/// standard directory. An explicitly requested branch always wins and is
/// carried in `branch`; a `None` branch mints the standard branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedWorktreeNaming {
    pub project_slug: String,
    pub task_slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspacePreparationInput {
    pub project: String,
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_ref: Option<String>,
    pub base_oid: String,
    pub worktree_path: String,
    pub frozen_setup: Vec<WorkspaceSetup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<GeneratedWorktreeNaming>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspacePhase {
    Creating,
    SetupReady,
    SetupRunning,
    Ready,
    Unknown,
    Failed,
    Removing,
    Removed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkspacePreparation {
    pub agent: String,
    pub target_generation: i64,
    pub start_command_id: String,
    pub project: String,
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_ref: Option<String>,
    pub base_oid: String,
    pub worktree_path: String,
    pub frozen_setup: Vec<WorkspaceSetup>,
    pub phase: WorkspacePhase,
    pub setup_index: usize,
    pub outcome: Option<Value>,
    pub updated_at: i64,
}

impl WorkspacePreparationInput {
    /// Bind frozen Git inputs to the execution that owns this operation.
    /// The Git port uses the Attempt id in the subject field for Task work.
    pub fn bind(
        self,
        owner: ExecutionScope,
        start: &str,
        phase: WorkspacePhase,
        updated_at: i64,
    ) -> WorkspacePreparation {
        let (agent, target_generation) = match owner {
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => (agent_id, generation),
            ExecutionScope::TaskAttempt {
                attempt_id, r#gen, ..
            } => (attempt_id, r#gen),
        };
        WorkspacePreparation {
            agent,
            target_generation,
            start_command_id: start.to_owned(),
            project: self.project,
            repo_path: self.repo_path,
            repo_common_dir: self.repo_common_dir,
            requested_branch: self.requested_branch,
            base_ref: self.base_ref,
            base_oid: self.base_oid,
            worktree_path: self.worktree_path,
            frozen_setup: self.frozen_setup,
            phase,
            setup_index: 0,
            outcome: None,
            updated_at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceCreationOutcome {
    Verified {
        repo_path: String,
        repo_common_dir: String,
        worktree_path: String,
        branch: String,
        head: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_identity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_drift: Option<Box<WorkspaceBranchDrift>>,
    },
    /// A retained Agent Resume may verify an attributed detached HEAD. The
    /// original requested branch remains the Workspace cleanup identity.
    VerifiedDetached {
        repo_path: String,
        repo_common_dir: String,
        worktree_path: String,
        head: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_identity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkout_drift: Option<Box<WorkspaceDetachedDrift>>,
    },
    Failed {
        code: String,
        message: String,
        /// Typed failure location for the preparation failure
        /// (`store.dispatch.workspace_gate` and below). Optional for
        /// backward compatibility with persisted outcomes.
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<FailureOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_evidence: Option<String>,
    },
    Unknown {
        code: String,
        message: String,
        /// Typed failure location for the preparation failure. Optional
        /// for backward compatibility with persisted outcomes.
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<FailureOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_evidence: Option<String>,
    },
}

/// Exact previously verified HEAD identity, distinct from the frozen cleanup
/// branch. A detached OID is never interpreted as a branch or ref grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkspaceHeadIdentity {
    Symbolic { branch: String, head: String },
    Detached { head: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDetachedDrift {
    pub original_branch: String,
    pub prior: WorkspaceHeadIdentity,
    pub reflog_from: String,
    pub reflog_to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_checkout: Option<WorkspaceGitCheckout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_event_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_start_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_started_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBranchDrift {
    pub original_branch: String,
    pub observed_branch: String,
    /// Branch recorded by the ready workspace for the exact prior generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_generation_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_from_branch: Option<String>,
    /// A committed Git HEAD ref transaction observed in the originating generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_checkout: Option<WorkspaceGitCheckout>,
    /// Exact native completion event that proves an older branch switch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_event_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_start_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_started_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGitCheckout {
    pub start_command_id: String,
    pub head: String,
    pub at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceSetupOutcome {
    Succeeded,
    Failed { exit_code: i32 },
    NotStarted { code: String, message: String },
    Unknown { code: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceCancelOutcome {
    Stopped,
    Unknown { code: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceRemovalOutcome {
    Removed {
        repo_common_dir: String,
        worktree_path: String,
        branch: String,
        branch_retained: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        directory_absent_before_remove: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        branch_absent_before_remove: bool,
    },
    /// Proven no destructive effect: the registered checkout remains intact.
    Failed {
        code: String,
        message: String,
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
    },
    Unknown {
        code: String,
        message: String,
    },
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitPathStatus {
    pub path: String,
    pub status: String,
    pub original_path: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitCommit {
    pub oid: String,
    pub paths: Vec<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitBaseline {
    pub head: Option<String>,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitWorkProbe {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_ahead: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_changed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insertions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_digest: Option<String>,
    #[serde(default)]
    pub has_changes: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitSnapshot {
    pub workspace: String,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub dirty: Vec<GitPathStatus>,
    pub commits: Vec<GitCommit>,
    pub clean_paths: Vec<String>,
    pub observed_at: i64,
    pub complete: bool,
    pub history_complete: bool,
    pub history_gap: bool,
    #[serde(default)]
    pub base_oid: Option<String>,
    #[serde(default)]
    pub committed_paths: Vec<String>,
    #[serde(default)]
    pub base_complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<GitUpstreamTip>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_dependency: Option<GitBaseDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<GitWorkProbe>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitUpstreamTip {
    pub reference: String,
    pub oid: String,
}

impl GitUpstreamTip {
    pub fn branch(&self) -> Option<&str> {
        let branch = self.reference.strip_prefix("refs/remotes/origin/")?;
        (branch != "HEAD"
            && self.reference.len() <= 256
            && api::valid_diff_path(branch)
            && api::is_git_oid(&self.oid))
        .then_some(branch)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitUpstreamMoved {
    pub workspace: String,
    pub branch: String,
    pub upstream: GitUpstreamTip,
    pub previous_oid: String,
    pub head: String,
    #[serde(default)]
    pub base_deleted: Option<GitBaseDependency>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitBaseDependency {
    pub reference: String,
    pub base_oid: String,
    pub tip: Option<String>,
    #[serde(default)]
    pub verified: bool,
}

impl GitBaseDependency {
    pub fn valid(&self) -> bool {
        self.reference.len() <= 256
            && (self.reference.starts_with("refs/heads/")
                || self.reference.starts_with("refs/remotes/"))
            && api::valid_diff_path(&self.reference)
            && api::is_git_oid(&self.base_oid)
            && self.tip.as_deref().is_none_or(api::is_git_oid)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeHint {
    pub path: String,
    pub event_seq: u64,
    pub ts: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEdit {
    pub agent: String,
    pub generation: i64,
    pub workspace: String,
    pub path: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GitHintPage {
    pub events: Vec<Event>,
    pub through: u64,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub host_boot_id: String,
    pub pid: u32,
    pub start_time: u64,
}

impl PartialEq for ProcessIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for ProcessIdentity {}

impl PartialOrd for ProcessIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ProcessIdentity {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

impl std::hash::Hash for ProcessIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.key(), state);
    }
}

impl ProcessIdentity {
    /// Canonical identity key for this target. Windows FILETIME is an absolute
    /// creation timestamp, so its persisted boot estimate is metadata only.
    pub fn key(&self) -> (&str, u32, u64) {
        #[cfg(windows)]
        let boot = "";
        #[cfg(not(windows))]
        let boot = self.host_boot_id.as_str();
        (boot, self.pid, self.start_time)
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessState {
    Running,
    Exited,
    Unknown,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessRecord {
    pub identity: ProcessIdentity,
    pub owner: String,
    pub role: String,
    pub state: ProcessState,
    pub exit_code: Option<i32>,
    pub updated_at: i64,
}

/// Ephemeral OS counters; absent values remain unknown and are not model progress.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessSample {
    pub record: ProcessRecord,
    pub cpu_time_ns: Option<u64>,
    pub rss_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessSnapshot {
    pub samples: Vec<ProcessSample>,
    pub complete: bool,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Unknown,
    Created,
    Starting,
    Idle,
    Busy,
    Waiting,
    Stopped,
    Failed,
    Lost,
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentOrigin {
    #[default]
    Eliot,
    Native,
    External,
}

// Use the same spelling for Serde, explicit readback, and persisted labels.
macro_rules! wire_enum {
    (
        $(#[$type_attr:meta])*
        pub enum $name:ident {
            $($(#[$variant_attr:meta])* $variant:ident => $label:literal),+ $(,)?
        }
        parse_error: $code:ident, $message:literal $(,)?
    ) => {
        $(#[$type_attr])*
        pub enum $name {
            $(
                $(#[$variant_attr])*
                #[serde(rename = $label)]
                $variant,
            )+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)+
                }
            }

            pub fn parse(value: &str) -> $crate::Result<Self> {
                match value {
                    $($label => Ok(Self::$variant),)+
                    _ => Err($crate::Error::new($crate::ErrorCode::$code, $message)),
                }
            }
        }
    };
}
pub(crate) use wire_enum;

wire_enum! {
    /// Frozen command scope of an Agent principal, from its profile `control`.
    /// Variants are declared in ascending authority order; `Ord` is that rank.
    #[derive(
        schemars::JsonSchema,
        Clone,
        Copy,
        Debug,
        Default,
        PartialEq,
        Eq,
        PartialOrd,
        Ord,
        Serialize,
        Deserialize,
    )]
    pub enum AgentControl {
        #[default]
        Slf => "self",
        Tree => "tree",
        Project => "project",
    }
    parse_error: Invalid, "Agent control must be self, tree, or project",
}

impl AgentState {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Stopped | Self::Failed | Self::Lost)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingRequest {
    pub id: String,
    pub turn_id: String,
    pub kind: String,
    #[serde(default = "empty_object")]
    pub details: Value,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Agent {
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub chat: bool,
    pub id: String,
    pub generation: i64,
    #[serde(default)]
    pub origin: AgentOrigin,
    #[serde(default)]
    pub observe_only: bool,
    #[serde(default)]
    pub own_identity: bool,
    #[serde(default)]
    pub parent: Option<String>,
    #[serde(default)]
    pub root: String,
    #[serde(default)]
    pub depth: i64,
    #[serde(default)]
    pub control: AgentControl,
    pub name: Option<String>,
    pub project: String,
    /// The durable reason supplied when this Agent explicitly opted out of
    /// the registered project's launch policy, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_opt_out_reason: Option<String>,
    /// The pre-resolution authorization namespace when it differs from the project.
    #[serde(skip)]
    pub project_scope: Option<String>,
    pub harness: String,
    pub profile: String,
    #[serde(default = "empty_object")]
    pub profile_snapshot: Value,
    /// Whether the launch froze the parent's snapshot verbatim: true only
    /// for an Agent child that reused its own parent's snapshot at launch
    /// freeze. An Owner launch that resolves the same profile is not
    /// inherited, and a child on an allowed different profile is neither.
    #[serde(default)]
    pub profile_inherited: bool,
    /// Admission-time routing decision, retained independently of command history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_choice: Option<RoutingDecision>,
    #[serde(default)]
    pub native_scope: Option<String>,
    #[serde(default)]
    pub native_ref: Option<String>,
    pub workspace: Option<String>,
    #[serde(default)]
    pub workspace_phase: Option<WorkspacePhase>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub base_oid: Option<String>,
    #[serde(default)]
    pub effective: Option<Value>,
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<NativeChildActivity>,
    pub active_turn: Option<String>,
    #[serde(default)]
    pub pending: Vec<PendingRequest>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl Agent {
    pub fn is_goal_auditor(&self) -> bool {
        self.profile_snapshot["goal_audit_read_only"] == Value::Bool(true)
    }

    pub fn receives_git_base_notices(&self) -> bool {
        !self.chat
            && !self.observe_only
            && !self.archived
            && self.parent.is_none()
            && matches!(self.control, AgentControl::Tree | AgentControl::Project)
            && matches!(
                self.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            )
    }

    /// Retain the exact turn selector separately from provider model evidence.
    pub fn set_admitted_model(&mut self, model: Option<String>) {
        if let Some(Value::Object(effective)) = self.effective.as_mut() {
            let model = model.map_or(Value::Null, Value::String);
            effective.insert("admitted_model".to_owned(), model.clone());
            effective.insert("model".to_owned(), model);
        }
    }

    pub fn is_automatic_provider_probe(&self) -> bool {
        self.chat
            && !self.observe_only
            && api::HarnessCapabilities::of(&self.harness).provider_probe
            && self.project.is_empty()
            && self.parent.is_none()
            && self.profile_snapshot.get(PROVIDER_PROBE_LAUNCH_ARG)
                == Some(&serde_json::Value::Bool(true))
    }

    /// A daemon-owned harness self-check Agent (#932 item 3): a root chat
    /// with no project, carrying the check's harness and installed version
    /// in its frozen snapshot. Like a provider probe it owns no production
    /// work and is deleted when its check ends.
    pub fn is_harness_check(&self) -> bool {
        self.chat
            && !self.observe_only
            && self.project.is_empty()
            && self.parent.is_none()
            && self
                .profile_snapshot
                .get(HARNESS_CHECK_LAUNCH_ARG)
                .and_then(serde_json::Value::as_object)
                .is_some_and(|marker| {
                    marker.get("harness").and_then(serde_json::Value::as_str)
                        == Some(self.harness.as_str())
                        && marker
                            .get("version")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|version| !version.trim().is_empty())
                })
    }

    pub fn new(
        id: impl Into<String>,
        project: impl Into<String>,
        harness: impl Into<String>,
        profile: impl Into<String>,
        now: i64,
    ) -> Self {
        let id = id.into();
        Self {
            archived: false,
            chat: false,
            root: id.clone(),
            id,
            generation: 0,
            origin: AgentOrigin::Eliot,
            observe_only: false,
            own_identity: false,
            parent: None,
            depth: 0,
            control: AgentControl::Slf,
            name: None,
            project: project.into(),
            policy_opt_out_reason: None,
            project_scope: None,
            harness: harness.into(),
            profile: profile.into(),
            profile_snapshot: empty_object(),
            profile_inherited: false,
            profile_choice: None,
            native_scope: None,
            native_ref: None,
            workspace: None,
            workspace_phase: None,
            branch: None,
            base_ref: None,
            base_oid: None,
            effective: None,
            state: AgentState::Created,
            activity: None,
            active_turn: None,
            pending: Vec::new(),
            created_at: now,
            updated_at: now,
        }
    }

    pub fn project_scope(&self) -> &str {
        self.project_scope.as_deref().unwrap_or(&self.project)
    }

    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSubject {
    pub project: String,
    pub harness: String,
    pub profile: String,
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

impl From<&Agent> for EventSubject {
    fn from(agent: &Agent) -> Self {
        Self {
            project: agent.project_scope().to_owned(),
            harness: agent.harness.clone(),
            profile: agent.profile.clone(),
            state: agent.state,
            workspace: agent.workspace.clone(),
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    Accepted,
    Queued,
    Dispatched,
    Applied,
    Rejected,
    Failed,
    Unknown,
    Cancelled,
}

impl CommandState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Queued => "queued",
            Self::Dispatched => "dispatched",
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Applied | Self::Rejected | Self::Failed | Self::Cancelled
        )
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub id: String,
    pub principal: String,
    pub method: String,
    pub verb: String,
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    pub expected_generation: Option<i64>,
    pub generation: Option<i64>,
    pub args: Value,
    pub state: CommandState,
    pub turn_id: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    pub outcome: Option<Value>,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub probe: bool,
    /// Configuration revision the command was admitted or dispatched under:
    /// 0 runs under the frozen profile snapshot, otherwise the exact
    /// `agent_config` revision for its retained generation. Trailing field;
    /// absent on old wire payloads.
    #[serde(default)]
    pub config_revision: i64,
    /// Retained configuration the command was admitted or dispatched under,
    /// resolved from its exact retained generation and revision: the
    /// requested and effective model/effort, the revision, the provenance,
    /// and the profile name. `None` when the command runs under the frozen
    /// snapshot or carries no native configuration. Trailing field; absent
    /// on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AgentConfigView>,
}

impl Command {
    pub fn kind(&self) -> CommandVerb {
        self.verb.as_str().into()
    }

    pub fn is_owner_interrupt(&self) -> bool {
        self.principal == "owner" && self.verb == "interrupt"
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventCause {
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    pub depth: u8,
    /// Store-owned ancestry of a direct trigger action. The command_id is its
    /// original firing ID, not an Agent command. Older events omit this field.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "decode_trigger_path"
    )]
    pub trigger_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_call: Option<RemoteCallContext>,
}

fn decode_trigger_path<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<Vec<String>, D::Error> {
    let path = Vec::<String>::deserialize(decoder)?;
    if path.is_empty() {
        return Err(serde::de::Error::custom(
            "trigger ancestry marker cannot be empty",
        ));
    }
    Ok(path)
}

impl EventCause {
    /// Checks the wire grammar only. Store owns proof that this command is the
    /// verified cause and applies the depth suppression policy.
    pub fn validate(&self) -> Result<()> {
        if let Some(remote) = &self.remote_call {
            remote.validate()?;
        }
        if self.command_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event cause command_id must be nonempty",
            ));
        }
        if self
            .rule
            .as_deref()
            .is_some_and(|rule| rule.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event cause rule must be nonempty",
            ));
        }
        if !self.trigger_path.is_empty() {
            let mut seen = std::collections::HashSet::new();
            if self.trigger_path.len() > api::MAX_TRIGGERS
                || self.rule.is_some()
                || self.remote_call.is_some()
                || self.depth != 0
                || self
                    .trigger_path
                    .iter()
                    .any(|id| !api::definitions::valid_id(id) || !seen.insert(id))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid trigger event ancestry",
                ));
            }
            ids::validate_ulid(&self.command_id)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: i64,
    pub ts: i64,
    pub kind: String,
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<EventSubject>,
    pub generation: Option<i64>,
    pub source: String,
    pub native_id: Option<String>,
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<EventCause>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Running,
    Completed,
    Unknown,
}

/// Canonical task outcome of one terminal turn, kept separate from its
/// lifecycle (`TurnState`). Decided at the plugin boundary from the adapter's
/// native terminal vocabulary; rows written before outcomes existed classify
/// explicitly from their legacy status and never default to success.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    Success,
    Failure,
    Interrupted,
    Unknown,
}

impl TurnOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Interrupted => "interrupted",
            Self::Unknown => "unknown",
        }
    }

    /// The universal readback status of a known terminal outcome.
    pub fn terminal_status(self) -> Option<&'static str> {
        match self {
            Self::Success => Some("completed"),
            Self::Failure => Some("failed"),
            Self::Interrupted => Some("interrupted"),
            Self::Unknown => None,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "success" => Some(Self::Success),
            "failure" => Some(Self::Failure),
            "interrupted" => Some(Self::Interrupted),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }

    /// Explicit classification for rows/events written before canonical
    /// outcomes existed: `completed` -> success, `failed`/`error` -> failure,
    /// `interrupted`/`cancelled` -> interrupted, anything else -> unknown.
    /// Never defaults an unrecognized value to success.
    pub fn classify_legacy_status(status: Option<&str>) -> Self {
        match status {
            Some("completed") => Self::Success,
            Some("failed") | Some("error") => Self::Failure,
            Some("interrupted") | Some("cancelled") => Self::Interrupted,
            _ => Self::Unknown,
        }
    }

    /// Decode a retained native result using its adapter's historical vocabulary.
    pub fn classify_legacy_status_for_harness(harness: &str, status: Option<&str>) -> Self {
        api::HarnessCapabilities::of(harness)
            .legacy_result_status
            .map_or_else(
                || Self::classify_legacy_status(status),
                |decode| decode(status),
            )
    }
}

/// Provenance of a terminal result when native completion is unproven.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnResolutionSource {
    Owner,
    Unknown,
}

impl TurnResolutionSource {
    /// Outcome for fleet summaries and waits that serve as completion signals.
    pub fn reported_outcome(self, outcome: TurnOutcome) -> TurnOutcome {
        match (self, outcome) {
            (Self::Unknown, _) | (Self::Owner, TurnOutcome::Success) => TurnOutcome::Unknown,
            (Self::Owner, outcome) => outcome,
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub agent: String,
    pub generation: i64,
    pub turn_id: String,
    pub state: TurnState,
    pub status: Option<String>,
    pub final_text: Option<String>,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    #[serde(default)]
    pub usage: Option<TurnUsage>,
    /// Canonical outcome, qualified by `resolution_source`. Legacy native
    /// statuses are classified by [`TurnOutcome::classify_legacy_status_for_harness`].
    /// Trailing field so existing positional wire order stays stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TurnOutcome>,
    /// Raw native terminal reason preserved next to the canonical outcome
    /// (vendor stop reason / wire terminal verbatim). Trailing field so
    /// existing positional wire order stays stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_status: Option<String>,
    /// Configuration revision the turn ran under: 0 when no `configure`
    /// command ever applied to the Agent generation, otherwise the exact
    /// `agent_config` revision whose effective model/effort the native
    /// turn request carried. Trailing field; absent on old wire payloads.
    #[serde(default)]
    pub config_revision: i64,
    /// Retained configuration the turn ran under, resolved from its exact
    /// retained generation and revision: the requested and effective
    /// model/effort, the revision, the provenance, and the profile name.
    /// `None` when the turn ran under the frozen snapshot. Trailing field;
    /// absent on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AgentConfigView>,
    /// Causal predecessor of a non-success terminal outcome: the command
    /// whose terminal event settled this turn. `None` for success, for
    /// running turns, and for rows settled before predecessors were
    /// recorded. Trailing field; absent on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preceded_by: Option<String>,
    /// `owner` qualifies the result as an Owner assertion or a confirmed Owner control.
    /// `unknown` means a legacy terminal row lacks evidence of its source.
    /// Absent for native completion, unsettled turns, and old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_source: Option<TurnResolutionSource>,
    /// Effective native model observed for the turn, or its verified launch selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_model: Option<String>,
    /// Message from the committed native terminal error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_error_message: Option<String>,
    /// Why the harness started this turn by itself (for example
    /// `task-notification`). Absent for a turn started by a Swarm `send`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_trigger: Option<String>,
}

/// Native token usage attributed to one terminal turn. Every member is
/// nullable: absent native data stays null, never zero. `scope` names the
/// native attribution (`message` for the final assistant message of the
/// bound turn, `main_loop_turn` for one turn's main-loop-only usage,
/// `turn` for one turn's aggregate or per-turn-delta usage); unknown fields
/// are ignored so harnesses decode forward. Context occupancy/capacity and
/// cumulative session cost are session-scoped facts, never turn expenditure:
/// they are not represented here. The Store projects adapter counters into
/// the shared accounting basis when serving usage reads.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TurnUsage {
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub message_id: Option<String>,
    #[serde(default)]
    pub input_tokens: Option<i64>,
    #[serde(default)]
    pub output_tokens: Option<i64>,
    #[serde(default)]
    pub reasoning_tokens: Option<i64>,
    #[serde(default)]
    pub thinking_tokens: Option<i64>,
    #[serde(default)]
    pub cache_read_tokens: Option<i64>,
    #[serde(default)]
    pub cache_write_tokens: Option<i64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    /// Input of the first measured model call, including cache reads and
    /// writes counted once. Session and whole-turn totals cannot fill it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_call_input_tokens: Option<i64>,
    /// A provider-reported charge for this exact turn in its original unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_cost: Option<SessionCost>,
}

impl TurnUsage {
    /// Add a later report for the same native turn. Only replace token
    /// counters when both reports describe the same attribution scope.
    pub fn merge_late(&mut self, late: Self) {
        if self.scope.is_none() || late.scope.is_none() || self.scope == late.scope {
            self.scope = late.scope.or(self.scope.take());
            self.message_id = late.message_id.or(self.message_id.take());
            self.input_tokens = late.input_tokens.or(self.input_tokens);
            self.output_tokens = late.output_tokens.or(self.output_tokens);
            self.reasoning_tokens = late.reasoning_tokens.or(self.reasoning_tokens);
            self.thinking_tokens = late.thinking_tokens.or(self.thinking_tokens);
            self.cache_read_tokens = late.cache_read_tokens.or(self.cache_read_tokens);
            self.cache_write_tokens = late.cache_write_tokens.or(self.cache_write_tokens);
            self.total_tokens = late.total_tokens.or(self.total_tokens);
            self.first_call_input_tokens = late
                .first_call_input_tokens
                .or(self.first_call_input_tokens);
        }
        self.provider_cost = late.provider_cost.or(self.provider_cost.take());
    }

    /// Project the retained vendor counters onto uncached input, cached
    /// input, and output. Native totals can include overlapping categories.
    pub fn normalized(mut self, harness: &str) -> Self {
        let capabilities = api::HarnessCapabilities::of(harness);
        self.first_call_input_tokens = self.first_call_input_tokens.filter(|n| *n >= 0);
        self.input_tokens = uncached_input(
            capabilities.input_token_accounting,
            self.input_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
        );
        if capabilities.output_excludes_reasoning {
            self.output_tokens = self
                .output_tokens
                .zip(self.reasoning_tokens)
                .and_then(|(visible, reasoning)| visible.checked_add(reasoning));
        }
        self.reasoning_tokens = self.reasoning_tokens.or(self.thinking_tokens);
        self.total_tokens = self
            .input_tokens
            .zip(self.cache_read_tokens)
            .zip(self.output_tokens)
            .and_then(|((input, cached), output)| input.checked_add(cached)?.checked_add(output));
        self
    }

    pub fn reported_total(&self) -> Option<i64> {
        reported_token_total(
            self.input_tokens,
            self.cache_read_tokens,
            self.output_tokens,
        )
    }

    /// Construct usage from translated native counters, preserving absence
    /// and reporting a usage record only when at least one counter is known.
    pub fn from_native(scope: &str, mut counters: Self) -> Option<Self> {
        let fields = [
            &mut counters.input_tokens,
            &mut counters.output_tokens,
            &mut counters.reasoning_tokens,
            &mut counters.thinking_tokens,
            &mut counters.cache_read_tokens,
            &mut counters.cache_write_tokens,
            &mut counters.total_tokens,
        ];
        let mut observed = false;
        for counter in fields {
            *counter = counter.filter(|value| *value >= 0);
            observed |= counter.is_some();
        }
        if observed {
            counters.scope = Some(scope.to_owned());
            Some(counters)
        } else {
            None
        }
    }

    /// Sum each native counter only when every observation supplied it.
    /// The caller selects and deduplicates the observations for the turn.
    pub fn sum_native(scope: &str, counters: impl IntoIterator<Item = Self>) -> Option<Self> {
        fn add(left: Option<i64>, right: Option<i64>) -> Option<i64> {
            let (left, right) = left.zip(right)?;
            if left < 0 || right < 0 {
                return None;
            }
            left.checked_add(right)
        }
        let totals = counters.into_iter().reduce(|left, right| Self {
            input_tokens: add(left.input_tokens, right.input_tokens),
            output_tokens: add(left.output_tokens, right.output_tokens),
            reasoning_tokens: add(left.reasoning_tokens, right.reasoning_tokens),
            thinking_tokens: add(left.thinking_tokens, right.thinking_tokens),
            cache_read_tokens: add(left.cache_read_tokens, right.cache_read_tokens),
            cache_write_tokens: add(left.cache_write_tokens, right.cache_write_tokens),
            total_tokens: add(left.total_tokens, right.total_tokens),
            ..Self::default()
        })?;
        Self::from_native(scope, totals)
    }
}

/// Subtotal of the reported disjoint counters. Callers retain coverage
/// independently so missing components cannot read as a complete count.
pub fn reported_token_total(
    input: Option<i64>,
    cached: Option<i64>,
    output: Option<i64>,
) -> Option<i64> {
    [input, cached, output]
        .into_iter()
        .flatten()
        .reduce(i64::saturating_add)
}

fn uncached_input(
    accounting: api::InputTokenAccounting,
    input: Option<i64>,
    cached: Option<i64>,
    written: Option<i64>,
) -> Option<i64> {
    let input = input?;
    match accounting {
        api::InputTokenAccounting::IncludesCacheReads => subtract_cached_input(input, cached),
        // Cache creation spends fresh input tokens that can serve future cache hits.
        api::InputTokenAccounting::ExcludesCacheWrites => input.checked_add(written?),
        api::InputTokenAccounting::Uncached => Some(input),
    }
}

fn subtract_cached_input(input: i64, cached: Option<i64>) -> Option<i64> {
    input.checked_sub(cached?).filter(|input| *input >= 0)
}

pub fn usage_counter(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64).filter(|count| *count >= 0)
}

/// Session-scoped usage snapshot for one Agent generation. Every member is
/// nullable: absent native data stays null, never zero. The per-call context
/// count (`context_used_tokens`), optional capacity (`context_window_tokens`)
/// and cumulative session cost are never turn
/// expenditure: they are not represented in [`TurnUsage`], never fill its
/// counters, and compaction can reduce context use. A native per-call context
/// count can be valid without a known capacity; ratio checks require both.
/// `cumulative_tokens` carries only input/output/cache
/// counters where the native signal supplies them (never derived totals);
/// `cumulative_cost.amount` is the verbatim native amount with `unit` the
/// verbatim native unit (for example `usd_estimate` for an estimated USD
/// total), never converted and never assumed to be money. `source` names the
/// adapter and native signal (for example `codex:thread/tokenUsage/updated`);
/// `observed_at` is native epoch milliseconds.
/// Unknown fields are ignored so harnesses decode forward.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionUsage {
    #[serde(default)]
    pub context_used_tokens: Option<i64>,
    #[serde(default)]
    pub context_window_tokens: Option<i64>,
    #[serde(default)]
    pub cumulative_tokens: Option<SessionTokenTotals>,
    #[serde(default)]
    pub cumulative_cost: Option<SessionCost>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub observed_at: Option<i64>,
}

/// Cumulative input/output/cache counters inside [`SessionUsage`]. Only
/// counters the native signal actually supplies are present; missing members
/// stay null, never zero, and no total is ever derived.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionTokenTotals {
    #[serde(default)]
    pub input_tokens: Option<i64>,
    #[serde(default)]
    pub output_tokens: Option<i64>,
    #[serde(default)]
    pub cache_read_tokens: Option<i64>,
    #[serde(default)]
    pub cache_write_tokens: Option<i64>,
}

/// Cumulative session cost inside [`SessionUsage`]. `amount` is the verbatim
/// native amount and `unit` the verbatim native unit (for example
/// `usd_estimate` for an estimated USD total): never converted, and a unit
/// that is not a currency never reads as money.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCost {
    #[serde(default)]
    pub amount: Option<f64>,
    #[serde(default)]
    pub unit: Option<String>,
}

/// Retain a native context window for the same turn or a later turn on the
/// same known model. The adapter supplies exact native bindings and counters.
#[derive(Default)]
pub struct ContextWindowTracker {
    turn_model: Option<(String, String)>,
    window: Option<ObservedContextWindow>,
}

struct ObservedContextWindow {
    turn_id: String,
    model: Option<String>,
    tokens: i64,
}

impl ContextWindowTracker {
    pub fn associate_turn(&mut self, turn_id: &str, model: Option<&str>) {
        if let Some(window) = &mut self.window
            && window.turn_id == turn_id
        {
            window.model = model.map(str::to_owned);
        }
        self.turn_model = model.map(|model| (turn_id.to_owned(), model.to_owned()));
    }

    pub fn observe(
        &mut self,
        usage: &mut SessionUsage,
        turn_id: &str,
        has_response: bool,
        used: Option<i64>,
        capacity: Option<i64>,
    ) -> bool {
        let model = self
            .turn_model
            .as_ref()
            .filter(|(turn, _)| turn == turn_id)
            .map(|(_, model)| model.as_str());
        let cached = self
            .window
            .as_ref()
            .filter(|window| {
                window.turn_id == turn_id || (model.is_some() && model == window.model.as_deref())
            })
            .map(|window| window.tokens);
        let prior = (usage.context_used_tokens, usage.context_window_tokens);
        if has_response {
            usage.context_used_tokens = used;
            usage.context_window_tokens = capacity.or(cached);
        } else if let Some(window) = capacity
            && (cached.is_none() || usage.context_window_tokens != Some(window))
        {
            // A capacity-only observation cannot carry old occupancy onto a new window.
            usage.context_used_tokens = None;
            usage.context_window_tokens = Some(window);
        }
        usage.retain_valid_context();
        if let Some(tokens) = capacity {
            self.window = (tokens > 0).then(|| ObservedContextWindow {
                turn_id: turn_id.to_owned(),
                model: model.map(str::to_owned),
                tokens,
            });
        }
        prior != (usage.context_used_tokens, usage.context_window_tokens)
    }
}

impl SessionUsage {
    /// A measured occupancy remains valid when the window is absent.
    pub fn valid_context_used_tokens(&self) -> Option<i64> {
        self.context_used_tokens.filter(|used| {
            *used >= 0
                && self
                    .context_window_tokens
                    .is_none_or(|window| window > 0 && *used <= window)
        })
    }

    /// Returns an observed occupancy and its compatible context window.
    pub fn context_tokens(&self) -> Option<(i64, i64)> {
        self.valid_context_used_tokens()
            .zip(self.context_window_tokens)
    }

    pub fn retain_valid_context(&mut self) {
        self.context_used_tokens = self.valid_context_used_tokens();
        self.context_window_tokens = self.context_window_tokens.filter(|window| *window > 0);
    }

    pub fn normalized(mut self, harness: &str) -> Self {
        self.retain_valid_context();
        if let Some(tokens) = &mut self.cumulative_tokens {
            let capabilities = api::HarnessCapabilities::of(harness);
            tokens.input_tokens = if capabilities.session_input_includes_cache_reads {
                tokens
                    .input_tokens
                    .and_then(|prompt| subtract_cached_input(prompt, tokens.cache_read_tokens))
            } else {
                uncached_input(
                    capabilities.input_token_accounting,
                    tokens.input_tokens,
                    tokens.cache_read_tokens,
                    tokens.cache_write_tokens,
                )
            };
        }
        self
    }

    /// Validate one decoded session snapshot at its owning boundary. Absent
    /// members stay null; present counters must be nonnegative, the cost
    /// amount must be finite and nonnegative, and present text must be
    /// non-empty. Wrong types are rejected by deserialization before this.
    pub fn validate(&self) -> Result<()> {
        let counter = |name: &str, value: Option<i64>| {
            if value.is_some_and(|value| value < 0) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("session usage field {name} must be nonnegative"),
                ));
            }
            Ok(())
        };
        counter("context_used_tokens", self.context_used_tokens)?;
        counter("context_window_tokens", self.context_window_tokens)?;
        if let Some(tokens) = &self.cumulative_tokens {
            counter("cumulative_tokens.input_tokens", tokens.input_tokens)?;
            counter("cumulative_tokens.output_tokens", tokens.output_tokens)?;
            counter(
                "cumulative_tokens.cache_read_tokens",
                tokens.cache_read_tokens,
            )?;
            counter(
                "cumulative_tokens.cache_write_tokens",
                tokens.cache_write_tokens,
            )?;
        }
        if let Some(cost) = &self.cumulative_cost {
            if let Some(amount) = cost.amount
                && !(amount.is_finite() && amount >= 0.0)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "session usage field cumulative_cost.amount must be a finite nonnegative number",
                ));
            }
            if let Some(unit) = &cost.unit
                && unit.trim().is_empty()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "session usage field cumulative_cost.unit must be a non-empty string",
                ));
            }
        }
        if let Some(source) = &self.source
            && source.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "session usage field source must be a non-empty string",
            ));
        }
        counter("observed_at", self.observed_at)?;
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitCommand {
    pub id: String,
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    pub verb: String,
    #[serde(default = "empty_object")]
    pub args: Value,
    pub expected_generation: Option<i64>,
    pub expected_turn_id: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub probe: bool,
    /// Internal-only context metadata. Serde skip keeps it out of the command
    /// wire schema; Store admission persists it only for a bound review rule.
    #[serde(skip)]
    #[schemars(skip)]
    pub trusted_review_labels: Option<context::TrustedReviewLabels>,
}

impl SubmitCommand {
    pub fn kind(&self) -> CommandVerb {
        self.verb.as_str().into()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeEvent {
    pub kind: String,
    pub native_id: String,
    pub data: Value,
    /// Original native epoch milliseconds, when supplied by a verified producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<i64>,
}

impl NativeEvent {
    pub fn semantic_value(&self) -> Value {
        let mut value =
            serde_json::json!({"kind":self.kind,"native_id":self.native_id,"data":self.data});
        if let Some(ts) = self.ts {
            value["ts"] = serde_json::json!(ts);
        }
        value
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHealthUpdate {
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub health: String,
}

impl SourceHealthUpdate {
    pub fn new(
        agent_id: impl Into<String>,
        generation: i64,
        source: impl Into<String>,
        health: impl Into<String>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            generation,
            source: source.into(),
            health: health.into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent_id)?;
        if self.generation < 0
            || self.source.trim().is_empty()
            || !matches!(self.health.as_str(), "ok" | "slow" | "stale" | "error")
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid source health update",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceBatch {
    pub batch_id: String,
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub events: Vec<NativeEvent>,
    pub cursor: Option<String>,
}

impl SourceBatch {
    /// Headers and cursor have their own binding checks; this is exactly the
    /// existing canonical event-array digest retained in source_state.
    pub fn semantic_digest(&self) -> std::result::Result<[u8; 32], serde_json::Error> {
        canonical_json_sha256(&Value::Array(
            self.events
                .iter()
                .map(NativeEvent::semantic_value)
                .collect(),
        ))
    }
}

/// Ephemeral request field carrying a native command to daemon-side guards.
pub const COMMAND_GUARD_CONTEXT_FIELD: &str = "command_guard";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BatchAck {
    pub first_seq: i64,
    pub last_seq: i64,
    pub cursor: Option<String>,
    #[serde(default)]
    pub dropped_unclassified: i64,
    /// Input positions whose native kind or ID could not be bound.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused_native_fields: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_refusal: Option<PermissionRefusal>,
    /// Stop the exact commandless wake before handling its output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_wake_cancel: Option<NativeWakeCancellation>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeWakeCancellation {
    pub turn_id: String,
    pub reason: String,
    pub message: String,
}

/// Daemon refusal returned with the durable acknowledgement for one exact
/// native permission request. The source batch binds the Agent generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionRefusal {
    pub agent_id: String,
    pub generation: i64,
    pub request_id: String,
    pub turn_id: String,
    pub message: String,
}

/// Stream-loss boundary reported by the Codex producer via `source.gap`.
/// Plain I/O-free data: Store/host writers own the transaction handler.
/// `from`/`to` use the API wire keys as named.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceGap {
    pub gap_id: String,
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub families: Vec<String>,
    pub reason: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Stored stream-loss boundary acknowledgement.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceGapAck {
    pub gap_id: String,
    pub seq: i64,
}

/// Native observations for a reported cursor gap at a compaction terminal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionGapBoundary {
    pub native_ref: String,
    pub start_seq: Option<u64>,
    pub activity: Option<CompactionActivity>,
    pub usage: Option<CompactionUsageEcho>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CompactionActivity {
    Turn { turn_id: String },
    Command { command_id: String },
}

/// The provider figures echoed by the native terminal, without its summary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionUsageEcho {
    pub cost: f64,
    pub input_tokens: f64,
    pub output_tokens: f64,
    pub reasoning_tokens: f64,
    pub cache_read_tokens: f64,
    pub cache_write_tokens: f64,
}

/// Bounded machine signal for Muse native view-health episodes. The Muse
/// plugin authors these exact reason strings and the readback marker; the
/// three outcomes are exactly countable from the journal (see the Muse
/// harness page). Prefixes (not full reasons) are matched
/// so cursor-bearing suffixes stay free to evolve without breaking the count.
/// Marker key the readback-recovery path attaches to an otherwise unchanged
/// `turn.completed`; its only legal value is [`VIEW_RECOVERY_READBACK`].
pub const VIEW_RECOVERY_MARKER_FIELD: &str = "view_recovery";
pub const VIEW_RECOVERY_READBACK: &str = "readback";

/// Store-facing facts derived by the reducer; callers persist them atomically with
/// the event and next Agent projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    CommandTurnAssociated {
        command_id: String,
        turn_id: String,
        /// Effort the native turn request actually carried, when the plugin
        /// reported one. `None` invents nothing: the Store keeps the
        /// overlay value it already retained.
        #[serde(default)]
        effort: Option<String>,
    },
    /// The harness started this turn by itself; no command caused it.
    NativeTurnStarted {
        turn_id: String,
        trigger: String,
    },
    /// Native reclaimed a queued submit: its pre-minted turn never runs and
    /// no turn.started or turn.completed will follow for it. Settles the
    /// stranded send instead of leaving it dispatched forever.
    CommandTurnUnqueued {
        command_id: String,
        turn_id: String,
    },
    RequestPending {
        request_id: String,
        turn_id: String,
        pending: bool,
        #[serde(default)]
        kind: Option<String>,
        #[serde(default)]
        details: Option<Value>,
    },
    RequestClosed {
        request_id: String,
        turn_id: String,
    },
    MessageCompleted {
        command_id: Option<String>,
        turn_id: String,
        text: String,
    },
    TurnTerminal {
        command_id: Option<String>,
        turn_id: String,
        state: TurnState,
        status: Option<String>,
        #[serde(default)]
        outcome: Option<TurnOutcome>,
        #[serde(default)]
        native_status: Option<String>,
        final_text: Option<String>,
        #[serde(default)]
        usage: Option<TurnUsage>,
        completed_at: i64,
    },
    SessionUsageUpdated {
        usage: SessionUsage,
    },
}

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
    ArbitrationRetry => "arbitration_retry",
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
    /// Private, in-process only: set solely by [`AdmissionRefusal::error`] at
    /// the preflight call site. Never serialized, deserialized or settable by
    /// value, so a later error with the same code/where/origin never counts.
    #[serde(skip)]
    #[schemars(skip)]
    admission: Option<AdmissionRefusal>,
    #[serde(skip)]
    #[schemars(skip)]
    rpc_error_code: Option<Box<RpcErrorCode>>,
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

    /// Mutation-id format rejection shared by Store admission and the Router
    /// `goal.round` pre-check. It names `params.id` with the ULID format and
    /// the MCP omission rule, so a fresh agent learns the retry contract
    /// instead of hand-minting ids.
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
            rpc_error_code: None,
            persistence_failure: false,
        }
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
        self.rpc_error_code = Some(Box::new(RpcErrorCode {
            number,
            protocol_reply: false,
        }));
        self
    }

    /// Carry a locally selected JSON-RPC protocol reply code to its encoder.
    pub fn with_protocol_reply_code(mut self, number: i64) -> Self {
        self.rpc_error_code = Some(Box::new(RpcErrorCode {
            number,
            protocol_reply: true,
        }));
        self
    }

    /// Numeric code of a decoded peer error, never set by a local transport failure.
    pub fn received_rpc_code(&self) -> Option<i64> {
        self.rpc_error_code
            .as_deref()
            .filter(|code| !code.protocol_reply)
            .map(|code| code.number)
    }

    pub fn protocol_reply_code(&self) -> Option<i64> {
        self.rpc_error_code
            .as_deref()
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
    /// `class` is the [`ProviderRestrictionKind`] vocabulary (`rate_limit`,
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

/// Reduce one already-fenced native fact. Generation and source ownership are
/// checked by the Store before this function is called.
pub fn apply(agent: &Agent, event: &NativeEvent, now: i64) -> Result<(Agent, Vec<Effect>)> {
    if agent.observe_only {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observer metadata/history cannot reduce controlled native state",
        ));
    }
    if agent.state == AgentState::Unknown {
        return Err(Error::new(
            ErrorCode::Invalid,
            "unknown Agent state requires observe_only",
        ));
    }
    if agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::BadState,
            format!("Agent {} is already terminal", agent.id),
        ));
    }

    let mut next = agent.clone();
    let mut effects = Vec::new();

    match event.kind.as_str() {
        "session.ready" => {
            if agent.state != AgentState::Starting || agent.active_turn.is_some() {
                return Err(bad_state(event, "session.ready requires a starting Agent"));
            }
            if let Some(scope) = optional_native_scope(event)? {
                next.native_scope = Some(scope);
            }
            if let Some(native_ref) = optional_native_ref(event)? {
                next.native_ref = Some(native_ref);
            }
            if let Some(mut effective) = optional_effective(event)? {
                if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
                    && let Value::Object(fields) = &mut effective
                {
                    let model = fields.get("model").cloned().unwrap_or(Value::Null);
                    fields.insert("session_admitted_model".to_owned(), model.clone());
                    fields.insert("admitted_model".to_owned(), model);
                }
                next.effective = Some(effective);
            }
            next.state = AgentState::Idle;
        }
        "turn.started" => {
            if agent.state != AgentState::Idle || agent.active_turn.is_some() {
                return Err(bad_state(event, "turn.started requires an idle Agent"));
            }
            let turn_id = required_text(event, "turn_id")?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification {
                record_unverified_provider_model(&mut next, None);
            }
            if let Some(trigger) = optional_native_trigger(event)? {
                if event.data.get("command_id").is_some() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "a self-started native turn has no starting command",
                    ));
                }
                next.state = AgentState::Busy;
                next.active_turn = Some(turn_id.clone());
                effects.push(Effect::NativeTurnStarted { turn_id, trigger });
                next.updated_at = now;
                return Ok((next, effects));
            }
            let command_id = required_text(event, "command_id")?;
            let effort = optional_observed_effort(event)?;
            let model = optional_observed_model(event)?;
            next.state = AgentState::Busy;
            next.active_turn = Some(turn_id.clone());
            // Refresh the admitted native settings when the harness reports
            // what the native turn runs under (Codex reports the model and
            // effort its turn request carried, only under a `configure`
            // overlay; Muse reports the carried effort under an overlay): the
            // exact-turn association acknowledges native admission of those
            // values, so they read back verified as carried. Absent fields
            // invent nothing and a missing `effective` object is never
            // fabricated: only launch readback creates it.
            if let Some(Value::Object(effective)) = next.effective.as_mut() {
                if let Some(model) = model.as_deref() {
                    effective.insert("model".to_owned(), Value::String(model.to_owned()));
                    effective.insert("model_verified".to_owned(), Value::Bool(true));
                }
                if let Some(effort) = effort.as_deref() {
                    effective.insert("effort".to_owned(), Value::String(effort.to_owned()));
                    effective.insert("effort_verified".to_owned(), Value::Bool(true));
                }
            }
            effects.push(Effect::CommandTurnAssociated {
                command_id,
                turn_id,
                effort,
            });
        }
        "turn.input_bound" => {
            // A send the harness merged into its running self-started turn.
            // Store proves the turn is native and still has no command.
            require_live_turn(agent, event)?;
            effects.push(Effect::CommandTurnAssociated {
                command_id: required_text(event, "command_id")?,
                turn_id: required_text(event, "turn_id")?,
                effort: None,
            });
        }
        "turn.unqueued" => {
            // Native reclaimed a queued submit before launch. No agent state
            // moves: the pre-minted turn never ran, and the agent may be
            // busy with another turn by now. Store settles the stranded
            // send from its dispatched state.
            effects.push(Effect::CommandTurnUnqueued {
                command_id: required_text(event, "command_id")?,
                turn_id: required_text(event, "turn_id")?,
            });
        }
        "turn.model_observed" => {
            require_live_turn(agent, event)?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification {
                if let Some(mismatch) = event.data.get("model_mismatch") {
                    let mismatch: routing::ProviderModelMismatch =
                        serde_json::from_value(mismatch.clone()).map_err(|_| {
                            Error::new(
                                ErrorCode::Invalid,
                                "invalid provider model mismatch evidence",
                            )
                        })?;
                    mismatch.validate()?;
                    if let Some(Value::Object(effective)) = next.effective.as_mut() {
                        effective.insert("model".to_owned(), Value::Null);
                        effective.insert("model_verified".to_owned(), Value::Bool(false));
                        effective.remove("model_unverified_reason");
                        effective.insert(
                            "model_mismatch".to_owned(),
                            Value::String(mismatch.reason()),
                        );
                    }
                } else if event.data["model_unverified_reason"].as_str()
                    == Some(routing::PROVIDER_MODEL_UNNAMED)
                {
                    record_unverified_provider_model(
                        &mut next,
                        Some(routing::PROVIDER_MODEL_UNNAMED),
                    );
                } else {
                    record_serving_model(&mut next, required_text(event, "model")?);
                }
            } else {
                record_serving_model(&mut next, required_text(event, "model")?);
            }
        }
        "turn.notice" => {
            require_live_turn(agent, event)?;
            let notice: api::NativeNotice = serde_json::from_value(event.data.clone())
                .map_err(|_| Error::new(ErrorCode::Invalid, "native notice schema is invalid"))?;
            notice.validate()?;
            if notice.turn_id != required_text(event, "turn_id")? {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "native notice turn binding is inconsistent",
                ));
            }
        }
        "message.completed" => {
            require_live_turn(agent, event)?;
            let command_id = optional_command_id(event)?;
            let turn_id = required_text(event, "turn_id")?;
            let text = required_text(event, "text")?;
            if let Some(model) = optional_observed_model(event)? {
                record_serving_model(&mut next, model);
            }
            effects.push(Effect::MessageCompleted {
                command_id,
                turn_id,
                text,
            });
        }
        "request.opened" => {
            require_live_turn(agent, event)?;
            let request_id = required_text(event, "request_id")?;
            let turn_id = required_text(event, "turn_id")?;
            let kind = required_text(event, "kind")?;
            let mut details = optional_details(event)?;
            if let Some(existing) = agent.pending.iter().find(|p| p.id == request_id) {
                // Same binding, new offer: a harness may re-open its exact pending
                // id with updated details proven from its authentic native stream
                // (Muse multi-stage advances its current requirement this way).
                // Conflicting bindings still fail; identical replays stay idempotent.
                if existing.turn_id != turn_id || existing.kind != kind {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        format!(
                            "request.opened {request_id} conflicts with pending request for Agent {}",
                            agent.id
                        ),
                    ));
                }
                if let Some(refusal) = existing.details.get("guard_refusal")
                    && let Some(current) = details.as_object_mut()
                {
                    current.insert("guard_refusal".to_owned(), refusal.clone());
                }
                if existing.details != details
                    && let Some(slot) = next.pending.iter_mut().find(|p| p.id == request_id)
                {
                    slot.details = details.clone();
                }
                // State follows the pending set: open requests imply waiting.
                next.state = AgentState::Waiting;
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: true,
                    kind: Some(kind),
                    details: Some(details),
                });
            } else {
                next.pending.push(PendingRequest {
                    id: request_id.clone(),
                    turn_id: turn_id.clone(),
                    kind: kind.clone(),
                    details: details.clone(),
                });
                next.state = AgentState::Waiting;
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: true,
                    kind: Some(kind),
                    details: Some(details),
                });
            }
        }
        "request.resolved" | "request.closed" => {
            require_live_turn(agent, event)?;
            if event.kind == "request.closed" && event.data.get("command_id").is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "request.closed must not acknowledge a command",
                ));
            }
            if agent.state != AgentState::Waiting {
                return Err(bad_state(
                    event,
                    "request completion requires a waiting Agent",
                ));
            }
            let request_id = required_text(event, "request_id")?;
            let turn_id = required_text(event, "turn_id")?;
            let Some(pos) = agent
                .pending
                .iter()
                .position(|p| p.id == request_id && p.turn_id == turn_id)
            else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "{} {request_id} is not pending for Agent {} turn {turn_id}",
                        event.kind, agent.id
                    ),
                ));
            };
            next.pending.remove(pos);
            next.state = if next.pending.is_empty() {
                AgentState::Busy
            } else {
                AgentState::Waiting
            };
            if event.kind == "request.closed" {
                effects.push(Effect::RequestClosed {
                    request_id,
                    turn_id,
                });
            } else {
                effects.push(Effect::RequestPending {
                    request_id,
                    turn_id,
                    pending: false,
                    kind: None,
                    details: None,
                });
            }
        }
        "turn.completed" => {
            require_live_turn(agent, event)?;
            if event
                .data
                .get("native_followup_pending")
                .is_some_and(|pending| !pending.is_boolean())
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "turn.completed native_followup_pending must be a boolean",
                ));
            }
            let terminal = native_turn_terminal(event, now)?;
            if api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
                && event.data["model_unverified_reason"].as_str()
                    == Some(routing::PROVIDER_MODEL_UNNAMED)
            {
                record_unverified_provider_model(&mut next, Some(routing::PROVIDER_MODEL_UNNAMED));
            }
            // A harness-observed MCP inventory rides the terminal the same
            // way an observed model rides its message: merged as the only
            // change into the effective set, so a proven readback surfaces
            // while an unobserved one stays unknown.
            if let Some((servers, verified)) = optional_observed_mcp_servers(event)? {
                match &mut next.effective {
                    Some(Value::Object(effective)) => {
                        effective.insert("mcp_servers".to_owned(), servers);
                        effective.insert("mcp_servers_verified".to_owned(), Value::Bool(verified));
                    }
                    None => {
                        let mut effective = serde_json::Map::new();
                        effective.insert("mcp_servers".to_owned(), servers);
                        effective.insert("mcp_servers_verified".to_owned(), Value::Bool(verified));
                        next.effective = Some(Value::Object(effective));
                    }
                    Some(_) => {}
                }
            }
            next.state = AgentState::Idle;
            next.active_turn = None;
            next.pending.clear();
            effects.push(terminal);
        }
        "turn.unknown" => {
            // Live-host projection loss with failed view recovery: settle only
            // the active turn unknown. The host stays alive for stop/readback
            // and owner resolution, but the uncertain turn still fences the
            // next turn: a later send queues behind the unknown-turn gate
            // until the turn is explicitly resolved. Never a success or
            // failure outcome.
            require_live_turn(agent, event)?;
            let command_id = optional_command_id(event)?;
            let turn_id = required_text(event, "turn_id")?;
            // An inactivity verdict says nothing about native termination.
            // Preserve the live binding and its pending requests so exact
            // later facts can still be committed.
            if event.data["reason"].as_str() != Some(limits::NATIVE_PROGRESS_STALLED_REASON) {
                next.state = AgentState::Idle;
                next.active_turn = None;
                next.pending.clear();
            }
            effects.push(Effect::TurnTerminal {
                command_id,
                turn_id,
                state: TurnState::Unknown,
                status: None,
                outcome: Some(TurnOutcome::Unknown),
                native_status: None,
                final_text: None,
                usage: None,
                completed_at: now,
            });
        }
        "session.ended" => {
            if !matches!(
                agent.state,
                AgentState::Starting | AgentState::Idle | AgentState::Busy | AgentState::Waiting
            ) {
                return Err(bad_state(event, "session.ended requires a live Agent"));
            }
            if let Some(turn_id) = &agent.active_turn {
                if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
                    return Err(bad_state(
                        event,
                        "an active turn requires a busy or waiting Agent",
                    ));
                }
                effects.push(Effect::TurnTerminal {
                    command_id: None,
                    turn_id: turn_id.clone(),
                    state: TurnState::Unknown,
                    status: None,
                    outcome: None,
                    native_status: None,
                    final_text: None,
                    usage: None,
                    completed_at: now,
                });
            }
            next.state = AgentState::Stopped;
            next.active_turn = None;
            next.pending.clear();
        }
        "tool.started" | "tool.completed" | "hook.before_tool" => {
            // Pure watch facts: exact active-turn binding only, no state change.
            require_live_turn(agent, event)?;
        }
        "quota.observed" => {
            let observation: api::harness::QuotaObservation =
                serde_json::from_value(
                    event.data.get("observation").cloned().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "quota observation absent")
                    })?,
                )
                .map_err(|_| Error::new(ErrorCode::Invalid, "quota observation schema invalid"))?;
            observation.validate()?;
        }
        "session.usage" => {
            // Session-scoped usage snapshot for this Agent generation: no
            // turn binding (occupancy and cumulative cost are not turn
            // expenditure) and no projection change beyond the snapshot
            // itself. Turn-scoped validation stays unchanged.
            let mut usage = optional_session_usage(event)?.ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "session.usage requires a usage object")
            })?;
            usage.validate()?;
            usage.retain_valid_context();
            if usage.observed_at.is_none() {
                usage.observed_at = event.ts.or(Some(now));
            }
            effects.push(Effect::SessionUsageUpdated { usage });
        }
        // Store verifies the original terminal turn before merging usage.
        "turn.usage" => {}
        "session.context.compacted" => {
            if event.data.get("turn_id").is_some() {
                require_live_turn(agent, event)?;
            }
        }
        NATIVE_WARNING_EVENT => {
            NativeWarning::validate_data(&event.data, agent.native_ref.as_deref())?;
        }
        UNCLASSIFIED_NATIVE_EVENT => {}
        "tool.file.edited" => {
            require_live_turn(agent, event)?;
        }
        "tool.background_ended" => {
            // A harness background task can outlive the turn that started it.
            required_text(event, "turn_id")?;
            required_text(event, "item_id")?;
        }
        "hook.before_model" | "hook.after_tool" => {
            // Receipt authority stays in Store settlement: selection
            // (claim) requires the exact active turn, but a confirmed
            // receipt may reconcile a claimed Unknown after its native
            // terminal won the race. Store proves the exact claim,
            // generation and captured turn record; no projection change.
            required_text(event, "turn_id")?;
        }
        kind => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("unsupported native event kind: {kind}"),
            ));
        }
    }

    next.updated_at = now;
    Ok((next, effects))
}

/// Advisory code carried by the existing rollback-compatible native warning.
pub const MUSE_WORKFLOW_CHILD_CODE: &str = "muse_workflow_child";

/// Parent binding of an observational workflow revision. A child has no
/// independent control, turn, or session identity in Swarm.
pub fn workflow_child_parent(data: &Value) -> Result<(&str, &str)> {
    let text = |key: &str| {
        data[key]
            .as_str()
            .filter(|value| !value.trim().is_empty() && !value.chars().any(char::is_control))
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "invalid native workflow child fact"))
    };
    for key in ["workflow_run_id", "item_id", "child_id", "status"] {
        text(key)?;
    }
    if data["revision"]
        .as_i64()
        .is_none_or(|revision| revision <= 0)
        || data["attempt"].as_i64().is_none()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid native workflow child revision",
        ));
    }
    Ok((text("session_id")?, text("turn_id")?))
}

fn record_serving_model(agent: &mut Agent, model: String) {
    if let Value::Object(effective) = agent.effective.get_or_insert_with(empty_object) {
        effective.insert("model".to_owned(), Value::String(model));
        effective.insert("model_verified".to_owned(), Value::Bool(true));
        effective.remove("model_unverified_reason");
        effective.remove("model_mismatch");
    }
}

fn record_unverified_provider_model(agent: &mut Agent, reason: Option<&str>) {
    if let Some(Value::Object(effective)) = agent.effective.as_mut() {
        let model = effective
            .get("admitted_model")
            .cloned()
            .unwrap_or(Value::Null);
        effective.insert("model".to_owned(), model);
        effective.insert("model_verified".to_owned(), Value::Bool(false));
        if let Some(reason) = reason {
            effective.insert(
                "model_unverified_reason".to_owned(),
                Value::String(reason.to_owned()),
            );
        } else {
            effective.remove("model_unverified_reason");
        }
    }
}

/// An adapter's exact-turn `turn.completed` for a turn the daemon's recovery
/// already settled `unknown` in this live generation. The terminal is
/// evidence that resolves that turn (docs/spec/api.md, turn resolution): it
/// returns the same turn-terminal effect as the live terminal, while the
/// projection stays unchanged because the turn left it at settlement. The
/// Store proves the stored recovery settlement and the exact send binding
/// in the same transaction before using this.
pub fn resolve_recovered_turn(agent: &Agent, event: &NativeEvent, now: i64) -> Result<Effect> {
    if agent.observe_only {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "observer metadata/history cannot reduce controlled native state",
        ));
    }
    if agent.state == AgentState::Unknown || agent.is_terminal() {
        return Err(bad_state(event, "turn resolution requires a live Agent"));
    }
    if event.kind != "turn.completed" {
        return Err(bad_state(
            event,
            "only a native turn.completed resolves a recovered turn",
        ));
    }
    if agent.active_turn.as_deref() == Some(required_text(event, "turn_id")?.as_str()) {
        return Err(bad_state(event, "the active turn settles through apply"));
    }
    // Validated like the live terminal; session metadata is not merged.
    optional_observed_mcp_servers(event)?;
    native_turn_terminal(event, now)
}

/// The turn-terminal effect a native `turn.completed` carries.
fn native_turn_terminal(event: &NativeEvent, now: i64) -> Result<Effect> {
    Ok(Effect::TurnTerminal {
        command_id: optional_command_id(event)?,
        turn_id: required_text(event, "turn_id")?,
        state: TurnState::Completed,
        status: Some(required_text(event, "status")?),
        outcome: optional_outcome(event)?,
        native_status: optional_native_status(event)?,
        final_text: optional_text(event, "final_text")?,
        usage: optional_usage(event)?,
        completed_at: now,
    })
}

fn require_live_turn(agent: &Agent, event: &NativeEvent) -> Result<()> {
    let turn_id = required_text(event, "turn_id")?;
    if agent.active_turn.as_deref() != Some(turn_id.as_str()) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            format!(
                "{} turn_id does not match Agent {} active turn",
                event.kind, agent.id
            ),
        ));
    }
    if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
        return Err(bad_state(event, "event requires a busy or waiting Agent"));
    }
    Ok(())
}

fn required_text(event: &NativeEvent, field: &str) -> Result<String> {
    event
        .data
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} requires non-empty string field {field}", event.kind),
            )
        })
}

/// The bound send of a turn fact. Only a self-started native turn omits it,
/// which Store proves against the exact turn row.
fn optional_command_id(event: &NativeEvent) -> Result<Option<String>> {
    if event.data.get("command_id").is_none() {
        return Ok(None);
    }
    required_text(event, "command_id").map(Some)
}

/// Bounded label of what started a native turn, kept for readback.
fn optional_native_trigger(event: &NativeEvent) -> Result<Option<String>> {
    const MAX_NATIVE_TRIGGER_BYTES: usize = 64;
    if event.data.get("native_trigger").is_none() {
        return Ok(None);
    }
    let trigger = required_text(event, "native_trigger")?;
    if trigger.len() > MAX_NATIVE_TRIGGER_BYTES || trigger.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "turn.started native_trigger must be a short plain label",
        ));
    }
    Ok(Some(trigger))
}

/// Merge source for a harness-observed MCP inventory carried on a turn
/// terminal (Claude `system`/`init` via its plugin): an array of
/// `{name, status}` objects plus the verification flag. Absent together
/// means unobserved (no merge); a half-present or malformed pair is an
/// invalid event, never a silent partial readback.
fn optional_observed_mcp_servers(event: &NativeEvent) -> Result<Option<(Value, bool)>> {
    const MAX_MERGED_MCP_SERVERS: usize = 1024;
    const MAX_MERGED_MCP_TEXT_LEN: usize = 256;
    let servers = event.data.get("mcp_servers");
    let verified = event.data.get("mcp_servers_verified");
    match (servers, verified) {
        (None | Some(Value::Null), None | Some(Value::Null)) => Ok(None),
        (Some(Value::Array(entries)), Some(Value::Bool(verified))) => {
            if entries.len() > MAX_MERGED_MCP_SERVERS {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("{} field mcp_servers exceeds its bound", event.kind),
                ));
            }
            for entry in entries {
                let valid = entry.as_object().is_some_and(|object| {
                    object
                        .get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|name| {
                            !name.trim().is_empty() && name.len() <= MAX_MERGED_MCP_TEXT_LEN
                        })
                        && object
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|status| {
                                !status.trim().is_empty() && status.len() <= MAX_MERGED_MCP_TEXT_LEN
                            })
                });
                if !valid {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "{} field mcp_servers must be name/status objects",
                            event.kind
                        ),
                    ));
                }
            }
            Ok(Some((Value::Array(entries.clone()), *verified)))
        }
        _ => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} fields mcp_servers and mcp_servers_verified must be a server array and a boolean together",
                event.kind
            ),
        )),
    }
}

fn optional_observed_model(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("model") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.trim().is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field model must be a string", event.kind),
        )),
    }
}

fn optional_observed_effort(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("effort") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.trim().is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field effort must be a string", event.kind),
        )),
    }
}

fn optional_outcome(event: &NativeEvent) -> Result<Option<TurnOutcome>> {
    match event.data.get("outcome") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => TurnOutcome::parse(value).map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} field outcome must be a canonical turn outcome",
                    event.kind
                ),
            )
        }),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field outcome must be a string", event.kind),
        )),
    }
}

fn optional_native_status(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_status") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} field native_status must be a non-empty string",
                event.kind
            ),
        )),
    }
}

fn optional_text(event: &NativeEvent, field: &str) -> Result<Option<String>> {
    match event.data.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field {field} must be a string", event.kind),
        )),
    }
}

fn optional_usage(event: &NativeEvent) -> Result<Option<TurnUsage>> {
    match event.data.get("usage") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => {
            serde_json::from_value(event.data["usage"].clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("{} field usage must be a usage object", event.kind),
                )
            })
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field usage must be a usage object", event.kind),
        )),
    }
}

fn optional_session_usage(event: &NativeEvent) -> Result<Option<SessionUsage>> {
    match event.data.get("usage") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => {
            serde_json::from_value(event.data["usage"].clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("{} field usage must be a session usage object", event.kind),
                )
            })
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field usage must be a session usage object", event.kind),
        )),
    }
}

fn optional_native_scope(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_scope") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!(
                "{} field native_scope must be a non-empty string",
                event.kind
            ),
        )),
    }
}

fn optional_native_ref(event: &NativeEvent) -> Result<Option<String>> {
    match event.data.get("native_ref") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field native_ref must be a non-empty string", event.kind),
        )),
    }
}

fn optional_effective(event: &NativeEvent) -> Result<Option<Value>> {
    match event.data.get("effective") {
        None | Some(Value::Null) => Ok(None),
        Some(effective @ Value::Object(_)) => {
            context::validate_steer_delivery(effective)?;
            Ok(Some(effective.clone()))
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field effective must be an object", event.kind),
        )),
    }
}

fn optional_details(event: &NativeEvent) -> Result<Value> {
    match event.data.get("details") {
        None | Some(Value::Null) => Ok(empty_object()),
        Some(Value::Object(_)) => Ok(event.data["details"].clone()),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("{} field details must be an object", event.kind),
        )),
    }
}

fn bad_state(event: &NativeEvent, message: &str) -> Error {
    Error::new(ErrorCode::BadState, format!("{}: {message}", event.kind))
}

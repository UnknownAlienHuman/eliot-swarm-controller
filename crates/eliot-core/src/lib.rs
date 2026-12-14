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

mod agent;
mod agent_start;
mod background_wake;
mod canonical;
mod command;
mod context;
mod diagnostics;
mod error;
mod harness_check;
mod ids;
mod mcp_policy;
mod naming;
mod native_child;
mod native_data;
mod native_store;
mod observe;
mod presentation;
mod process;
mod provider_scope;
mod reducer;
mod remote_call;
mod restart;
mod routing;
mod secrets;
mod source;
mod source_handoff;
mod task_execution;
mod usage;
mod verbatim;
mod workspace;

pub(crate) use agent::wire_enum;
use canonical::empty_object;
pub(crate) use presentation::fenced_untrusted_len;
pub(crate) use provider_scope::validate_retained_provider_scope;
use provider_scope::{invalid_provider_scope, valid_name, validate_provider_scope};

pub use agent::{
    Agent, AgentControl, AgentOrigin, AgentState, Command, CommandState, Event, EventCause,
    EventSubject, PendingRequest, SubmitCommand, Turn, TurnOutcome, TurnResolutionSource,
    TurnState,
};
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
pub use error::{
    AdmissionRefusal, BoundedCode, DAEMON_RESTART_REASON, Error, ErrorCode, FailureOrigin,
    InvalidParam, MAX_FAILURE_CODE_CHARS, MAX_FAILURE_MESSAGE_CHARS,
    MAX_FAILURE_ORIGIN_EVIDENCE_CHARS, MAX_FAILURE_WHERE_CHARS, MAX_NTSTATUS_CHARS,
    OWNER_MARKED_LOST_REASON, PLUGIN_EXIT_WHERE, PLUGIN_ROOT_EXITED_REASON, ProcessExit, Result,
    STORE_WRITER_RECOVERING, bound_chars, normalize_failure_where, swarm_loss_location,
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
pub use presentation::{
    count_words, elapsed_milliseconds_words, fence_untrusted_prefix, fence_untrusted_text,
    origin_words, parse_elapsed_duration, parse_rfc3339_epoch_nanos, parse_rfc3339_timestamp_ms,
    reason_message, reason_words, swarm_note, swarm_note_with_trusted_review_labels,
};
pub use process::{ProcessIdentity, ProcessRecord, ProcessSample, ProcessSnapshot, ProcessState};
pub use reducer::{
    Effect, MUSE_WORKFLOW_CHILD_CODE, apply, resolve_recovered_turn, workflow_child_parent,
};
pub use remote_call::{
    REMOTE_ACCESS_PRINCIPAL_PREFIX, RemoteAccessGrant, RemoteCallContext, RemoteIdentity,
    RemoteManagerGrant, remote_scope_refusal,
};
pub use restart::{
    CONTINUE_FROM_STOP_ARG, RESTART_PRINCIPAL, UPDATE_STOP_PREPARATION_ARG, UPDATE_STOP_RESUME_ARG,
    format_restart_interrupted_turn_note_body,
};
pub use routing::{
    AcceptedRouteBinding, CODEX_AMBIGUOUS_RESPONSE_429, CYBER_POLICY_REFUSAL,
    MAX_AUTOMATIC_PROVIDER_PROBES, MAX_PROVIDER_RESET_HORIZON_MS, PROVIDER_LAUNCH_OVERRIDE_FIELDS,
    PROVIDER_MODEL_UNNAMED, PROVIDER_PROBE_LAUNCH_ARG, PROVIDER_PROBE_PROMPT, ProviderHold,
    ProviderHoldSource, ProviderHoldState, ProviderModelMismatch, ProviderRestriction,
    ProviderRestrictionKind, RouteBinding, RouteQuotaStatus, RouteSkip, RouteSkipReason,
    RoutingConfig, RoutingDecision, UNATTRIBUTED_PROVIDER_HOLD_REASON, frozen_provider_scope,
    frozen_provider_scope_for, growth_switch_authority_matches, handoff_authority_refusal,
    is_unattributed_provider_hold, model_hold_scope, provider_failover_authority_matches,
    provider_profile_refusal_marker, provider_response_route_key, provider_switch_authority,
    validate_profile_name, validate_routing_role, withheld_fresh_session_matches,
};
pub use secrets::SecretPolicy;
pub use source::{
    BatchAck, COMMAND_GUARD_CONTEXT_FIELD, CompactionActivity, CompactionGapBoundary,
    CompactionUsageEcho, NativeEvent, NativeWakeCancellation, PermissionRefusal, SourceBatch,
    SourceGap, SourceGapAck, SourceHealthUpdate, VIEW_RECOVERY_MARKER_FIELD,
    VIEW_RECOVERY_READBACK,
};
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
pub use usage::{
    ContextWindowTracker, SessionCost, SessionTokenTotals, SessionUsage, TurnUsage,
    reported_token_total, usage_counter,
};
pub use verbatim::{display_path, verbatim_path, workspace_path_key};
pub use workspace::{
    AgentEdit, FileChangeHint, FrozenSetupFile, GeneratedWorktreeNaming, GitBaseDependency,
    GitBaseline, GitCommit, GitHintPage, GitPathStatus, GitSnapshot, GitUpstreamMoved,
    GitUpstreamTip, GitWorkProbe, PROJECT_POLICY_APPLIED_ARG, WorkspaceBranchDrift,
    WorkspaceCancelOutcome, WorkspaceCreationOutcome, WorkspaceDetachedDrift, WorkspaceGitCheckout,
    WorkspaceHeadIdentity, WorkspacePhase, WorkspacePreparation, WorkspacePreparationInput,
    WorkspaceRemovalOutcome, WorkspaceSetup, WorkspaceSetupArg, WorkspaceSetupOutcome,
};

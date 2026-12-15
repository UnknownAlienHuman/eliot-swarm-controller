//! Durable Task Attempt execution, runtime outbox and recovery custody.

use super::tasks::{
    CYBER_POLICY_ROUTE_WAIT, CYBER_POLICY_WAIT, INFRA_TASK_CUSTODY_OPEN, LEGACY_LOCAL_INFRA_KIND,
    TASK_CYBER_POLICY_REFUSED, TASK_INFRA_PROBES, TASK_INTEGRATION_RETRY_READY,
    TASK_LOCAL_INFRA_RETRIES, TaskAdmission, TaskAdmissionOutcome, enum_text,
    insert_task_admission_tx, latest_task_cyber_policy_refusal_on, replay, task_summary,
};
use super::*;
use eliot_core::hex_digest;
pub use runtime::TaskControllerAction;

mod admission_gate;
mod adoption;
mod analysis;
mod claim;
mod claim_admission;
mod corrections;
mod detector;
mod dispatch;
mod edits;
mod facts;
mod infra;
mod intents;
mod launch;
mod management;
mod owner_control;
mod projections;
mod providers;
mod recovery;
mod remote;
mod restart_cleanup;
mod rework;
pub(super) mod runtime;
mod scheduling;
mod source;
mod stop;
mod transitions;
mod turn_control;
mod turns;
mod usage_history;
mod workspaces;

pub use analysis::{TaskAnalysisAdmission, TaskAnalysisRoute, verdict_assignment_unavailable};
pub(crate) use analysis::{accepted_code_review_on, enter_task_analysis_tx};
pub use claim::{TaskClaimCandidate, TaskClaimInput, TaskClaimOutcome};
use claim_admission::*;
pub use corrections::TaskCorrectionReadback;
pub(super) use corrections::settle_task_input_corrections;
pub use detector::{TaskDetectorSteer, TaskStopCallback, TaskStopDecision, TaskTurnCapture};
pub(super) use detector::{record_task_turn_observation_tx, settle_unreported_turn_tx};
pub use dispatch::TaskRevisionOutcome;
pub(crate) use edits::{
    decide_dependency_gate_tx, decide_verdict_gate_tx, task_held_resume_on, verdict_task_gate_on,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason, ClaimFacts,
    CommandScope, NativeWorkEvidence, ProcessIdentity, TaskAttempt, TaskEditRuntime,
    TaskExecutionEvent, TaskExecutionFact, TaskExecutionIntent, TaskExecutionState, TaskFactKind,
    TaskFactReceipt, TaskFactRequest, WorkspacePreparationInput,
    api::{
        ProjectRegistrationView, RouteExecutableIdentity, RouteQualificationBinding,
        RouteQualificationStatus, TaskAdoptRequest, TaskAdoptResponse, TaskAdoptionState,
        TaskCancelRequest, TaskCreateRequest, TaskDefinition, TaskEditRequest,
        TaskGateDecisionRequest, TaskGateSubject, TaskGateView, TaskManagerStartRequest,
        TaskManagerStartResponse, TaskMode, TaskMutationResponse, TaskPlanChild, TaskPlanRequest,
        TaskPlanResponse, TaskPlanSection, TaskPlanStatus, TaskStatus, TaskSummary,
        WorkflowDefinition,
    },
    reduce_task_execution,
};
use facts::validate_task_credential_digest;
pub use infra::TaskInfraProbe;
pub(crate) use infra::schedule_local_retry_tx;
pub use intents::{
    TASK_ADOPTION_PROJECT_DRIFT, TaskClaimBlockerTransition, TaskDispatchState, TaskIntentKind,
    TaskIntentWork, TaskLaunchRefusal, TaskRuntimeIntent, TaskStopProof, TaskWip,
};
use intents::{
    TaskIntentReason, insert_task_intent_tx, retain_remote_control_intents_tx,
    retained_route_matches, settle_remote_control_intents_tx, settle_remote_start_intent_tx,
    settle_task_stop_on, supersede_cancelled_task_dispatches_tx, supersede_paused_task_commands_tx,
    task_intent_reason_on, write_task_intent_reason_tx,
};
pub(crate) use intents::{record_task_source_cursor_tx, write_runtime_receipt};
pub(crate) use projections::{TaskOwnerWaitRow, owner_inbox_task_waits, task_workspace_owner_wait};
use providers::hold_running_task_provider_auth_tx;
pub(crate) use providers::task_account_blocker_on;
pub(crate) use remote::load_remote_runtime_on;
pub use remote::{RemoteProviderStateClass, TaskRemoteImportBinding, TaskRemoteRuntime};
pub(crate) use restart_cleanup::{
    RELEASED_TASK_WORKSPACE, TASK_WORKSPACE_CLEANUP_FOR_START, TASK_WORKSPACE_CLEANUPS,
    TaskRestartCleanReleaseAuthorization, task_restart_clean_release_authorization_on,
    task_restart_clean_release_authorization_valid_on,
};
pub use rework::TaskIntegrationRework;
pub(super) use rework::task_integration_rework_on;
use rework::workspace_binding_on;
use runtime::{
    TASK_RUNTIME_DISPATCH, begin_task_start_tx, decode_runtime_json, encode_runtime_json,
    load_task_runtime_intent_on, read_intent_scopes, read_runtime_enum, read_runtime_enum_from_row,
    reconcile_edited_start_on, require_bound_executor_start_on, require_native_key,
    route_qualification_is_exact, runtime_enum_text, scope_matches_attempt,
    validate_process_identity,
};
pub(crate) use scheduling::REMOTE_IMPORT_WORK;
use scheduling::{
    TASK_MANAGER_AUTO_DUE, TASK_MANAGER_CLAIM_OWNER, TASK_MANAGER_CONTROLLER, TASK_MANAGER_ELIGIBLE,
};
use serde::{Deserialize, Serialize};
pub use source::TaskTerminalReadback;
use source::{
    decode_wip, last_task_terminal_turn_on, require_task_terminal_turn, task_custody_wait_thread,
    task_terminal_outcome, task_terminal_turn_binding, unproven_task_terminal_turn, wip_start_on,
};
pub(crate) use source::{
    require_task_source_scope_on, task_source_runtime_on, task_terminal_readback_for_turn_on,
};
use stop::{begin_task_stop_on, close_pending_on};
use transitions::{
    authorize_edited_attempt_tx, retain_task_session, settle_noncurrent_remote_attempt_tx,
    settle_task_detector_turn_tx,
};
pub(crate) use transitions::{
    load_task_attempt_on, load_task_execution_state_on, persist_task_execution_transition_tx,
    persist_task_result_transition_tx, require_current_task_scope_on, task_check_continuation_on,
};
pub use turn_control::TaskTurnAdmission;
pub(super) use turn_control::validate_turn_control_fact;
use usage_history::settle_parked_executor_budget_tx;
pub(crate) use usage_history::{native_child_usage_turn, settle_task_budget_receipt_tx};
pub use workspaces::{TaskWorkspaceCustody, TaskWorkspaceCustodyRow, TaskWorkspaceHandoff};
pub(crate) use workspaces::{
    TaskWorkspaceReadback, task_cleanup_workspace_on, task_workspace_custody_page_on,
};

/// Read-only evidence. The writer rechecks custody and mutable inputs before settlement.
pub struct PreparedTaskStop {
    scope: CommandScope,
    proof: TaskStopProof,
    encoded: String,
    process: Option<String>,
    binding: source::TaskTurnBinding,
    terminal: Option<(i64, String)>,
    wip: Option<String>,
    high_water: i64,
    budget_receipts: Vec<usage_history::ParkedExecutorBudgetReceipt>,
}

pub struct TaskWipPlan<'a> {
    wip: &'a TaskWip,
    encoded: String,
}

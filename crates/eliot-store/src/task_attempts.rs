//! Task assignments and results. The assigned Agent owns execution.

use super::tasks::{
    CYBER_POLICY_ROUTE_WAIT, CYBER_POLICY_WAIT, TASK_CYBER_POLICY_REFUSED, TaskAdmission,
    TaskAdmissionOutcome, enum_text, insert_task_admission_tx, latest_task_cyber_policy_refusal_on,
    replay, task_summary,
};
use super::*;
pub use controller::TaskControllerAction;

mod admission_gate;
mod adoption;
mod analysis;
pub(crate) mod checkpoint;
mod claim;
mod claim_admission;
mod edits;
mod facts;
mod infra;
mod launch;
mod management;
mod owner_control;
pub(crate) use owner_control::pause_agent_task_tx;
mod controller;
mod detector;
mod projections;
mod providers;
mod restart_cleanup;
mod rework;
mod scheduling;
mod transitions;
mod usage_history;
mod workspaces;

pub use analysis::{TaskAnalysisAdmission, TaskAnalysisRoute, verdict_assignment_unavailable};
pub(crate) use analysis::{
    accepted_code_review_on, close_terminal_analysis_tx, enter_task_analysis_tx,
};
pub use claim::{TaskClaimCandidate, TaskClaimInput, TaskClaimOutcome};
use claim_admission::*;
pub(crate) use detector::{lost_assignment_tx, settle_observed_report_tx};
pub(crate) use edits::{
    decide_dependency_gate_tx, decide_verdict_gate_tx, task_held_resume_on, verdict_task_gate_on,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason, ClaimFacts,
    CommandScope, NativeWorkEvidence, ProcessIdentity, TaskAttempt, TaskEditRuntime,
    TaskExecutionEvent, TaskExecutionFact, TaskExecutionIntent, TaskExecutionState, TaskFactKind,
    TaskFactReceipt, TaskFactRequest, WorkspacePreparationInput,
    api::{
        ProjectRegistrationView, TaskAdoptRequest, TaskAdoptResponse, TaskAdoptionState,
        TaskCancelRequest, TaskCreateRequest, TaskDefinition, TaskEditRequest,
        TaskGateDecisionRequest, TaskGateSubject, TaskGateView, TaskManagerStartRequest,
        TaskManagerStartResponse, TaskMode, TaskMutationResponse, TaskPlanChild, TaskPlanRequest,
        TaskPlanResponse, TaskPlanSection, TaskPlanStatus, TaskStatus, TaskSummary,
        WorkflowDefinition,
    },
    reduce_task_execution,
};
use facts::task_agent_scope_on;
pub(crate) use infra::retain_infra_failure_tx;
pub(crate) use launch::{agent_command_failed_tx, agent_start_result_tx};
pub(crate) use projections::{TaskOwnerWaitRow, owner_inbox_task_waits};
pub(crate) use providers::{provider_failed_tx, task_account_blocker_on};
pub(crate) use restart_cleanup::{
    CLEANUP_FACT_WAIT, CUSTODY_BLOCKED_CLEANUP, RELEASED_TASK_WORKSPACE,
    TASK_WORKSPACE_CLEANUP_FOR_START, TASK_WORKSPACE_CLEANUPS,
    TaskRestartCleanReleaseAuthorization, task_restart_clean_release_authorization_on,
    task_restart_clean_release_authorization_valid_on,
};
pub use rework::TaskIntegrationRework;
pub(super) use rework::{accepted_base_on, rework_instructions_on, task_integration_rework_on};
use scheduling::{
    TASK_MANAGER_AUTO_DUE, TASK_MANAGER_CLAIM_OWNER, TASK_MANAGER_CONTROLLER, TASK_MANAGER_ELIGIBLE,
};
use serde::{Deserialize, Serialize};
pub(crate) use transitions::{
    load_task_attempt_on, load_task_execution_state_on, persist_task_execution_transition_tx,
    persist_task_result_transition_tx, require_current_task_scope_on, task_check_continuation_on,
};
pub use workspaces::{
    TaskCheckpointWatch, TaskWorkspaceCustody, TaskWorkspaceCustodyRow, TaskWorkspaceHandoff,
};
pub(crate) use workspaces::{
    TaskWorkspaceReadback, task_cleanup_workspace_on, task_workspace_custody_page_on,
};

use transitions::authorize_edited_attempt_tx;
pub(crate) use transitions::{
    agent_task_scope_on, request_input_tx, task_agent_on, task_start_scope_on,
};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimBlockerTransition {
    pub task_id: String,
    pub project_id: String,
    pub transition_key: String,
    pub reason: ClaimBlockerReason,
    pub blocking_ids: Vec<String>,
    pub detail: Option<String>,
    pub retry_at_ms: Option<i64>,
    pub changed_at_ms: i64,
    pub next_step: String,
    pub owner_action: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskWip {
    pub parent: String,
    pub commit: String,
}

impl TaskWip {
    pub fn reference(&self) -> String {
        format!("refs/swarm/wip/{}", self.commit)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskStopProof {
    ProcessExited {
        identity: ProcessIdentity,
        exit_code: Option<i32>,
        observed_at_ms: i64,
    },
    ConfirmedAbsent {
        observed_at_ms: i64,
    },
}

pub const TASK_ADOPTION_PROJECT_DRIFT: &str = "task.adoption.project_drift";

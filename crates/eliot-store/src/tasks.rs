//! Sole writer for durable Tasks, their admission receipts and Git export intents.

use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::api::{
    TaskCreateRequest, TaskDefinition, TaskEditRequest, TaskGateDecisionRequest, TaskGateState,
    TaskGateSubject, TaskGateView, TaskKind, TaskListRequest, TaskListResponse, TaskMode,
    TaskMutationResponse, TaskPlanChild, TaskPlanRequest, TaskPlanResponse, TaskReportScope,
    TaskResult, TaskStatus, TaskSummary, WorkflowDefinition, is_git_oid,
};

mod admission;
mod aggregate;
mod authority;
mod edits;
mod export;
mod launch;
mod owner_wait;
mod queries;
mod review;
mod transitions;
mod waits;

pub(super) use admission::{
    TaskAdmission, TaskAdmissionOutcome, admission_response, approve_deferred_dependency_edit_tx,
    control_position, create_folder_task_tx, folder_task_create_receipt_on,
    insert_task_admission_tx, record_review_owner_approval_tx, record_task_control_tx,
    supersede_owner_pauses_tx, task_control_context, task_control_replay_active,
    write_task_plan_receipt_tx,
};
pub use admission::{TaskControlReader, read_task_control_store};
use admission::{control_error, finish_task_edit_receipt_tx, record_project_manager_receipt_tx};
pub use aggregate::*;
pub(super) use authority::*;
pub use edits::*;
pub use export::*;
pub use launch::*;
pub(super) use owner_wait::{
    analyst_report_repair_on, blocked_scan_finding_on, blocker_text_on, task_owner_wait_on,
    unresolved_scanner_on,
};
pub(super) use queries::*;
pub(super) use review::*;
pub(super) use transitions::*;
pub use waits::*;

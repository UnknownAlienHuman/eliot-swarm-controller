use super::*;
use eliot_core::ErrorCode;

mod actions;
mod checkout;
mod git_effect;
mod legacy_restore;
mod persistence;
mod preparation;
mod queries;
mod recovery;
mod removal;

/// The Inbox and the Owner decision must require the same no-write proof.
pub(crate) fn unwritten_removal_phase(
    marker: core::WorkspaceMarker<'_>,
    id: &str,
) -> Option<WorkspacePhase> {
    marker.previous_phase.filter(|phase| {
        matches!(phase, WorkspacePhase::Ready | WorkspacePhase::Failed)
            && marker.removal_id() == Some(id)
            && marker.native_git_write_dispatched == Some(false)
            && marker.removal_write_guard.is_none()
    })
}

/// Read-only classification of the exact retained Workspace refusal.
pub(super) enum RetainedRemoval {
    CheckGit(String),
}

pub(super) use checkout::{checkout_target_matches, native_branch_checkout};
pub(super) use git_effect::{
    preserve_native_git_write_marker, preserve_workspace_stop_id,
    preserve_worktree_creation_identity,
};
pub(super) use legacy_restore::{reconcile_checkpoint_restores, restore_reservation};
pub(super) use persistence::{
    admit_workspace_preparation, delete_agent_tree_workspaces_tx, persist_workspace,
    reconcile_no_write_removal_tx, record_work_commit_outcome_tx, reserve_workspace,
    resolve_legacy_removal_tx, settle_task_cleanup_workspace_tx, settle_task_creation,
    transfer_workspace_custody, workspace_event, workspace_mutator,
};
pub(super) use preparation::{
    gate_workspace_start, launch_snapshot_with_native_store, managed_path_contains,
    overlaps_task_workspace, require_absolute_workspace_path, require_managed_path_ready,
    settle_preparation_command, validate_workspace_input, workspace_paths_overlap,
};
pub use queries::{
    MAX_WORKTREE_ACL_JOURNAL_BYTES, StandWorkspaceRecord, oversized_worktree_acl_journal,
};
pub(super) use queries::{load_workspace, load_workspace_by_path, workspace_cancel_requested};
pub(super) use recovery::{
    pending_workspace_for_stop, recover_workspace_cancellations, recover_workspaces,
    resolve_failed_removal_tx,
};
use removal::removal_target;
pub(super) use removal::{
    MISSING_WORKTREE_RESUBMIT_MS, WORKSPACE_REMOVAL_QUIET_MS, assignment_overlaps_workspace,
    require_workspace_owner_deletable, require_workspace_removable, workspace_has_borrowers,
    workspace_has_writers, workspace_removal_fence_tx,
};

//! Artifact custody and durable, non-replayed cleanup attempts.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::*;

mod apply;
mod custody;
mod inventory;
mod ledger;
pub use ledger::stage_git_query_snapshot;
mod native;
mod reconciliation;
mod replay;
mod reservations;

pub(super) use apply::{
    CleanupAdmission, latest_cleanup_sweep_decisions, require_manager_cleanup_dispatch,
};
pub use apply::{CleanupJobReceipt, cleanup_worktree_command_id};
use custody::cleanup_terminal;
pub(super) use custody::require_no_cleanup_attempt;
pub use custody::{RegisteredBranches, WorktreeScratchBinding};
pub use inventory::CleanupInventoryPage;
pub(super) use inventory::{
    InitialCleanupDiscovery, PENDING_CLEANUP_INDEX, pending_native_only_agents,
};
use inventory::{PENDING_CLEANUP_ITEMS, PENDING_NATIVE_ONLY};
use ledger::STARTUP_NATIVE_SESSION_PURPOSE;
pub(crate) use ledger::scratch;
pub(super) use ledger::{
    CLEANUP_PLAN_AGE, ChatDirectoryResume, CleanupPrune, REMOVED_ARTIFACT,
    WorkspaceArtifactTransfer, artifact_tombstone_select, cleanup_metadata_cutoff,
    delete_agent_tree_artifacts_tx, resume_chat_directory_artifact_tx, settled_cleanup_plan_select,
    stale_cleanup_plan_select, start_chat_directory_artifact_tx, transfer_workspace_artifacts_tx,
};
pub use ledger::{
    DueGitResourceHead, GitParkReason, GitRemovalOutcome, GitResource, ModelCatalogueArtifact,
    ModelCatalogueSettlement,
};
pub(crate) use ledger::{backfill_task_remote_resources_tx, record_git_tx, reserve_task_ref_tx};
use native::{
    confirmed_native_effects, native_cascade_custody_changed, require_native_cascade_root,
};
pub(crate) use native::{require_native_cleanup_unreserved, workspace_has_unknown_native_session};
pub(super) use replay::{AgentDeleteCleanup, unproven_agent_delete};
pub(crate) use reservations::{
    CacheWorkspaceSlot, cache_workspace_slot, require_workspace_unreserved,
};

//! Bounded artifact cleanup through the authenticated Router and Store writer.
use super::*;
#[cfg(windows)]
use crate::platform::script_file::CleanupTree;
use crate::platform::script_file::{
    CleanupPath, Directory, cleanup::CLEANUP_PLAN_MAX_PREFLIGHT, directory_identity,
};
use eliot_core::ErrorCode;
use eliot_core::api::*;
use futures_util::StreamExt as _;
use std::path::{Path, PathBuf};
use tokio::time::timeout;

mod apply;
mod automatic;
mod child_completion;
mod delete;
mod discovery;
mod inventory;
mod jobs;
mod native;
mod ownership;
mod paths;
mod plan;
mod projects;
mod reconciliation;
#[cfg(windows)]
mod worktree_cache;
mod worktrees;

use crate::workspace_git::check_worktree_binding;
use apply::{
    CLEANUP_ABSENCE_OBSERVATION_BUDGET, CleanupApplyMode, CleanupRemoval, cleanup_operation_failed,
    cleanup_reply, cleanup_tree_root, encoded,
};
pub(super) use automatic::AutomaticCleanupState;
use inventory::{
    CLEANUP_BACKFILL_BUDGET, SWARM_ARTIFACT_ROOT_PURPOSE, SWARM_PLUGIN_INSTANCE_PURPOSE,
};
pub(super) use inventory::{prepare_chat_root, swarm_preparation_failure};
use native::{
    before_native_cascade_dispatch, frozen_session_profile, native_archive_supported,
    native_delete_supported, native_session_artifact, native_session_reference,
    swarm_created_session_agent,
};
pub(super) use native::{native_session_custody, needs_owner_native_subtree};
#[cfg(windows)]
use paths::{is_cargo_target_artifact, open_cleanup_tree};
use paths::{
    is_stand_artifact, require_cleanup_outside_native_home, require_same_cleanup_path,
    validate_cleanup_path,
};
use plan::{
    PREFLIGHT_UNMEASURED, cleanup_plan_refusal, cleanup_plan_request_binding, empty_cleanup_plan,
};
use worktrees::EARLY_RECLAIM;

/// What a missing-worktree wait needs next. The wait belongs to one Agent:
/// a re-read is never scheduled because a neighbour waits.
pub(crate) enum WorktreeWait {
    /// Wait for an event; do nothing now.
    Event,
    /// Re-read this Agent at this instant (a Store deadline).
    At(i64),
    /// Re-observe this parent directory; no event will fire for it.
    Parent(PathBuf),
}
#[cfg(windows)]
use worktrees::{stopped_worktree_continuation, stopped_worktree_cursor};

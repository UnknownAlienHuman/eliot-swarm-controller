//! Managed Git worktrees and project readbacks.

pub(crate) mod branch_retirement;
mod cleanup;
pub(crate) mod containment;
mod create;
mod readback;
mod removal;
mod repository;

pub(crate) use create::FrozenWorkspaceGit;
pub(crate) use readback::{CheckoutReadStamp, DiffCheckout};
pub(crate) use readback::{
    ProjectReadCache, ProjectReadbackEvent, ProjectReadbackReporter, watch_checkout,
};
pub(crate) use removal::*;
pub(crate) use repository::{Repository, WorkspaceGit, git_path_matches};

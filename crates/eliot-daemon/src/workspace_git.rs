//! Workspace Git identity and command preparation. Only the manager executes
//! worktree mutations, under its durable cancellation/spawn gate and ordinary custody.

pub(crate) mod branch_retirement;
mod cleanup;
pub(crate) mod containment;
mod create;
mod readback;
mod removal;
mod repository;
mod resume;

pub(crate) use cleanup::*;
pub(crate) use create::FrozenWorkspaceGit;
#[cfg(any(windows, target_os = "linux"))]
pub(crate) use readback::checkout_git_dirs;
#[cfg(windows)]
pub(crate) use readback::linked_watch_admin;
pub(crate) use readback::{CheckoutReadStamp, DiffCheckout, ProjectMoveStamp};
pub(crate) use readback::{
    ProjectReadCache, ProjectReadbackEvent, ProjectReadbackReporter, watch_checkout,
};
pub(crate) use removal::*;
pub(crate) use repository::{Repository, WorkspaceGit};

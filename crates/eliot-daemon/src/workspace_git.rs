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

pub(crate) use create::FrozenWorkspaceGit;
pub(crate) use readback::{CheckoutReadStamp, DiffCheckout, ProjectMoveStamp};
pub(crate) use readback::{
    ProjectReadCache, ProjectReadbackEvent, ProjectReadbackReporter, watch_checkout,
};
pub(crate) use removal::*;
pub(crate) use repository::{Repository, WorkspaceGit};

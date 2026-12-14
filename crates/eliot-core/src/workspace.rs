//! Workspace preparation, checkout outcomes and Git observations.

use crate::{Event, ExecutionScope, FailureOrigin, api};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Daemon-derived launch argument carrying the resolved launch Goal.
pub const PROJECT_CHECK_GOAL_ARG: &str = "_project_check_goal";
/// Daemon-derived launch argument marking the use of a project policy default.
pub const PROJECT_POLICY_APPLIED_ARG: &str = "_project_policy_applied";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenSetupFile {
    pub canonical_path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum WorkspaceSetupArg {
    Literal(String),
    File(FrozenSetupFile),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSetup {
    pub program: FrozenSetupFile,
    pub args: Vec<WorkspaceSetupArg>,
    pub timeout_ms: u64,
}

/// Naming parts for a daemon-prepared standard worktree directory. The
/// Store finalizes the directory (and, for generated branches, the branch)
/// with the admitted Agent ID, so the standard never derives from caller
/// command-id syntax. An absent value means a legacy preparation without a
/// standard directory. An explicitly requested branch always wins and is
/// carried in `branch`; a `None` branch mints the standard branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedWorktreeNaming {
    pub project_slug: String,
    pub task_slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspacePreparationInput {
    pub project: String,
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_ref: Option<String>,
    pub base_oid: String,
    pub worktree_path: String,
    pub frozen_setup: Vec<WorkspaceSetup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<GeneratedWorktreeNaming>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspacePhase {
    Creating,
    SetupReady,
    SetupRunning,
    Ready,
    Unknown,
    Failed,
    Removing,
    Removed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkspacePreparation {
    pub agent: String,
    pub target_generation: i64,
    pub start_command_id: String,
    pub project: String,
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_ref: Option<String>,
    pub base_oid: String,
    pub worktree_path: String,
    pub frozen_setup: Vec<WorkspaceSetup>,
    pub phase: WorkspacePhase,
    pub setup_index: usize,
    pub outcome: Option<Value>,
    pub updated_at: i64,
}

impl WorkspacePreparationInput {
    /// Bind frozen Git inputs to the execution that owns this operation.
    /// The Git port uses the Attempt id in the subject field for Task work.
    pub fn bind(
        self,
        owner: ExecutionScope,
        start: &str,
        phase: WorkspacePhase,
        updated_at: i64,
    ) -> WorkspacePreparation {
        let (agent, target_generation) = match owner {
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => (agent_id, generation),
            ExecutionScope::TaskAttempt {
                attempt_id, r#gen, ..
            } => (attempt_id, r#gen),
        };
        WorkspacePreparation {
            agent,
            target_generation,
            start_command_id: start.to_owned(),
            project: self.project,
            repo_path: self.repo_path,
            repo_common_dir: self.repo_common_dir,
            requested_branch: self.requested_branch,
            base_ref: self.base_ref,
            base_oid: self.base_oid,
            worktree_path: self.worktree_path,
            frozen_setup: self.frozen_setup,
            phase,
            setup_index: 0,
            outcome: None,
            updated_at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceCreationOutcome {
    Verified {
        repo_path: String,
        repo_common_dir: String,
        worktree_path: String,
        branch: String,
        head: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_identity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_drift: Option<Box<WorkspaceBranchDrift>>,
    },
    /// A retained Agent Resume may verify an attributed detached HEAD. The
    /// original requested branch remains the Workspace cleanup identity.
    VerifiedDetached {
        repo_path: String,
        repo_common_dir: String,
        worktree_path: String,
        head: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_identity: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkout_drift: Option<Box<WorkspaceDetachedDrift>>,
    },
    Failed {
        code: String,
        message: String,
        /// Typed failure location for the preparation failure
        /// (`store.dispatch.workspace_gate` and below). Optional for
        /// backward compatibility with persisted outcomes.
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<FailureOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_evidence: Option<String>,
    },
    Unknown {
        code: String,
        message: String,
        /// Typed failure location for the preparation failure. Optional
        /// for backward compatibility with persisted outcomes.
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<FailureOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_evidence: Option<String>,
    },
}

/// Exact previously verified HEAD identity, distinct from the frozen cleanup
/// branch. A detached OID is never interpreted as a branch or ref grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkspaceHeadIdentity {
    Symbolic { branch: String, head: String },
    Detached { head: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDetachedDrift {
    pub original_branch: String,
    pub prior: WorkspaceHeadIdentity,
    pub reflog_from: String,
    pub reflog_to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_checkout: Option<WorkspaceGitCheckout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_event_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_start_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_started_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBranchDrift {
    pub original_branch: String,
    pub observed_branch: String,
    /// Branch recorded by the ready workspace for the exact prior generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_generation_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_from_branch: Option<String>,
    /// A committed Git HEAD ref transaction observed in the originating generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_checkout: Option<WorkspaceGitCheckout>,
    /// Exact native completion event that proves an older branch switch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_event_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_start_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_started_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGitCheckout {
    pub start_command_id: String,
    pub head: String,
    pub at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceSetupOutcome {
    Succeeded,
    Failed { exit_code: i32 },
    NotStarted { code: String, message: String },
    Unknown { code: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceCancelOutcome {
    Stopped,
    Unknown { code: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkspaceRemovalOutcome {
    Removed {
        repo_common_dir: String,
        worktree_path: String,
        branch: String,
        branch_retained: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        directory_absent_before_remove: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        branch_absent_before_remove: bool,
    },
    /// Proven no destructive effect: the registered checkout remains intact.
    Failed {
        code: String,
        message: String,
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
    },
    Unknown {
        code: String,
        message: String,
    },
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitPathStatus {
    pub path: String,
    pub status: String,
    pub original_path: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitCommit {
    pub oid: String,
    pub paths: Vec<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitBaseline {
    pub head: Option<String>,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitWorkProbe {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_ahead: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_changed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insertions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_digest: Option<String>,
    #[serde(default)]
    pub has_changes: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitSnapshot {
    pub workspace: String,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub dirty: Vec<GitPathStatus>,
    pub commits: Vec<GitCommit>,
    pub clean_paths: Vec<String>,
    pub observed_at: i64,
    pub complete: bool,
    pub history_complete: bool,
    pub history_gap: bool,
    #[serde(default)]
    pub base_oid: Option<String>,
    #[serde(default)]
    pub committed_paths: Vec<String>,
    #[serde(default)]
    pub base_complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<GitUpstreamTip>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_dependency: Option<GitBaseDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<GitWorkProbe>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitUpstreamTip {
    pub reference: String,
    pub oid: String,
}

impl GitUpstreamTip {
    pub fn branch(&self) -> Option<&str> {
        let branch = self.reference.strip_prefix("refs/remotes/origin/")?;
        (branch != "HEAD"
            && self.reference.len() <= 256
            && api::valid_diff_path(branch)
            && api::is_git_oid(&self.oid))
        .then_some(branch)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitUpstreamMoved {
    pub workspace: String,
    pub branch: String,
    pub upstream: GitUpstreamTip,
    pub previous_oid: String,
    pub head: String,
    #[serde(default)]
    pub base_deleted: Option<GitBaseDependency>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitBaseDependency {
    pub reference: String,
    pub base_oid: String,
    pub tip: Option<String>,
    #[serde(default)]
    pub verified: bool,
}

impl GitBaseDependency {
    pub fn valid(&self) -> bool {
        self.reference.len() <= 256
            && (self.reference.starts_with("refs/heads/")
                || self.reference.starts_with("refs/remotes/"))
            && api::valid_diff_path(&self.reference)
            && api::is_git_oid(&self.base_oid)
            && self.tip.as_deref().is_none_or(api::is_git_oid)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileChangeHint {
    pub path: String,
    pub event_seq: u64,
    pub ts: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEdit {
    pub agent: String,
    pub generation: i64,
    pub workspace: String,
    pub path: String,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GitHintPage {
    pub events: Vec<Event>,
    pub through: u64,
}

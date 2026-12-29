//! Workspace preparation, checkout outcomes and Git observations.

use crate::{Event, ExecutionScope, FailureOrigin, api};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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

/// Borrowed view of the Agent checkout receipt. Keep the original JSON for
/// exact replay, compare-and-swap and restoration, including unrecognized keys.
/// A missing flag is not evidence that an operation was never dispatched.
#[derive(Clone, Copy)]
pub struct WorkspaceMarker<'a> {
    raw: &'a Value,
    pub stage: Option<&'a str>,
    pub reuse: Option<bool>,
    pub native_git_write_dispatched: Option<bool>,
    pub cancel_requested: Option<bool>,
    pub stop_command_id: Option<&'a str>,
    pub command_id: Option<&'a str>,
    pub previous_phase: Option<WorkspacePhase>,
    pub branch_tip_before_remove: Option<&'a str>,
    pub removal_write_guard: Option<&'a Value>,
    pub reason: Option<&'a str>,
    pub worktree_identity: Option<&'a str>,
    pub resume_previous: Option<&'a Value>,
    pub result: &'a Value,
    pub verified_creation: Option<&'a Value>,
}

impl WorkspacePreparation {
    pub fn marker(&self) -> WorkspaceMarker<'_> {
        WorkspaceMarker::read(self.outcome.as_ref().unwrap_or(&Value::Null))
    }

    /// A legacy receipt may omit reuse. The exact start, not the absence of
    /// that field, identifies a fresh launch or a retained checkout.
    pub fn creation_reuse(&self, start: &crate::Command) -> Option<bool> {
        let marker = self.marker();
        if marker.stage != Some("creation")
            || start.id != self.start_command_id
            || start.target.as_deref() != Some(&self.agent)
            || start.generation?.checked_add(1)? != self.target_generation
        {
            return None;
        }
        let resume = match start.verb.as_str() {
            "launch" if start.generation == Some(0) && marker.resume_previous.is_none() => false,
            "resume" => true,
            _ => return None,
        };
        if marker.raw.get("reuse").is_some() {
            marker.reuse.filter(|&stored| stored == resume)
        } else if !resume || marker.resume_previous.is_some_and(Value::is_object) {
            Some(resume)
        } else {
            None
        }
    }
}

impl<'a> WorkspaceMarker<'a> {
    pub fn read(value: &'a Value) -> Self {
        let stage = value["stage"].as_str();
        let result = &value["result"];
        let verified = stage == Some("creation")
            && matches!(
                result["state"].as_str(),
                Some("verified" | "verified_detached")
            );
        Self {
            raw: value,
            stage,
            reuse: value["reuse"].as_bool(),
            native_git_write_dispatched: value["native_git_write_dispatched"].as_bool(),
            cancel_requested: value["cancel_requested"].as_bool(),
            stop_command_id: value["stop_command_id"].as_str(),
            command_id: value["command_id"].as_str(),
            previous_phase: value
                .get("previous_phase")
                .and_then(|phase| WorkspacePhase::deserialize(phase).ok()),
            branch_tip_before_remove: value["branch_tip_before_remove"].as_str(),
            removal_write_guard: value.get("removal_write_guard"),
            reason: value["reason"].as_str(),
            worktree_identity: value["worktree_identity"].as_str(),
            resume_previous: value.get("resume_previous"),
            result,
            verified_creation: verified
                .then_some(result)
                .or_else(|| value.get("verified_creation")),
        }
    }

    pub fn no_write_creation(self) -> bool {
        self.stage == Some("creation") && self.native_git_write_dispatched == Some(false)
    }

    pub fn removal_id(self) -> Option<&'a str> {
        self.command_id.filter(|_| self.stage == Some("removal"))
    }

    pub fn matches_removal_scope(self, start: &str, generation: i64) -> bool {
        self.raw.get("start_command_id").is_none_or(|v| v == start)
            && self.raw.get("generation").is_none_or(|v| v == generation)
    }

    pub fn failure_may_have_effect(self) -> bool {
        match self.native_git_write_dispatched {
            Some(dispatched) => dispatched,
            // Old command failures could store the result directly.
            None => matches!(
                self.raw.get("result").unwrap_or(self.raw)["code"].as_str(),
                Some("platform_io" | "store_io" | "source_integrity")
            ),
        }
    }

    pub fn previous_creation(self) -> Option<WorkspaceCreationOutcome> {
        let previous = Self::read(&self.resume_previous?["outcome"]);
        WorkspaceCreationOutcome::deserialize(previous.verified_creation?).ok()
    }

    pub fn previous_start(self) -> Option<&'a str> {
        self.resume_previous?["start_command_id"].as_str()
    }

    pub fn creation_identity(self) -> Option<&'a str> {
        self.worktree_identity
            .or_else(|| self.result["worktree_identity"].as_str())
    }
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

//! Workspace preparation, checkout outcomes and Git observations.

use crate::{Event, ExecutionScope, api};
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
    Ready,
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
    pub outcome: Option<Value>,
    pub updated_at: i64,
}

impl WorkspacePreparation {
    pub fn reuse(&self) -> bool {
        self.outcome.as_ref().is_some_and(|v| v["reuse"] == true)
    }

    pub fn stop_command_id(&self) -> Option<&str> {
        self.outcome.as_ref()?["stop_command_id"].as_str()
    }

    pub fn removal_id(&self) -> Option<&str> {
        self.outcome.as_ref()?["command_id"].as_str()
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
            outcome: None,
            updated_at,
        }
    }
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Failed {
        code: String,
        message: String,
        #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
        failure_where: Option<String>,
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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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
    pub dirty_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitSnapshot {
    pub workspace: String,
    pub head: Option<String>,
    pub branch: Option<String>,
    pub dirty: Vec<GitPathStatus>,
    pub commits: Vec<GitCommit>,
    pub new_commits: Vec<String>,
    pub observed_at: i64,
    pub complete: bool,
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
    pub work: GitWorkProbe,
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

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEdit {
    pub agent: String,
    pub generation: i64,
    pub workspace: String,
    pub path: String,
    pub updated_at: i64,
}

impl Event {
    /// Native tools can report absolute paths (Codex) or relative ones (Claude).
    pub fn edited_paths(&self) -> Option<(&str, impl Iterator<Item = String>)> {
        if self.source != "stream"
            || self.kind != "tool.completed"
            || self.data["status"] != "completed"
            || self.data["redacted"] == true
        {
            return None;
        }
        let workspace = self.subject.as_ref()?.workspace.as_deref()?;
        let paths = self.data["changed_paths"].as_array()?;
        let root = crate::display_path(workspace).replace('\\', "/");
        let paths = paths.iter().filter_map(move |value| {
            let path = crate::display_path(value.as_str()?).replace('\\', "/");
            let relative = match path.get(..root.len()) {
                Some(prefix) if crate::workspace_paths_equal(prefix, &root) => {
                    path[root.len()..].strip_prefix('/').unwrap_or(&path)
                }
                _ => &path,
            }
            .trim_start_matches("./");
            api::valid_diff_path(relative).then(|| relative.to_owned())
        });
        Some((workspace, paths))
    }
}

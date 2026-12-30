//! Ordinary artifact cleanup requests and the desktop's review shapes.
use crate::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug)]
pub struct RetiredInstanceFile {
    pub directories: &'static [&'static str],
    pub name: &'static str,
    pub sha256: &'static [&'static str],
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    Build,
    DataDir,
    Temp,
    RuntimeScratch,
    IntegrationScratch,
    ReaderScratch,
    Worktree,
    Branch,
    NativeSession,
    ProjectRegistration,
    Other,
}

pub const MAX_ARTIFACT_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;
pub const DEFAULT_STAND_TTL_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRegisterRequest {
    pub id: String,
    pub path: String,
    pub kind: ArtifactKind,
    pub purpose: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

impl ArtifactRegisterRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.is_empty()
            || self.path.is_empty()
            || self.path.len() > 4096
            || self.path.contains('\0')
            || self.purpose.trim().is_empty()
            || self.purpose.len() > 512
            || self.expires_at.is_some_and(|time| time <= 0)
            || matches!(
                self.kind,
                ArtifactKind::Branch
                    | ArtifactKind::NativeSession
                    | ArtifactKind::Worktree
                    | ArtifactKind::ProjectRegistration
            )
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid artifact path, kind, purpose or expiry",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactView {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub project: String,
    pub tree: Vec<String>,
    pub path: String,
    pub kind: ArtifactKind,
    pub purpose: String,
    pub identity: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<CleanupGitBinding>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupGitBinding {
    pub repo: String,
    pub common: String,
    pub branch: String,
    pub worktree: String,
    pub admin: String,
    pub admin_identity: String,
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CleanupScope {
    #[default]
    Default,
    SelfTree,
    Project,
    All,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupPlanRequest {
    #[serde(default)]
    pub scope: CleanupScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub older_than: Option<i64>,
}

impl CleanupPlanRequest {
    pub fn validate(&self) -> Result<()> {
        if (self.scope == CleanupScope::Project
            && self.project.as_deref().is_none_or(str::is_empty))
            || (self.scope != CleanupScope::Project && self.project.is_some())
            || self.older_than.is_some_and(|time| time < 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid cleanup scope or cutoff",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupCandidate {
    pub artifact: ArtifactView,
    pub bytes: Option<u64>,
    pub verdict: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupPlan {
    pub plan_id: String,
    pub items: Vec<CleanupCandidate>,
}

/// `plan_id` selects a stateless scope snapshot; absent `artifacts` means all.
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupApplyRequest {
    pub id: String,
    pub plan_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<Vec<String>>,
}

impl CleanupApplyRequest {
    pub fn validate(&self) -> Result<()> {
        if self.plan_id.is_empty()
            || self.artifacts.as_ref().is_some_and(|ids| {
                ids.iter().any(String::is_empty)
                    || ids.iter().collect::<std::collections::BTreeSet<_>>().len() != ids.len()
            })
        {
            return Err(Error::new(ErrorCode::Invalid, "invalid cleanup selection"));
        }
        Ok(())
    }

    pub fn selects(&self, artifact: &str) -> bool {
        self.artifacts
            .as_ref()
            .is_none_or(|ids| ids.iter().any(|id| id == artifact))
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupItemOutcome {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub artifact_id: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupApplyResponse {
    pub plan_id: String,
    pub items: Vec<CleanupItemOutcome>,
    pub bytes_reclaimed: u64,
}

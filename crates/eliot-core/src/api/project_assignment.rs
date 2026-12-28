use super::discovery::MethodHandler;
use crate::{Error, Result, parse_agent_id};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const PROJECT_ASSIGNMENT_CLAIM_ACTION: &str = MethodHandler::ProjectAssignmentClaim.name();
// Manager authority is narrower than Agent visibility, not a new list of wire names.
pub const PROJECT_MANAGER_TASK_METHODS: &[&str] = &[
    MethodHandler::TaskCreate.name(),
    MethodHandler::TaskList.name(),
    MethodHandler::TaskGet.name(),
    MethodHandler::TaskEdit.name(),
    MethodHandler::TaskSteer.name(),
    MethodHandler::TaskInterrupt.name(),
    MethodHandler::TaskStop.name(),
    MethodHandler::TaskResume.name(),
    MethodHandler::TaskCancel.name(),
    MethodHandler::TaskGateGet.name(),
    MethodHandler::TaskGateDecide.name(),
    MethodHandler::TaskTurnControlGet.name(),
];
pub const PROJECT_MANAGER_TASK_AUTHORITY_ARG: &str = "project_manager_task_authority";
pub const PROJECT_MANAGER_DECISIONS_ARG: &str = "project_manager_decision_registration";
pub const CURRENT_PROJECT_DECISIONS: &str = MethodHandler::ProjectOwnerPolicyCurrent.name();

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProjectManagerIdentity {
    Local {
        agent: String,
        generation: i64,
    },
    Remote {
        instance: String,
        grant_revision: i64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectAssignmentState {
    Vacant,
    Starting,
    Active,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
pub struct ProjectAssignment {
    pub project: String,
    pub manager: Option<ProjectManagerIdentity>,
    pub epoch: i64,
    pub revision: i64,
    pub state: ProjectAssignmentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_command_id: Option<String>,
    /// Task methods currently delegated to the exact local manager.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub task_methods: Vec<String>,
    /// Present only while the local manager can read this registration's decisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_registration_revision: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectAssignmentOutcome {
    Claimed,
    LaunchAdmitted,
    Released,
    Occupied,
    StaleEpoch,
    Vacant,
    StartupUncertain,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
pub struct ProjectAssignmentResult {
    pub assignment: ProjectAssignment,
    pub outcome: ProjectAssignmentOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentGetRequest {
    pub project: String,
}

#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentClaimRequest {
    pub id: String,
    pub project: String,
    pub manager: Option<ProjectManagerIdentity>,
    /// Assignment revision read before explicitly selecting a manager.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<i64>,
}

#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentLaunchRequest {
    pub id: String,
    pub project: String,
    pub profile: String,
    /// Delegate Task management within this Project to this launch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub task_authority: bool,
    /// Read the current registration's Owner decisions as this manager.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_decisions: bool,
    /// Explicitly adopt an existing checkout of the project repository as the
    /// manager workspace instead of preparing a fresh managed worktree.
    /// Absent means a new opaque worktree; the daemon never adopts automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopt_worktree: Option<String>,
    /// Explicit reason to omit project policy defaults for this launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_policy: Option<String>,
    /// Explicit Goal fields override project policy field by field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentReleaseRequest {
    pub id: String,
    pub project: String,
    pub expected_epoch: i64,
}

pub(super) fn validate_name(value: &str, field: &str) -> Result<()> {
    if value.is_empty() || value.len() > 256 || value.trim() != value || value.contains('\0') {
        return Err(Error::invalid_field(
            field,
            "nonempty name of at most 256 bytes",
        ));
    }
    Ok(())
}

impl ProjectAssignmentGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.project, "params.project")
    }
}

impl ProjectAssignmentClaimRequest {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.project, "params.project")?;
        if self.expected_revision.is_some_and(|revision| revision < 0) {
            return Err(Error::invalid_field(
                "params.expected_revision",
                "nonnegative revision",
            ));
        }
        if let Some(ProjectManagerIdentity::Local { agent, generation }) = &self.manager {
            parse_agent_id(agent)?;
            if *generation < 1 {
                return Err(Error::invalid_field(
                    "params.manager.generation",
                    "positive generation",
                ));
            }
        }
        Ok(())
    }
}

impl ProjectAssignmentLaunchRequest {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.project, "params.project")?;
        validate_name(&self.profile, "params.profile")?;
        if self.read_decisions && !self.task_authority {
            return Err(Error::invalid_field(
                "read_decisions",
                "requires task_authority",
            ));
        }
        if let Some(adopt) = &self.adopt_worktree
            && (adopt.is_empty() || adopt.contains('\0'))
        {
            return Err(Error::invalid_field(
                "params.adopt_worktree",
                "nonempty path",
            ));
        }
        Ok(())
    }
}

impl ProjectAssignmentReleaseRequest {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.project, "params.project")?;
        if self.expected_epoch < 0 {
            return Err(Error::invalid_field(
                "params.expected_epoch",
                "nonnegative epoch",
            ));
        }
        Ok(())
    }
}

pub const MAX_PROJECT_OWNER_WORDS_BYTES: usize = 16_384;

/// Historical decision authoring is not a manager delegation. The registration
/// revision records what the Owner was looking at, not ongoing authorization.
#[derive(Clone, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecisionEdit {
    pub id: String,
    pub project: String,
    pub registration_revision: i64,
    pub decision_id: String,
    /// Zero creates the decision; a change names the exact current revision.
    pub expected_rev: i64,
    pub document: String,
    pub words: String,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecisionRevision {
    pub project: String,
    pub registration_revision: i64,
    pub decision_id: String,
    pub rev: i64,
    pub recorded_at_ms: i64,
}

#[derive(Clone, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecision {
    pub revision: ProjectOwnerDecisionRevision,
    pub document: String,
    pub words: String,
}

/// Eight 16 KiB decisions fit even with worst-case JSON escaping. More
/// decisions continue from the last ID; no history is returned.
pub const PROJECT_DECISIONS_PAGE: usize = 8;

#[derive(Clone, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecisionsCurrent {
    /// An assigned manager may omit the Project. The Owner must name it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

#[derive(Clone, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecisionPage {
    pub project: String,
    pub registration_revision: i64,
    pub decisions: Vec<ProjectOwnerDecision>,
    pub next_after: Option<String>,
}

impl ProjectOwnerDecisionsCurrent {
    pub fn validate(&self) -> Result<()> {
        if let Some(project) = &self.project {
            validate_name(project, "project")?;
        }
        if let Some(after) = &self.after {
            validate_project_decision_id(after)?;
        }
        Ok(())
    }

    pub fn validate_response(&self, page: &ProjectOwnerDecisionPage) -> Result<()> {
        let invalid = || {
            Error::new(
                crate::ErrorCode::SourceIntegrity,
                "Invalid current Owner decision page",
            )
        };
        if validate_name(&page.project, "project").is_err()
            || self.project.as_ref().is_some_and(|p| p != &page.project)
            || page.registration_revision <= 0
            || page.decisions.len() > PROJECT_DECISIONS_PAGE
        {
            return Err(invalid());
        }
        let mut previous = self.after.as_deref();
        for decision in &page.decisions {
            let receipt = &decision.revision;
            if receipt.project != page.project
                || receipt.registration_revision != page.registration_revision
                || receipt.rev <= 0
                || receipt.recorded_at_ms <= 0
                || validate_project_decision_id(&receipt.decision_id).is_err()
                || previous.is_some_and(|id| id >= receipt.decision_id.as_str())
            {
                return Err(invalid());
            }
            previous = Some(&receipt.decision_id);
        }
        if page.next_after.is_some()
            && (page.decisions.len() != PROJECT_DECISIONS_PAGE
                || page.next_after.as_deref() != previous)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Clone, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOwnerDecisionGet {
    pub project: String,
    pub decision_id: String,
    pub rev: i64,
}

impl ProjectOwnerDecisionGet {
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.project, "project")?;
        validate_project_decision_id(&self.decision_id)?;
        if self.rev < 1 {
            return Err(Error::invalid_field("rev", "positive decision revision"));
        }
        Ok(())
    }
    pub fn validate_response(&self, reply: &ProjectOwnerDecision) -> Result<()> {
        let receipt = &reply.revision;
        if receipt.project != self.project
            || receipt.decision_id != self.decision_id
            || receipt.rev != self.rev
            || receipt.registration_revision <= 0
            || receipt.recorded_at_ms <= 0
        {
            return Err(Error::new(
                crate::ErrorCode::SourceIntegrity,
                "Owner decision readback has the wrong identity",
            ));
        }
        Ok(())
    }
}

impl ProjectOwnerDecisionEdit {
    pub fn validate(&self) -> Result<()> {
        crate::validate_command_id(&self.id)?;
        validate_name(&self.project, "project")?;
        validate_project_decision_id(&self.decision_id)?;
        if self.registration_revision <= 0 || self.expected_rev < 0 {
            return Err(Error::invalid_field(
                "revision",
                "positive registration and nonnegative decision revision",
            ));
        }
        if self.document.len() > 512
            || !self.document.ends_with(".md")
            || self.document.contains(['\\', ':', '\0'])
            || self.document.chars().any(char::is_control)
            || self
                .document
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == ".." || p.trim() != p)
        {
            return Err(Error::invalid_field(
                "document",
                "repository-relative Markdown path",
            ));
        }
        if self.words.trim().is_empty()
            || self.words.len() > MAX_PROJECT_OWNER_WORDS_BYTES
            || self.words.contains('\0')
        {
            return Err(Error::invalid_field(
                "words",
                "nonblank Owner words up to 16384 UTF-8 bytes",
            ));
        }
        Ok(())
    }
    pub fn validate_response(&self, reply: &ProjectOwnerDecisionRevision) -> Result<()> {
        if reply.project != self.project
            || reply.decision_id != self.decision_id
            || reply.registration_revision != self.registration_revision
            || self.expected_rev.checked_add(1) != Some(reply.rev)
            || reply.recorded_at_ms <= 0
        {
            return Err(Error::new(
                crate::ErrorCode::SourceIntegrity,
                "Owner decision receipt has the wrong identity",
            ));
        }
        Ok(())
    }
}

pub fn validate_project_decision_id(id: &str) -> Result<()> {
    if !ulid::Ulid::from_string(id).is_ok_and(|parsed| parsed.to_string() == id) {
        return Err(Error::invalid_field("decision_id", "canonical ULID"));
    }
    Ok(())
}

#[test]
fn project_decision_methods_are_owner_only_and_not_exposed_to_remote_grants() {
    use crate::api::discovery::{MethodPrincipal, method};
    for name in ["project.owner_policy.edit", "project.owner_policy.get"] {
        let entry = method(name).unwrap();
        assert_eq!(entry.principals, &[MethodPrincipal::Owner]);
        assert!(!entry.remote);
    }
    let current = method(CURRENT_PROJECT_DECISIONS).unwrap();
    assert_eq!(
        current.principals,
        &[MethodPrincipal::Owner, MethodPrincipal::Agent]
    );
    assert!(!current.remote && !current.mutates);
}

//! Owner launch-plus-handoff. Native launch and task delivery remain separate facts.
use super::agent_lifecycle::same_mutation_id;
use super::{HandoffRequest, HandoffResponse};
use crate::ErrorCode;
use crate::{CommandState, Error, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchLaunch {
    pub profile: Option<String>,
    /// Let routing choose B from this role's candidates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub harness: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub auth: Option<String>,
    pub cmd: Option<String>,
    pub access: Option<String>,
    /// Registered execution project for B. The Owner can continue a
    /// projectless root chat as a worker of the exact active assignment.
    /// Select a named profile approved by the project. The worker gets a
    /// prepared worktree and receives a bounded brief.
    /// A vacant target instead retains A's authorization scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Omitted uses A's retained workspace (or the target project's checkout
    /// when `project` is set). Normal launch workspace checks apply.
    pub workspace: Option<String>,
    pub worktree: Option<String>,
    pub base: Option<String>,
}

impl SwitchLaunch {
    pub fn validate(&self) -> Result<()> {
        let selectors = usize::from(self.profile.is_some())
            + usize::from(self.role.is_some())
            + usize::from(self.harness.is_some());
        if selectors != 1
            || (self.role.is_some() && (self.model.is_some() || self.effort.is_some()))
            || (self.harness.is_none()
                && [&self.auth, &self.cmd, &self.access]
                    .iter()
                    .any(|value| value.is_some()))
            || (self.base.is_some() && self.worktree.is_none())
            || [
                &self.profile,
                &self.role,
                &self.harness,
                &self.model,
                &self.effort,
                &self.auth,
                &self.cmd,
                &self.access,
                &self.project,
                &self.workspace,
                &self.worktree,
                &self.base,
            ]
            .iter()
            .any(|value| value.as_deref().is_some_and(|text| text.trim().is_empty()))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "switch requires one of profile, role or ad-hoc harness and valid launch selectors",
            ));
        }
        if let Some(access) = self.access.as_deref()
            && !matches!(access.trim(), "ask" | "auto" | "full")
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "switch access must be ask, auto or full",
            ));
        }
        if let Some(project) = self.project.as_deref()
            && (project.len() > 1024 || project.contains(char::is_control))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "switch project must be a name of at most 1024 bytes",
            ));
        }
        Ok(())
    }

    pub fn args(&self, workspace: &str) -> Result<Value> {
        let mut args = serde_json::to_value(self)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch launch"))?;
        let object = args.as_object_mut().unwrap();
        object.retain(|_, value| !value.is_null());
        // The target project is switch routing, never a launch arg: the
        // worker resolves the checkout and sets the launch scope itself.
        object.remove("project");
        object
            .entry("workspace")
            .or_insert_with(|| Value::String(workspace.to_owned()));
        Ok(args)
    }
}

/// Why work moved to a new session. Every reason uses the same switch
/// transaction and the same brief built from Git and Store facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffReason {
    /// The Owner or a manager asked for this exact successor.
    Request,
    /// The Owner or a manager asked routing to choose the successor.
    Routing,
    /// The source's provider scope is on a quota or rate-limit hold.
    ProviderHold,
    /// The provider withheld a response from a failed Codex turn.
    ProviderResponseWithheld,
    /// The provider refused a Codex turn under its structured cyber policy.
    CyberPolicy,
    /// The source session was lost or failed.
    SessionLost,
    /// An exact native result established that the retained session is broken.
    SessionBroken,
}

impl HandoffReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Routing => "routing",
            Self::ProviderHold => "provider_hold",
            Self::ProviderResponseWithheld => "provider_response_withheld",
            Self::CyberPolicy => "cyber_policy",
            Self::SessionLost => "session_lost",
            Self::SessionBroken => "session_broken",
        }
    }
}

/// Router-set launch arg naming the target registration revision the switch
/// worker verified before preparation. The Store admission transaction
/// rechecks it, so a revocation between preparation and admission refuses
/// instead of dispatching under stale authority.
pub const SWITCH_PROJECT_REVISION_ARG: &str = "switch_project_revision";
/// Router-set launch flag admitting the blank source namespace on B when a
/// switch continues a projectless source. Normal launches can never carry
/// it: `reject_launch_derived_keys` refuses it from callers.
pub const SWITCH_BLANK_SCOPE_ARG: &str = "switch_blank_scope";

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchRequest {
    pub id: String,
    pub from: String,
    pub from_generation: i64,
    /// Command stating the task, from any generation of A. Empty, or no longer
    /// retained, lets Swarm find the task in the Store and the Git task record.
    #[serde(default)]
    pub task_command: String,
    #[schemars(length(max = super::MAX_HANDOFF_SENDS), extend("uniqueItems" = true))]
    pub commands: Vec<String>,
    pub launch: SwitchLaunch,
}

impl SwitchRequest {
    pub fn validate(&self) -> Result<()> {
        super::handoff::validate_selection(
            &self.id,
            &self.from,
            self.from_generation,
            &self.task_command,
            &self.commands,
        )?;
        self.launch.validate()
    }

    pub fn handoff(&self, id: &str, to: &str, generation: i64) -> HandoffRequest {
        HandoffRequest {
            id: id.to_owned(),
            from: self.from.clone(),
            from_generation: self.from_generation,
            to: to.to_owned(),
            to_generation: generation,
            task_command: self.task_command.clone(),
            commands: self.commands.clone(),
        }
    }

    pub fn validate_response(&self, value: &SwitchResponse) -> Result<()> {
        if !same_mutation_id(&value.id, &self.id)
            || value.from != self.from
            || value.from_generation != self.from_generation
            || value.launch_command == value.handoff_command
            || same_mutation_id(&value.launch_command, &value.id)
            || same_mutation_id(&value.handoff_command, &value.id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "switch response binding differs",
            ));
        }
        if value.warning.as_ref().is_some_and(|warning| {
            self.launch.profile.as_deref() != Some(warning.profile.as_str())
                || warning.evidence_seq < 1
                || warning.expires_at < 0
        }) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "switch warning is not bound to its explicit preset or retained evidence",
            ));
        }
        if let Some(handoff) = &value.handoff {
            let created = value.created.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "switch handoff has no destination",
                )
            })?;
            let mut expected =
                self.handoff(&value.handoff_command, &created.agent, created.generation);
            expected.commands = handoff
                .transfers
                .iter()
                .map(|transfer| transfer.original.clone())
                .collect();
            if !expected.commands.starts_with(&self.commands)
                || super::handoff::validate_send_selection(&expected.commands).is_err()
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "switch reply changed its explicit SEND selection",
                ));
            }
            expected.validate_response(handoff)?;
        }
        if value.disposal_command.is_some() != value.disposal_state.is_some()
            || value.disposal_command.as_ref().is_some_and(|id| {
                value.state != CommandState::Failed
                    || value.created.is_none()
                    || value.handoff.is_some()
                    || id == &value.launch_command
                    || id == &value.handoff_command
                    || crate::validate_command_id(id).is_err()
            })
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "switch successor stop has an invalid binding",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchAgent {
    pub agent: String,
    pub generation: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwitchWarningCode {
    ProviderRouteWithheld,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchWarning {
    pub code: SwitchWarningCode,
    pub profile: String,
    pub evidence_seq: i64,
    pub expires_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchResponse {
    pub id: String,
    pub from: String,
    pub from_generation: i64,
    pub state: CommandState,
    /// Frozen before launch preparation or any external work.
    pub launch_command: String,
    pub handoff_command: String,
    pub launch_state: Option<CommandState>,
    /// Agent allocation is distinct from proven session readiness.
    pub created: Option<SwitchAgent>,
    pub handoff: Option<HandoffResponse>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<String>,
    /// The ordinary generation-bound stop admitted for an unused successor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposal_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposal_state: Option<CommandState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposal_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing: Option<Box<crate::RoutingDecision>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<SwitchWarning>,
    pub next_action: String,
}

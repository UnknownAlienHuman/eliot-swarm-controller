//! Committed fleet totals and paged project overview details.
use crate::ErrorCode;
use crate::{AgentState, CapacityScope, Error, Result, parse_agent_id};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// `project.overview {project?}`: one project team, or every visible project
/// plus the whole-fleet totals when omitted.
#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOverviewRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Registered project id; omitted means every visible project.")]
    pub project: Option<String>,
    /// Opaque continuation from the previous page for the same project filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

impl ProjectOverviewRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(project) = &self.project {
            super::organization::validate_project_name(project, "params.project")?;
        }
        if let Some(after) = &self.after
            && (after.is_empty() || after.len() > 4096 || after.contains(char::is_control))
        {
            return Err(Error::invalid_field(
                "params.after",
                "project overview continuation",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ProjectOverviewResponse) -> Result<()> {
        reply.validate()?;
        let scope = &reply.fleet.capacity.scope;
        if scope != "global:swarm"
            && self
                .project
                .as_ref()
                .is_none_or(|project| scope != &CapacityScope::project_scope(project))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is outside the requested Project",
            ));
        }
        if let Some(project) = &self.project
            && (reply.projects.iter().any(|entry| &entry.project != project)
                || self.after.is_none() && reply.projects.is_empty()
                || reply
                    .fleet
                    .native_children
                    .iter()
                    .any(|row| row.project.as_ref() != Some(project)))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        Ok(())
    }
}

/// Current Owner limits for the 2c scopes, built by the daemon from its
/// config store. The Store fills usage beside them; a missing limit means
/// unlimited, as for every other configured capacity bound.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScopeLimits {
    pub global: Option<u64>,
    pub projects: BTreeMap<String, ProjectScopeLimits>,
}

/// Per-project Owner limits: the project cap and the manager-assignment cap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectScopeLimits {
    pub project: Option<u64>,
    pub manager_assignment: Option<u64>,
    pub manager_min_live: Option<u64>,
    pub manager_priority_max: Option<u8>,
}

/// One scope's live usage beside its current Owner limit.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeUsage {
    #[schemars(description = "global:swarm, project:<id> or manager_assignment:<id>.")]
    pub scope: String,
    #[schemars(description = "Live reservations occupying this scope.")]
    pub usage: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Current Owner limit; absent means unlimited.")]
    pub limit: Option<u64>,
}

impl ScopeUsage {
    pub fn validate(&self) -> Result<()> {
        CapacityScope {
            scope: self.scope.clone(),
            max_live: self.limit,
        }
        .validate()
        .map_err(|_| Error::new(ErrorCode::Unknown, "project.overview response is invalid"))?;
        Ok(())
    }
}

/// The current manager of one project assignment, when one is assigned.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverviewManagerView {
    pub agent: String,
    pub generation: i64,
    pub state: AgentState,
    /// Monotonic assignment revision for this manager binding.
    #[serde(default)]
    pub assignment_revision: i64,
    /// Assignment workspace, including adopted checkouts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// The standard branch of the managed worktree at `workspace`, when the
    /// Store retains its preparation; absent for an adopted checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl OverviewManagerView {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent)
            .map_err(|_| Error::new(ErrorCode::Unknown, "project.overview response is invalid"))?;
        if self.generation < 1
            || self.branch.as_ref().is_some_and(|branch| {
                branch.trim().is_empty() || branch.len() > 1024 || branch.contains(char::is_control)
            })
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        Ok(())
    }
}

/// One controlled (non-observe) Agent of a project team.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverviewWorkerView {
    pub agent: String,
    pub generation: i64,
    pub state: AgentState,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn: Option<String>,
}

impl OverviewWorkerView {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent)
            .map_err(|_| Error::new(ErrorCode::Unknown, "project.overview response is invalid"))?;
        if self.generation < 0 || self.harness.trim().is_empty() || self.root.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        if let Some(parent) = &self.parent {
            parse_agent_id(parent).map_err(|_| {
                Error::new(ErrorCode::Unknown, "project.overview response is invalid")
            })?;
        }
        parse_agent_id(&self.root)
            .map_err(|_| Error::new(ErrorCode::Unknown, "project.overview response is invalid"))?;
        Ok(())
    }
}

/// One observed native child registration, listed separately: registrations
/// of controlled team Agents stay with the team counts, so no Agent is
/// counted twice.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeChildView {
    pub child: String,
    pub producer: String,
    pub producer_generation: i64,
    /// `None` is an explicit no-project native chat. Such children are
    /// fleet observations only and are never projected into a team.
    pub project: Option<String>,
    pub state: AgentState,
}

impl NativeChildView {
    pub fn validate(&self) -> Result<()> {
        for id in [&self.child, &self.producer] {
            parse_agent_id(id).map_err(|_| {
                Error::new(ErrorCode::Unknown, "project.overview response is invalid")
            })?;
        }
        if self.producer_generation < 0
            || self
                .project
                .as_deref()
                .is_some_and(|project| project.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        Ok(())
    }
}

/// Exact totals for one project team.
#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectTotals {
    #[schemars(description = "Controlled Agents holding capacity in a live state.")]
    pub live: usize,
    #[schemars(description = "Turns in state running for this project.")]
    pub active_turns: usize,
    #[schemars(description = "Commands accepted or queued for this project.")]
    pub queued: usize,
    #[schemars(description = "Capacity holders retained in lost, stopped or failed.")]
    pub retained_unknown: usize,
    #[serde(default)]
    pub lifecycle: LifecycleTotals,
}

/// Controlled generation states, running turns, and commands awaiting dispatch.
#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleTotals {
    pub live: usize,
    #[serde(default)]
    pub idle: usize,
    #[serde(default)]
    pub busy: usize,
    #[serde(default)]
    pub waiting: usize,
    pub starting: usize,
    #[serde(default)]
    pub stopping: usize,
    pub active: usize,
    pub queued: usize,
    pub retained_unknown: usize,
}

/// Coverage of distinct retained execution workspaces inside the caller's team scope.
#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectDirtyView {
    pub state: ProjectDirtyState,
    pub clean: usize,
    pub dirty: usize,
    pub unknown: usize,
    /// Oldest observation among workspaces with a complete retained Git view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_observed_at: Option<i64>,
}

#[derive(JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectDirtyState {
    Clean,
    Dirty,
    #[default]
    Unknown,
}

impl ProjectDirtyView {
    pub fn observed_state(&self) -> ProjectDirtyState {
        if self.dirty > 0 {
            ProjectDirtyState::Dirty
        } else if self.clean > 0 && self.unknown == 0 {
            ProjectDirtyState::Clean
        } else {
            ProjectDirtyState::Unknown
        }
    }
}

/// Token expenditure over the current team's retained turn history.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectUsageView {
    pub agents_included: usize,
    pub generations_included: usize,
    pub truncated: bool,
    pub history_complete: bool,
    /// Zero when no event history was pruned.
    pub pruned_through: i64,
    pub turns: super::TurnExpenditure,
}

/// One project entry: the team in full (`detail: true`) or aggregates only.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOverviewEntry {
    pub project: String,
    #[schemars(
        description = "True when workers and workspaces are listed; false carries aggregates only."
    )]
    pub detail: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<OverviewManagerView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<crate::api::ProjectAssignment>,
    #[serde(default)]
    pub native_child_total: usize,
    #[serde(default)]
    pub workers: Vec<OverviewWorkerView>,
    pub worker_total: usize,
    pub workers_truncated: bool,
    #[serde(default)]
    pub workspaces: Vec<crate::api::ManagedWorkspaceView>,
    pub workspace_total: usize,
    pub workspaces_truncated: bool,
    /// Retained Git status for authorized execution workspaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty: Option<ProjectDirtyView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ProjectUsageView>,
    #[schemars(description = "Queued work for this project.")]
    pub queue: usize,
    pub totals: ProjectTotals,
    #[schemars(
        description = "Exactly the project and manager_assignment usages for this project."
    )]
    pub capacity: Vec<ScopeUsage>,
}

impl ProjectOverviewEntry {
    pub fn validate(&self) -> Result<()> {
        super::organization::validate_project_name(&self.project, "project.overview response")?;
        if let Some(manager) = &self.manager {
            manager.validate()?;
        }
        for worker in &self.workers {
            worker.validate()?;
        }
        for workspace in &self.workspaces {
            if workspace.agent.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "project.overview response is invalid",
                ));
            }
        }
        if self.worker_total < self.workers.len()
            || self.workspace_total < self.workspaces.len()
            || (!self.detail
                && (self.manager.is_some()
                    || self.assignment.is_some()
                    || !self.workers.is_empty()
                    || !self.workspaces.is_empty()
                    || self.dirty.is_some()
                    || self.usage.is_some()
                    || self.workers_truncated
                    || self.workspaces_truncated))
            || self
                .assignment
                .as_ref()
                .is_some_and(|assignment| assignment.project != self.project)
            || self.capacity.len() != 2
            || self.capacity[0].scope != CapacityScope::project_scope(&self.project)
            || self.capacity[1].scope != CapacityScope::manager_assignment_scope(&self.project)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        if let Some(dirty) = &self.dirty
            && (dirty.state != dirty.observed_state()
                || dirty.oldest_observed_at.is_some() != (dirty.clean > 0 || dirty.dirty > 0))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project overview dirty coverage is invalid",
            ));
        }
        if let Some(usage) = &self.usage {
            if usage.pruned_through < 0
                || usage.history_complete != (usage.pruned_through == 0)
                || usage.generations_included < usage.agents_included
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "project overview usage coverage is invalid",
                ));
            }
            usage.turns.validate()?;
        }
        for scope in &self.capacity {
            scope.validate()?;
        }
        Ok(())
    }
}

/// One harness's share of the live fleet.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessCount {
    pub harness: String,
    pub total: usize,
}

/// Exact totals for the response's authorized scope, plus listed native children.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetTotals {
    #[schemars(description = "Controlled Agents holding capacity in a live state.")]
    pub live_harnesses: usize,
    #[serde(default)]
    pub live_by_harness: Vec<HarnessCount>,
    #[schemars(description = "Turns in state running.")]
    pub active_turns: usize,
    #[schemars(description = "Commands accepted or queued.")]
    pub queued_work: usize,
    #[schemars(description = "Capacity holders retained in lost, stopped or failed.")]
    pub retained_unknown: usize,
    #[serde(default)]
    pub manager_total: usize,
    #[serde(default)]
    pub worker_total: usize,
    #[serde(default)]
    pub lifecycle: LifecycleTotals,
    #[serde(default)]
    pub native_children: Vec<NativeChildView>,
    pub native_child_total: usize,
    pub native_children_truncated: bool,
    #[schemars(
        description = "Usage for the fleet or authorized project scope beside its Owner limit."
    )]
    pub capacity: ScopeUsage,
    #[schemars(
        description = "Exact project count for the fleet or authorized project scope, independent of paging."
    )]
    pub projects: usize,
}

impl FleetTotals {
    pub fn validate(&self) -> Result<()> {
        let mut by_harness = 0;
        for entry in &self.live_by_harness {
            if entry.harness.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "project.overview response is invalid",
                ));
            }
            by_harness += entry.total;
        }
        if by_harness != self.live_harnesses || self.native_child_total < self.native_children.len()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        for child in &self.native_children {
            child.validate()?;
        }
        self.capacity.validate()?;
        if self.capacity.scope != "global:swarm" && !self.capacity.scope.starts_with("project:") {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        Ok(())
    }
}

/// Completeness of native-child observation independent of page completion.
#[derive(JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverviewCoverage {
    Complete,
    Partial,
}

/// Project teams and totals for the full fleet or a remote manager's granted Project.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectOverviewResponse {
    /// Store event sequence at the committed snapshot. Zero for project-only reads.
    #[serde(default)]
    pub event_watermark: i64,
    pub as_of: i64,
    pub coverage: OverviewCoverage,
    /// `true` when all authorized detail rows have been returned.
    #[serde(default)]
    pub page_complete: bool,
    /// Cursor for the next response-wide bounded page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub fleet: FleetTotals,
    #[serde(default)]
    pub projects: Vec<ProjectOverviewEntry>,
}

impl ProjectOverviewResponse {
    pub fn validate(&self) -> Result<()> {
        let mut previous = String::new();
        for entry in &self.projects {
            entry.validate()?;
            if entry.project <= previous {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "project.overview response is invalid",
                ));
            }
            previous = entry.project.clone();
        }
        self.fleet.validate()?;
        if self.fleet.projects < self.projects.len()
            || self.event_watermark < 0
            || self.page_complete == self.next_cursor.is_some()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "project.overview response is invalid",
            ));
        }
        Ok(())
    }
}

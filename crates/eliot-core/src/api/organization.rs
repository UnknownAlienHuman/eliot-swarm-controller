//! Headless chat and work organization views and mutations (step 4a).
//!
//! Organization is placement, not authority. Attach/detach move a chat's
//! display placement between a retained project and the no-project bucket;
//! tags group Agents and chats; rename stays the desktop `[desktop]
//! display_names` presentation preference and archive stays `agent.archive`.
//! None of these change execution authority, ownership, files or attribution:
//! the execution project, scope, workspace and history of every Agent keep
//! their retained values: attach/detach/tag never start execution and
//! never edit history.

use super::{
    agent_lifecycle::ArchivedFilter,
    overview::{OverviewManagerView, ProjectTotals, ScopeUsage},
    project_assignment::ProjectAssignment,
    waits::WaitTurnRef,
};
use crate::ErrorCode;
use crate::{AgentState, Error, Result, parse_agent_id};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Most Agents one attach/detach/tag call may carry. Sized so the worst
/// nominal receipt (every link with a full-length project and a full tag
/// set) still fits the 64 KiB retained-result bound with JSON overhead.
pub const MAX_ORG_AGENTS: usize = 16;
/// Most tags one tag call may set on each Agent.
pub const MAX_ORG_TAGS: usize = 16;
/// Most bytes of one tag.
pub const MAX_ORG_TAG_BYTES: usize = 64;
const MAX_GROUP_LITERAL_BYTES: usize = 256;
/// Most members read back in one organization group.
pub const MAX_ORG_MEMBERS_PER_GROUP: usize = 200;
/// Most members read back across all groups of one projection.
pub const MAX_ORG_MEMBERS_TOTAL: usize = 1_000;

fn validate_mutation_id(id: &str) -> Result<()> {
    if id.trim().is_empty() || id.len() > 256 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mutation id must be a nonblank string of at most 256 bytes",
        ));
    }
    Ok(())
}

fn validate_agents(agents: &[String]) -> Result<()> {
    if agents.is_empty() || agents.len() > MAX_ORG_AGENTS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "organization selection carries 1 to 16 Agents",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for agent in agents {
        parse_agent_id(agent)?;
        if !seen.insert(agent) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "organization selection must not repeat an Agent",
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_project_name(value: &str, field: &str) -> Result<()> {
    if value.is_empty() || value.len() > 1024 || value.contains(char::is_control) {
        return Err(Error::invalid_field(
            field,
            "nonempty name of at most 1024 bytes",
        ));
    }
    Ok(())
}

pub(super) fn validate_tags(tags: &[String]) -> Result<()> {
    if tags.len() > MAX_ORG_TAGS {
        return Err(Error::new(
            ErrorCode::Invalid,
            "organization tags carry at most 16 entries",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for tag in tags {
        if tag.is_empty()
            || tag.len() > MAX_ORG_TAG_BYTES
            || tag.trim() != tag
            || tag.contains(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "organization tags are trimmed nonempty strings of at most 64 bytes",
            ));
        }
        if !seen.insert(tag) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "organization tags must not repeat",
            ));
        }
    }
    Ok(())
}

/// One Agent's organizational link readback: placement, tags and the link
/// revision the next menu write carries back. Change readback rides the
/// projection's event watermark; a stale write is refused by revision.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgLinkView {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_link: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// The overlay row's revision (1 for a freshly linked Agent): a menu
    /// write carries the revision it observed, and the Store refuses a
    /// write whose revision moved.
    #[serde(default = "default_link_revision")]
    pub revision: i64,
    /// The switch source this Agent continues, when a switch created it. A
    /// plain Agent id, never a foreign key: deleting the source leaves this
    /// display-only provenance dangling without faulting the Store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continued_from: Option<String>,
    /// Exact turn whose retained text was used to derive the current tags.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_source: Option<WaitTurnRef>,
}

/// The revision of a freshly written overlay row; older retained receipts
/// decode to the same value.
pub fn default_link_revision() -> i64 {
    1
}

impl OrgLinkView {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent)?;
        if let Some(project) = &self.project_link {
            validate_project_name(project, "organization link project")?;
        }
        validate_tags(&self.tags)?;
        if self.revision < 1 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization link revision is invalid",
            ));
        }
        if let Some(source) = &self.continued_from {
            parse_agent_id(source)?;
        }
        validate_content_source(&self.agent, self.content_source.as_ref())?;
        Ok(())
    }
}

/// One member of an organization group: execution facts plus the overlay.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgMemberView {
    pub agent: String,
    pub generation: i64,
    pub state: AgentState,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub root: String,
    /// The retained execution project label (empty for no-project chats).
    pub project: String,
    /// The retained execution directory, independently of placement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(default)]
    pub chat: bool,
    #[serde(default)]
    pub archived: bool,
    /// Placement override for chats; execution governs every other Agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_link: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// The switch source this Agent continues, when a switch created it. See
    /// [`OrgLinkView::continued_from`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continued_from: Option<String>,
    /// Exact turn whose retained text was used to derive the current tags.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_source: Option<WaitTurnRef>,
    /// True when this row is grouped by its placement link, not execution.
    #[serde(default)]
    pub placed: bool,
}

impl OrgMemberView {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent)?;
        if self.generation < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "member generation is invalid",
            ));
        }
        if self.harness.trim().is_empty() {
            return Err(Error::new(ErrorCode::Invalid, "member harness is invalid"));
        }
        if let Some(parent) = &self.parent {
            parse_agent_id(parent)?;
        }
        parse_agent_id(&self.root)?;
        if !self.chat && self.project.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response carries a projectless Agent",
            ));
        }
        // Chats keep their retained execution label (legacy chats may carry
        // one); placement comes from the overlay link alone.
        if let Some(link) = &self.project_link {
            validate_project_name(link, "organization response")?;
            if let Some(workspace) = &self.workspace
                && (workspace.is_empty()
                    || workspace.len() > 4096
                    || workspace.contains(char::is_control))
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "organization response workspace is invalid",
                ));
            }
        }
        validate_tags(&self.tags)?;
        if let Some(source) = &self.continued_from {
            parse_agent_id(source)?;
        }
        validate_content_source(&self.agent, self.content_source.as_ref())?;
        Ok(())
    }
}

fn validate_content_source(agent: &str, source: Option<&WaitTurnRef>) -> Result<()> {
    if let Some(source) = source {
        source.validate()?;
        if source.agent != agent
            || source.turn_id.len() > 256
            || source.turn_id.contains(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "content source must bind this Agent to a turn id of at most 256 bytes",
            ));
        }
    }
    Ok(())
}

/// One organization group: a retained project team, or the unplaced bucket
/// (`project` absent) for chats without placement and Agents whose
/// execution project is not a retained registration.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgGroupView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration: Option<super::agent_views::ProjectRegistrationView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<ProjectAssignment>,
    /// True when the project has no manager but has root members waiting:
    /// shown as needing assignment, never auto-assigned.
    #[serde(default)]
    pub needs_assignment: bool,
    /// Retained roots competing with the assigned manager, by Agent id:
    /// they surface here without reassigning any of them. Without an
    /// assigned manager there is no competing manager, so this stays empty
    /// and an unassigned project reads `needs_assignment` alone. Counts
    /// every retained root independently of the archived display filter.
    #[serde(default)]
    pub conflicting_roots: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<OverviewManagerView>,
    /// The open `project.transfer` intent draining this project's manager:
    /// new manager actions, Move and Handoff read `transfer_in_progress`
    /// until the Owner commits or cancels it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer: Option<String>,
    #[serde(default)]
    pub members: Vec<OrgMemberView>,
    pub member_total: usize,
    #[serde(default)]
    pub members_truncated: bool,
    /// A registered project's exact team totals, the numbers
    /// `project.overview` reports for it, so one bounded read carries every
    /// sidebar header and its totals. Absent without a registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub totals: Option<ProjectTotals>,
    /// A registered project's slot use beside its Owner limit (the
    /// `project:<id>` capacity scope). Absent without a registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<ScopeUsage>,
}

impl OrgGroupView {
    pub fn validate(&self) -> Result<()> {
        if let Some(project) = &self.project {
            validate_project_name(project, "organization response")?;
        }
        if let Some(registration) = &self.registration {
            registration.validate().map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "organization response registration is invalid",
                )
            })?;
            if self.project.as_deref() != Some(registration.id.as_str()) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "organization group registration differs",
                ));
            }
        } else if self.assignment.is_some()
            || self.manager.is_some()
            || self.transfer.is_some()
            || self.totals.is_some()
            || self.capacity.is_some()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization group carries team detail without a registration",
            ));
        }
        if let Some(assignment) = &self.assignment
            && self.project.as_deref() != Some(assignment.project.as_str())
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization group assignment differs",
            ));
        }
        if let Some(manager) = &self.manager {
            manager.validate().map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "organization response manager is invalid",
                )
            })?;
        }
        if let Some(capacity) = &self.capacity
            && (capacity.validate().is_err()
                || self
                    .project
                    .as_ref()
                    .is_none_or(|project| capacity.scope != format!("project:{project}")))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response capacity is invalid",
            ));
        }
        if self
            .transfer
            .as_ref()
            .is_some_and(|intent| intent.trim().is_empty() || intent.len() > 256)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response transfer is invalid",
            ));
        }
        {
            let mut seen = std::collections::HashSet::new();
            for root in &self.conflicting_roots {
                parse_agent_id(root).map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "organization conflicting root is invalid",
                    )
                })?;
                if !seen.insert(root) {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "organization conflicting roots repeat",
                    ));
                }
            }
        }
        for member in &self.members {
            member.validate()?;
        }
        if self.member_total < self.members.len() || self.members.len() > MAX_ORG_MEMBERS_PER_GROUP
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization group member bound differs",
            ));
        }
        Ok(())
    }
}

/// `chat.organization`: the grouped work projection. Groups follow project
/// assignment, manager, repository/worktree and ancestry; the caller gets a
/// ready projection with event-watermark readback, so no client repeats
/// Git discovery or grouping.
#[derive(Clone, Debug, Default, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatOrganizationRequest {
    /// Read back one registered project only; omitted reads every group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Group cursor: the `next_after` of the previous page. Groups sort by
    /// project with the unplaced bucket last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Archived rows stay hidden unless included or selected alone.
    #[serde(default)]
    pub archived: ArchivedFilter,
    /// The `agent.list` `query` word search over each member. Nonblank. Member pages and every
    /// group's `member_total` apply it, so header counts follow the search;
    /// registered groups still read back their headers, with zero totals
    /// when nothing matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
}

impl ChatOrganizationRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(project) = &self.project {
            validate_project_name(project, "params.project")?;
        }
        if let Some(after) = &self.after {
            validate_project_name(after, "params.after")?;
        }
        if let Some(query) = &self.query
            && query.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "organization query must be nonblank",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ChatOrganizationResponse) -> Result<()> {
        reply.validate()?;
        if let Some(project) = &self.project
            && (reply
                .groups
                .iter()
                .any(|group| group.project.as_deref() != Some(project))
                || reply.groups.len() > 1
                || (reply.groups.is_empty() && self.after.is_none()))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response differs from its project filter",
            ));
        }
        Ok(())
    }
}

/// The grouped projection readback: every group plus the event watermark
/// the committed snapshot observed. Each overlay row carries its own link
/// revision for the next menu write; mutation readback replays the retained
/// row.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatOrganizationResponse {
    /// Store event sequence at the committed snapshot used for this reply.
    #[serde(default)]
    pub event_watermark: i64,
    pub as_of: i64,
    #[serde(default)]
    pub groups: Vec<OrgGroupView>,
    pub member_total: usize,
    #[serde(default)]
    pub truncated: bool,
    /// True when more project groups follow this page; pass `next_after`
    /// back as `after` to read them.
    #[serde(default)]
    pub groups_truncated: bool,
    /// Last project name of this page; absent unless `groups_truncated`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_after: Option<String>,
}

impl ChatOrganizationResponse {
    pub fn validate(&self) -> Result<()> {
        if self.event_watermark < 0 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response watermark is invalid",
            ));
        }
        let mut previous: Option<&str> = None;
        let mut members = 0_usize;
        for group in &self.groups {
            group.validate()?;
            // Registered projects sort first; the unplaced bucket sorts last.
            let key = group.project.as_deref().unwrap_or("\u{10ffff}");
            if previous.is_some_and(|prev| key <= prev) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "organization groups are not ordered",
                ));
            }
            previous = Some(key);
            members += group.members.len();
            if group.members_truncated && group.member_total <= group.members.len() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "organization group truncation differs",
                ));
            }
        }
        if members > MAX_ORG_MEMBERS_TOTAL
            || self.member_total < members
            || (self.truncated && self.member_total <= members)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization response member bound differs",
            ));
        }
        match (&self.groups_truncated, &self.next_after) {
            (true, Some(after)) => {
                validate_project_name(after, "organization response")?;
                let Some(last) = self.groups.last() else {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "organization group truncation differs",
                    ));
                };
                // Pages are project prefixes with the unplaced bucket last,
                // so a truncated page ends on a project group whose name is
                // the cursor for the next page.
                if last.project.as_deref() != Some(after.as_str()) {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "organization group truncation differs",
                    ));
                }
            }
            (true, None) | (false, Some(_)) => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "organization group truncation differs",
                ));
            }
            (false, None) => {}
        }
        Ok(())
    }
}

/// The overlay revisions a menu write observed, one per selected Agent in
/// request order (0 when the Agent has no overlay row yet). The Store
/// refuses a write whose revision moved. Absent when the caller carries no
/// readback (the CLI), which skips the check.
fn validate_expected_revision(expected: &Option<Vec<i64>>, agents: &[String]) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    if expected.len() != agents.len() || expected.iter().any(|revision| *revision < 0) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "organization expected revisions carry one nonnegative entry per Agent",
        ));
    }
    Ok(())
}

/// `chat.attach`: place chats under a retained project. Placement only:
/// execution project, scope, workspace and history are untouched.
#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatAttachRequest {
    pub id: String,
    pub agents: Vec<String>,
    pub project: String,
    /// The link revision each selected Agent was read with, in `agents`
    /// order (`organization_revision` of its `agent.list` row, 0 without an
    /// overlay row). A write whose revision moved is refused with
    /// `conflict` and changes nothing. Omitted skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<Vec<i64>>,
}

impl ChatAttachRequest {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        validate_agents(&self.agents)?;
        validate_project_name(&self.project, "params.project")?;
        validate_expected_revision(&self.expected_revision, &self.agents)
    }

    pub fn validate_response(&self, reply: &ChatOrganizationMutationResponse) -> Result<()> {
        reply.validate()?;
        if reply.id != self.id
            || reply.links.len() != self.agents.len()
            || reply.links.iter().zip(&self.agents).any(|(link, agent)| {
                &link.agent != agent || link.project_link.as_deref() != Some(&self.project)
            })
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "attach response binding differs",
            ));
        }
        Ok(())
    }
}

/// `chat.detach`: return chats to the no-project bucket. Placement only.
#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatDetachRequest {
    pub id: String,
    pub agents: Vec<String>,
    /// The link revision each selected Agent was read with, in `agents`
    /// order (`organization_revision` of its `agent.list` row, 0 without an
    /// overlay row). A write whose revision moved is refused with
    /// `conflict` and changes nothing. Omitted skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<Vec<i64>>,
}

impl ChatDetachRequest {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        validate_agents(&self.agents)?;
        validate_expected_revision(&self.expected_revision, &self.agents)
    }

    pub fn validate_response(&self, reply: &ChatOrganizationMutationResponse) -> Result<()> {
        reply.validate()?;
        if reply.id != self.id
            || reply.links.len() != self.agents.len()
            || reply
                .links
                .iter()
                .zip(&self.agents)
                .any(|(link, agent)| &link.agent != agent || link.project_link.is_some())
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "detach response binding differs",
            ));
        }
        Ok(())
    }
}

/// `chat.tag`: replace the tag groups of Agents or chats.
#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatTagRequest {
    pub id: String,
    pub agents: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// The link revision each selected Agent was read with, in `agents`
    /// order (`organization_revision` of its `agent.list` row, 0 without an
    /// overlay row). A write whose revision moved is refused with
    /// `conflict` and changes nothing. Omitted skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<Vec<i64>>,
}

impl ChatTagRequest {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        validate_agents(&self.agents)?;
        validate_tags(&self.tags)?;
        validate_expected_revision(&self.expected_revision, &self.agents)
    }

    pub fn validate_response(&self, reply: &ChatOrganizationMutationResponse) -> Result<()> {
        reply.validate()?;
        if reply.id != self.id
            || reply.links.len() != self.agents.len()
            || reply.links.iter().zip(&self.agents).any(|(link, agent)| {
                &link.agent != agent || link.tags != self.tags || link.content_source.is_some()
            })
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "tag response binding differs",
            ));
        }
        Ok(())
    }
}

/// One literal rule in an explicit content grouping request.
#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentGroupRule {
    pub tag: String,
    pub contains: String,
}

/// `chat.group`: replace one Agent's tags using its exact retained turn.
#[derive(Clone, Debug, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatGroupRequest {
    pub id: String,
    pub source: WaitTurnRef,
    pub expected_revision: i64,
    pub rules: Vec<ContentGroupRule>,
    /// Allow replacing existing tags that have no content source.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replace_manual_tags: bool,
}

impl ChatGroupRequest {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        parse_agent_id(&self.source.agent)?;
        validate_content_source(&self.source.agent, Some(&self.source))?;
        if self.expected_revision < 0 || self.expected_revision == i64::MAX {
            return Err(Error::invalid_field(
                "expected_revision",
                "nonnegative link revision",
            ));
        }
        if self.rules.is_empty() || self.rules.len() > MAX_ORG_TAGS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "content grouping requires 1 to 16 rules",
            ));
        }
        validate_tags(
            &self
                .rules
                .iter()
                .map(|rule| rule.tag.clone())
                .collect::<Vec<_>>(),
        )?;
        if self.rules.iter().any(|rule| {
            rule.contains.trim().is_empty() || rule.contains.len() > MAX_GROUP_LITERAL_BYTES
        }) {
            return Err(Error::invalid_field(
                "rules.contains",
                "nonblank literal of at most 256 bytes",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ChatOrganizationMutationResponse) -> Result<()> {
        reply.validate()?;
        let [link] = reply.links.as_slice() else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "content grouping response binding differs",
            ));
        };
        if reply.id != self.id
            || link.content_source.as_ref() != Some(&self.source)
            || Some(link.revision) != self.expected_revision.checked_add(1)
            || link.tags.is_empty()
            || !link
                .tags
                .iter()
                .all(|tag| self.rules.iter().any(|rule| rule.tag == *tag))
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "content grouping response binding differs",
            ));
        }
        Ok(())
    }
}

/// The `organization.changed` event kind: one per fresh organization write,
/// published after commit.
pub const ORGANIZATION_CHANGED_KIND: &str = "organization.changed";

/// One Agent row as an organization write left it: the group its
/// `agent.list` row now reads in, its tags and its link revision.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgRowChange {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub revision: i64,
}

impl OrgRowChange {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent)?;
        if let Some(group) = &self.organization {
            validate_project_name(group, "organization change group")?;
        }
        validate_tags(&self.tags)?;
        if self.revision < 1 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization change revision is invalid",
            ));
        }
        Ok(())
    }
}

/// The `organization.changed` event payload: the write id and method, and
/// one row per written Agent, so a client refreshes the rows it already
/// loaded by id instead of re-reading history. Events retained before the
/// rows were added decode with none.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrganizationChangedEvent {
    pub id: String,
    pub method: String,
    #[serde(default)]
    pub rows: Vec<OrgRowChange>,
}

impl OrganizationChangedEvent {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        if self.rows.len() > MAX_ORG_AGENTS {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization change row bound differs",
            ));
        }
        for row in &self.rows {
            row.validate()?;
        }
        Ok(())
    }
}

/// The attach/detach/tag readback: one link row per selected Agent, in
/// request order. Change readback rides the projection's event watermark.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatOrganizationMutationResponse {
    pub id: String,
    pub links: Vec<OrgLinkView>,
}

impl ChatOrganizationMutationResponse {
    pub fn validate(&self) -> Result<()> {
        validate_mutation_id(&self.id)?;
        if self.links.is_empty() || self.links.len() > MAX_ORG_AGENTS {
            return Err(Error::new(
                ErrorCode::Unknown,
                "organization mutation link bound differs",
            ));
        }
        for link in &self.links {
            link.validate()?;
        }
        Ok(())
    }
}

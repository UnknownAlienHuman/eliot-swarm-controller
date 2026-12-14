use crate::ErrorCode;
use crate::{Error, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(
    JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum OwnerInboxKind {
    HarnessRequest,
    UnknownCommand,
    UnknownTurn,
    Hold,
    Agent,
    BlockedGoal,
    LaunchQueue,
    Stuck,
    HarnessCheck,
    HarnessAuth,
    /// A pending handoff or a successor continued after uncertain turn effects.
    Handoff,
    /// Work that is not fully recorded in Git.
    WorkNotInGit,
    ArtifactCapacity,
    CleanupWorktrees,
    ProjectCheck,
    TaskWait,
    TriggerWait,
}

impl OwnerInboxKind {
    pub const ALL: [Self; 17] = [
        Self::HarnessRequest,
        Self::UnknownCommand,
        Self::UnknownTurn,
        Self::Hold,
        Self::Agent,
        Self::BlockedGoal,
        Self::LaunchQueue,
        Self::Stuck,
        Self::HarnessCheck,
        Self::HarnessAuth,
        Self::Handoff,
        Self::WorkNotInGit,
        Self::ArtifactCapacity,
        Self::CleanupWorktrees,
        Self::ProjectCheck,
        Self::TaskWait,
        Self::TriggerWait,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HarnessRequest => "harness_request",
            Self::UnknownCommand => "unknown_command",
            Self::UnknownTurn => "unknown_turn",
            Self::Hold => "hold",
            Self::Agent => "agent",
            Self::BlockedGoal => "blocked_goal",
            Self::LaunchQueue => "launch_queue",
            Self::Stuck => "stuck",
            Self::HarnessCheck => "harness_check",
            Self::HarnessAuth => "harness_auth",
            Self::Handoff => "handoff",
            Self::WorkNotInGit => "work_not_in_git",
            Self::ArtifactCapacity => "artifact_capacity",
            Self::CleanupWorktrees => "cleanup_worktrees",
            Self::ProjectCheck => "project_check",
            Self::TaskWait => "task_wait",
            Self::TriggerWait => "trigger_wait",
        }
    }
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerInboxItemRef {
    pub kind: OwnerInboxKind,
    pub subject: String,
    pub revision: String,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OwnerAction {
    pub choice: String,
    pub method: String,
    pub args: Value,
    /// Prompt for an explicit individual confirmation before submitting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<String>,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OwnerInboxItem {
    pub kind: OwnerInboxKind,
    pub subject: String,
    pub revision: String,
    pub age_ms: i64,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub recommended: Option<OwnerAction>,
    pub choices: Vec<OwnerAction>,
    /// Exact commands for the Owner when no single action does the work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope: Option<OwnerWaitEnvelope>,
    /// Current blocker guidance when it differs from the delivered Envelope,
    /// or when the blocker has no delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<super::OwnerWait>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<OwnerInboxGroup>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocks_work: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outcome_unknown: bool,
    /// Retained A10 audit and continuation history for a blocked Goal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_history: Option<Vec<GoalAuditHistoryEntry>>,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OwnerWaitEnvelope {
    pub id: String,
    #[serde(flatten)]
    pub wait: super::OwnerWait,
    /// Explicitly acknowledged by the Owner. The wait can still be active.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seen: bool,
}

/// One bounded audit cycle as shown to the Owner with the blocked Goal.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct GoalAuditHistoryEntry {
    pub cycle: u8,
    pub auditor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub successor: Option<String>,
    pub text: String,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OwnerInboxGroup {
    pub id: String,
    pub affected: usize,
}

impl OwnerInboxItem {
    pub fn owner_wait(&self) -> Option<&super::OwnerWait> {
        self.wait
            .as_ref()
            .or_else(|| self.envelope.as_ref().map(|envelope| &envelope.wait))
    }

    pub fn waiting_over_24h(&self) -> bool {
        self.age_ms > 24 * 60 * 60 * 1_000
    }

    pub fn cursor(&self) -> String {
        format!("{}/{}", self.kind.as_str(), self.subject)
    }

    pub fn has_unknown_outcome(&self) -> bool {
        self.outcome_unknown
            || matches!(
                self.kind,
                OwnerInboxKind::UnknownCommand | OwnerInboxKind::UnknownTurn
            )
    }

    pub fn page_key(&self) -> (u8, &'static str, &str) {
        let priority = if self.blocks_work
            || matches!(
                self.kind,
                OwnerInboxKind::HarnessRequest
                    | OwnerInboxKind::Hold
                    | OwnerInboxKind::BlockedGoal
                    | OwnerInboxKind::LaunchQueue
                    | OwnerInboxKind::HarnessCheck
                    | OwnerInboxKind::HarnessAuth
            ) {
            0
        } else if self.has_unknown_outcome() || self.kind == OwnerInboxKind::WorkNotInGit {
            1
        } else if self.recommended.is_some() {
            2
        } else {
            3
        };
        (
            priority,
            self.kind.as_str(),
            self.group
                .as_ref()
                .map_or(self.subject.as_str(), |group| &group.id),
        )
    }

    pub fn page_cursor(&self) -> String {
        let (priority, kind, subject) = self.page_key();
        format!("{priority}/{kind}/{subject}")
    }

    pub fn matches(&self, item: &OwnerInboxItemRef) -> bool {
        self.kind == item.kind && self.subject == item.subject && self.revision == item.revision
    }
}

#[derive(JsonSchema, Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerInboxRequest {
    pub after: Option<String>,
    pub limit: Option<usize>,
}

impl OwnerInboxRequest {
    pub const MAX_ROWS: usize = 100;

    pub fn effective_limit(&self) -> Result<usize> {
        let limit = self.limit.unwrap_or(50);
        if !(1..=Self::MAX_ROWS).contains(&limit)
            || self.after.as_ref().is_some_and(|after| !valid_key(after))
        {
            return Err(Error::new(ErrorCode::Invalid, "invalid owner inbox page"));
        }
        Ok(limit)
    }

    /// Earlier inbox cursors use kind/subject and cannot resume blocker
    /// ordering. The server starts those requests at the first page.
    pub fn into_page_after(self) -> Option<String> {
        self.after.filter(|after| {
            after
                .split_once('/')
                .is_some_and(|(priority, _)| matches!(priority, "0" | "1" | "2" | "3"))
        })
    }
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerInboxResponse {
    pub items: Vec<OwnerInboxItem>,
    pub next: Option<String>,
    /// Current decision subjects older than 24 hours, including snoozed revisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_over_24h: Option<usize>,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerDecideRequest {
    pub id: String,
    pub item: OwnerInboxItemRef,
    /// Use `acknowledge` to mark this revision's open Envelope as seen.
    pub choice: String,
    pub args: Option<Value>,
}

impl OwnerDecideRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_mutation_id(&self.id)?;
        if !valid_key(&self.item.subject)
            || !valid_key(&self.item.revision)
            || self.choice.is_empty()
            || self.choice.len() > 64
            || self.args.as_ref().is_some_and(|args| !args.is_object())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid owner inbox decision",
            ));
        }
        Ok(())
    }
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerDecideResponse {
    pub snoozed: bool,
    pub result: Option<Value>,
}

/// Maximum number of explicitly reviewed inbox snapshots in one bulk decision.
pub const MAX_BULK_OWNER_DECISIONS: usize = 100;
/// Keep a full bounded batch request and its aggregate response below one frame.
const MAX_BULK_OWNER_DECISION_REFS_BYTES: usize = 16 * 1024;

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerBulkDecideRequest {
    /// Stable batch identity. The daemon binds it to the exact ordered refs.
    pub id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<OwnerInboxItemRef>,
    /// Exact choices and caller-retained IDs. Mutually exclusive with recommended item refs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<OwnerDecideRequest>,
    /// Resume missing decisions from the binding. The batch ID alone suffices.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub readback: bool,
}

impl OwnerBulkDecideRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_mutation_id(&self.id)?;
        if self.readback && self.items.is_empty() && self.decisions.is_empty() {
            return Ok(());
        }
        if !self.decisions.is_empty() {
            if !self.items.is_empty() || self.decisions.len() > MAX_BULK_OWNER_DECISIONS {
                return Err(Error::invalid_field(
                    "decisions",
                    "1 to 100 explicit choices without item refs",
                ));
            }
            let mut ids = BTreeSet::new();
            let mut refs = BTreeSet::new();
            for decision in &self.decisions {
                decision.validate()?;
                if decision.id == self.id || !ids.insert(&decision.id) {
                    return Err(Error::invalid_field("decisions", "distinct mutation IDs"));
                }
                let item = &decision.item;
                if !refs.insert((item.kind, &item.subject, &item.revision)) {
                    return Err(Error::invalid_field(
                        "decisions",
                        "distinct item references",
                    ));
                }
            }
            return validate_batch_size(&self.decisions);
        }
        if self.items.is_empty() || self.items.len() > MAX_BULK_OWNER_DECISIONS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "owner decision batch must contain 1 to 100 item refs",
            ));
        }
        let mut seen = BTreeSet::new();
        for item in &self.items {
            if !valid_key(&item.subject)
                || !valid_key(&item.revision)
                || !seen.insert((item.kind, item.subject.as_str(), item.revision.as_str()))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "owner decision batch contains an invalid or duplicate item ref",
                ));
            }
        }
        validate_batch_size(&self.items)
    }
}

fn validate_batch_size(items: &impl Serialize) -> Result<()> {
    let refs_bytes = serde_json::to_vec(items).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "owner decision refs could not be encoded",
        )
    })?;
    if refs_bytes.len() > MAX_BULK_OWNER_DECISION_REFS_BYTES {
        return Err(Error::new(
            ErrorCode::Invalid,
            "owner decision refs exceed the 16 KiB batch bound",
        ));
    }
    Ok(())
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerPendingDecisionsRequest {
    pub after: Option<String>,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerPendingDecisionsResponse {
    pub batch: Option<OwnerPendingBatch>,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerPendingBatch {
    pub id: String,
    /// Display only. The daemon keeps the original arguments for readback by ID.
    pub decisions: Vec<OwnerDecideRequest>,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerBulkDecisionApplied {
    pub item: OwnerInboxItemRef,
    pub mutation_id: String,
    /// Preserves the admitted/completed state for actions which finish later.
    pub outcome: String,
    /// Durable admission whose effect is still pending.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerBulkDecisionSkipped {
    pub item: OwnerInboxItemRef,
    pub mutation_id: String,
    pub reason: String,
}

#[derive(JsonSchema, Clone, Debug, Deserialize, Serialize)]
pub struct OwnerBulkDecisionFailed {
    pub item: OwnerInboxItemRef,
    pub mutation_id: String,
    pub code: String,
    pub message: String,
    /// True when the action may have taken effect but has no settled readback.
    pub uncertain: bool,
}

#[derive(JsonSchema, Clone, Debug, Default, Deserialize, Serialize)]
pub struct OwnerBulkDecideResponse {
    pub applied: Vec<OwnerBulkDecisionApplied>,
    pub skipped: Vec<OwnerBulkDecisionSkipped>,
    pub failed: Vec<OwnerBulkDecisionFailed>,
}

#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct SwarmLiveness {
    pub moving: usize,
    pub asked: usize,
    #[serde(default)]
    pub parked: usize,
    pub stuck: usize,
    pub long: usize,
    pub reasons: BTreeMap<String, usize>,
}

fn valid_key(value: &str) -> bool {
    !value.is_empty() && value.len() <= 2048 && !value.chars().any(char::is_control)
}

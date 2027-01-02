use crate::ErrorCode;
use crate::{Error, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(
    JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum OwnerInboxKind {
    HarnessRequest,
    Hold,
    Agent,
    LaunchQueue,
    Stuck,
    HarnessCheck,
    HarnessAuth,
    /// A pending handoff or a successor continued after uncertain turn effects.
    Handoff,
    /// Work that is not fully recorded in Git.
    WorkNotInGit,
    CleanupWorktrees,
    TaskWait,
    TriggerWait,
}

impl OwnerInboxKind {
    pub const ALL: [Self; 12] = [
        Self::HarnessRequest,
        Self::Hold,
        Self::Agent,
        Self::LaunchQueue,
        Self::Stuck,
        Self::HarnessCheck,
        Self::HarnessAuth,
        Self::Handoff,
        Self::WorkNotInGit,
        Self::CleanupWorktrees,
        Self::TaskWait,
        Self::TriggerWait,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HarnessRequest => "harness_request",
            Self::Hold => "hold",
            Self::Agent => "agent",
            Self::LaunchQueue => "launch_queue",
            Self::Stuck => "stuck",
            Self::HarnessCheck => "harness_check",
            Self::HarnessAuth => "harness_auth",
            Self::Handoff => "handoff",
            Self::WorkNotInGit => "work_not_in_git",
            Self::CleanupWorktrees => "cleanup_worktrees",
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

impl OwnerInboxItemRef {
    /// Stable across runs and independent of selection order.
    pub fn decision_id(&self, choice: &str, args: Option<&Value>) -> String {
        let key = serde_json::json!(["owner.decide", self, choice, args]);
        let digest = Sha256::digest(key.to_string());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        ulid::Ulid::from_bytes(bytes).to_string()
    }
}

impl std::fmt::Display for OwnerInboxItemRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}@{}",
            self.kind.as_str(),
            self.subject,
            self.revision
        )
    }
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
    /// Desktop acknowledgement control for the current revision, not mail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope: Option<WaitAcknowledgement>,
    /// Current blocker guidance projected from durable state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<super::OwnerWait>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<OwnerInboxGroup>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocks_work: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outcome_unknown: bool,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct WaitAcknowledgement {
    pub seen: bool,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct OwnerInboxGroup {
    pub id: String,
    pub affected: usize,
}

/// One Task whose Owner wait needs status attention: the wait could not be
/// projected (broken route, corrupt saved counters, or a failed Gate read),
/// or the executor route is still unverified. The inbox keeps the entry with
/// its known failure facts; status repeats its identity so a broken route
/// stays visible without breaking the read.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct UnreadableTaskWait {
    pub task_id: String,
    pub reason: String,
    pub next_step: String,
}

impl OwnerInboxItem {
    pub fn owner_wait(&self) -> Option<&super::OwnerWait> {
        self.wait.as_ref()
    }

    pub fn waiting_over_24h(&self) -> bool {
        self.age_ms > 24 * 60 * 60 * 1_000
    }

    pub fn cursor(&self) -> String {
        format!("{}/{}", self.kind.as_str(), self.subject)
    }

    pub fn page_key(&self) -> (u8, &'static str, &str) {
        let priority = if self.blocks_work
            || matches!(
                self.kind,
                OwnerInboxKind::HarnessRequest
                    | OwnerInboxKind::Hold
                    | OwnerInboxKind::LaunchQueue
                    | OwnerInboxKind::HarnessCheck
                    | OwnerInboxKind::HarnessAuth
            ) {
            0
        } else if self.outcome_unknown || self.kind == OwnerInboxKind::WorkNotInGit {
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
    /// Acknowledge or snooze the current projected revision.
    pub choice: String,
    pub args: Option<Value>,
}

impl OwnerDecideRequest {
    pub fn for_item(item: OwnerInboxItemRef, choice: &str, args: Option<Value>) -> Self {
        Self {
            id: item.decision_id(choice, args.as_ref()),
            item,
            choice: choice.to_owned(),
            args,
        }
    }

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

impl OwnerDecideResponse {
    /// A successful decision RPC may still report a rejected or pending command.
    pub fn outcome(self) -> Result<&'static str> {
        if self.snoozed {
            return Ok("snoozed");
        }
        if let Some(result) = self.result {
            if result["pending"] == true || result["edit_disposition"] == "accepted_pending" {
                return Ok("accepted_pending");
            }
            if let Ok(command) = serde_json::from_value::<super::CommandSubmitResponse>(result) {
                let state = command.state.as_str();
                if command.state.is_terminal() && command.state != crate::CommandState::Applied {
                    return Err(Error::new(ErrorCode::BadState, format!("command {state}")));
                }
                return Ok(state);
            }
        }
        Ok("applied")
    }
}

#[derive(JsonSchema, Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct SwarmLiveness {
    pub moving: usize,
    pub asked: usize,
    pub stuck: usize,
    pub long: usize,
    pub reasons: BTreeMap<String, usize>,
}

fn valid_key(value: &str) -> bool {
    !value.is_empty() && value.len() <= 2048 && !value.chars().any(char::is_control)
}

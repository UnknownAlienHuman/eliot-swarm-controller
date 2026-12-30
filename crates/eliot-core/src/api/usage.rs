//! Usage of retained turns and latest native session counters.

use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

pub const MAX_FIRST_CALL_TURNS: usize = 64;
pub const MAX_NATIVE_CHILD_TURN_MARKERS: usize = 64;
pub const PROFILE_FIRST_CALL_WINDOW: usize = 256;
pub const MAX_ASSIGNMENT_USAGE_PAGE: usize = 256;
pub const MAX_USAGE_RECENT_TURNS: usize = 64;
pub const MAX_USAGE_ATTEMPTS: usize = 16;
pub const MAX_ATTEMPT_USAGE_TURNS: usize = 16;

/// Page of retained turn usage for one project assignment epoch. Omit the
/// epoch to read the project's unattributed turns.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentUsageRequest {
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<i64>,
}

impl ProjectAssignmentUsageRequest {
    pub fn validate(&self) -> Result<()> {
        super::project_assignment::validate_name(&self.project, "params.project")?;
        if self.epoch.is_some_and(|epoch| epoch < 1) || self.after.is_some_and(|after| after < 1) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "assignment usage epoch and cursor must be positive",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ProjectAssignmentUsageResponse) -> Result<()> {
        if reply.project != self.project || reply.epoch != self.epoch {
            return Err(invalid_response());
        }
        Ok(())
    }
}

/// One page of turn expenditure. Native cumulative session usage is separate.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectAssignmentUsageResponse {
    pub project: String,
    pub epoch: Option<i64>,
    pub manager: Option<super::ProjectManagerIdentity>,
    pub turns: TurnExpenditure,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<i64>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FirstCallInput {
    pub agent: String,
    pub generation: i64,
    pub turn_id: String,
    pub input_tokens: i64,
}

/// Native-child attribution for one exact retained parent turn. `Some(true)`
/// means a retained registration names this turn; `Some(false)` means no
/// registration names the turn and its parent generation has no unbound rows.
/// `None` preserves uncertainty when an older/unbound row could belong to it.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeChildTurnMarker {
    pub agent: String,
    pub generation: i64,
    pub turn_id: String,
    /// `None` means an unbound retained registration in this generation may
    /// belong to the turn.
    #[serde(default)]
    pub has_native_children: Option<bool>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileFirstCallInput {
    pub profile: String,
    pub harness: String,
    pub mcp_policy: Option<String>,
    pub sampled_turns: usize,
    pub average_input_tokens: i64,
}

/// Bounded comparison of completed parent turns, grouped by the exact current
/// profile snapshot. Median token counts use only that parent's own reported
/// turn-scoped usage; child usage remains separately attributed in `usage.summary`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileNativeChildUsage {
    pub profile: String,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_policy: Option<String>,
    pub sampled_turns: usize,
    pub turns_with_children: usize,
    pub turns_without_children: usize,
    pub turns_with_unknown_children: usize,
    pub token_samples_with_children: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub median_parent_tokens_with_children: Option<i64>,
    pub token_samples_without_children: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub median_parent_tokens_without_children: Option<i64>,
}

/// One usage-summary scope: exactly one of `agent`, `project` or `root`.
/// `generation` narrows only the Agent scope to one retained generation.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageSummaryRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0))]
    pub generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub root: Option<String>,
}

impl UsageSummaryRequest {
    pub fn validate(&self) -> Result<()> {
        match (&self.agent, &self.project, &self.root, self.generation) {
            (Some(id), None, None, None | Some(0..)) | (None, None, Some(id), None) => {
                crate::parse_agent_id(id)?;
            }
            (None, Some(project), None, None) if !project.trim().is_empty() => {}
            _ => {
                return Err(Error::invalid_field(
                    "params",
                    "one Agent (optional nonnegative generation), project or root",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &UsageSummaryResponse) -> Result<()> {
        if reply.scope != *self {
            return Err(invalid_response());
        }
        Ok(())
    }
}

/// Known turn-expenditure subtotals for reported turns. A counter is
/// present only when at least one counted turn in the scope supplied it;
/// absent native data stays absent, never zero.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnCounterTotals {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<i64>,
}

impl TurnCounterTotals {
    pub fn from_reported(usage: Option<&crate::TurnUsage>) -> Self {
        let Some(usage) = usage else {
            return Self::default();
        };
        let valid = |value: Option<i64>| value.filter(|value| *value >= 0);
        Self {
            input_tokens: valid(usage.input_tokens),
            output_tokens: valid(usage.output_tokens),
            reasoning_tokens: valid(usage.reasoning_tokens),
            thinking_tokens: valid(usage.thinking_tokens),
            cache_read_tokens: valid(usage.cache_read_tokens),
            cache_write_tokens: valid(usage.cache_write_tokens),
            total_tokens: valid(usage.total_tokens),
        }
    }

    pub fn add(&mut self, other: &Self) {
        for (sum, value) in [
            (&mut self.input_tokens, other.input_tokens),
            (&mut self.output_tokens, other.output_tokens),
            (&mut self.cache_read_tokens, other.cache_read_tokens),
            (&mut self.cache_write_tokens, other.cache_write_tokens),
            (&mut self.reasoning_tokens, other.reasoning_tokens),
            (&mut self.thinking_tokens, other.thinking_tokens),
            (&mut self.total_tokens, other.total_tokens),
        ] {
            if let Some(value) = value {
                *sum = Some(sum.unwrap_or_default().saturating_add(value));
            }
        }
    }

    pub fn reported_total(&self) -> Option<i64> {
        crate::reported_token_total(
            self.input_tokens,
            self.cache_read_tokens,
            self.output_tokens,
        )
    }
}

/// Cost evidence for one native turn. An absent charge remains unknown even
/// when token usage is available.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum UsageCost {
    Provider {
        amount: f64,
        unit: String,
    },
    Estimate {
        usd: f64,
    },
    #[default]
    Unknown,
}

impl UsageCost {
    pub fn from_reported(usage: Option<&crate::TurnUsage>) -> Self {
        if let Some(cost) = usage.and_then(|usage| usage.provider_cost.as_ref())
            && let Some(amount) = cost
                .amount
                .filter(|amount| amount.is_finite() && *amount >= 0.0)
            && let Some(unit) = cost
                .unit
                .as_ref()
                .filter(|unit| !unit.trim().is_empty() && unit.len() <= 32)
        {
            return Self::Provider {
                amount,
                unit: unit.clone(),
            };
        }
        Self::Unknown
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageTurn {
    pub turn_id: String,
    pub state: crate::TurnState,
    pub outcome: Option<crate::TurnOutcome>,
    pub model: Option<String>,
    /// Reported counters. Cached and reasoning tokens may be included in
    /// the native input and output counters respectively.
    pub tokens: TurnCounterTotals,
    pub cost: UsageCost,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentUsageTurn {
    pub agent: String,
    pub generation: i64,
    pub native_child: bool,
    pub turn: UsageTurn,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeChildUsageTurn {
    pub child_session_id: String,
    pub parent_turn_id: String,
    pub turn: UsageTurn,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptUsage {
    pub attempt_id: String,
    pub generation: i64,
    pub wall_ms: Option<u64>,
    pub reservation_unresolved: bool,
    pub totals: AttemptUsageTotals,
    pub turns: Vec<UsageTurn>,
    pub turns_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_child_turns: Vec<NativeChildUsageTurn>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native_child_turns_truncated: bool,
}

/// Subtotals for the turns in this Attempt's usage view. Each token counter
/// sums its supplied values.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptUsageTotals {
    pub terminal_turns: usize,
    pub tokens: TurnCounterTotals,
    pub unknown: bool,
    pub billed_usd: Option<f64>,
    pub estimated_usd: Option<f64>,
    /// Whether every terminal turn in the view has USD evidence and no turn is unresolved.
    pub usd_complete: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskUsageView {
    pub attempts: Vec<AttemptUsage>,
    pub truncated: bool,
}

/// Sums of reported counters. Missing reports never contribute zero.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnExpenditure {
    pub turns_counted: usize,
    pub totals: TurnCounterTotals,
    pub unknown: bool,
}

impl TurnExpenditure {
    pub fn reported_total(&self) -> Option<i64> {
        self.totals.reported_total()
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCostTotal {
    pub unit: String,
    pub total_amount: f64,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionFacts {
    pub cumulative_tokens: TurnCounterTotals,
    pub cost_by_unit: Vec<SessionCostTotal>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRoleTotals {
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub average_context_tokens: Option<i64>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRoleSummary {
    pub managers: UsageRoleTotals,
    pub executors: UsageRoleTotals,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UsageSummaryResponse {
    pub scope: UsageSummaryRequest,
    pub agents_included: usize,
    #[serde(default)]
    pub observed_native_agents: usize,
    pub generations_included: usize,
    pub truncated: bool,
    pub turns: TurnExpenditure,
    pub sessions: SessionFacts,
    #[serde(default)]
    pub by_role: UsageRoleSummary,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub first_calls: Vec<FirstCallInput>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub first_calls_truncated: bool,
    /// Most recent retained turn markers; older entries are omitted when
    /// `native_child_turns_truncated` is true.
    #[serde(default)]
    pub native_child_turns: Vec<NativeChildTurnMarker>,
    #[serde(default)]
    pub native_child_turns_truncated: bool,
    /// Retained registrations in this scope that lack an exact parent turn.
    #[serde(default)]
    pub native_child_registrations_unbound: usize,
    #[serde(default)]
    pub swarm_mcp: Vec<super::SwarmMcpTurnUsage>,
    #[serde(default)]
    pub swarm_mcp_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_turns: Vec<AgentUsageTurn>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recent_turns_truncated: bool,
}

fn invalid_response() -> Error {
    Error::new(ErrorCode::Unknown, "usage summary response is invalid")
}

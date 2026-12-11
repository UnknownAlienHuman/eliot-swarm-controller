//! Bounded usage summaries with explicit coverage. One read covers exactly
//! one scope: one Agent (one retained generation or all of them), one
//! project label, or one tree (a root Agent and its descendants). Turn
//! expenditure never merges native scopes: each scope (`turn`,
//! `main_loop_turn`, `message`, or `unknown` when unattributed) reports its
//! own subtotals. Session facts report the latest snapshot per generation in
//! scope; cumulative counters sum only where every included snapshot supplies
//! them, and cost sums only within one verbatim unit, never converted.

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
        let turns = &reply.turns;
        let rows = turns
            .turns_counted
            .saturating_add(turns.turns_unknown_excluded)
            .saturating_add(turns.turns_running_excluded);
        if self.validate().is_err()
            || reply.project != self.project
            || reply.epoch != self.epoch
            || rows > MAX_ASSIGNMENT_USAGE_PAGE
            || reply.manager.is_some() != (self.epoch.is_some() && rows > 0)
            || reply.pruned_through < 0
            || reply.next_after.is_some_and(|after| {
                rows != MAX_ASSIGNMENT_USAGE_PAGE || after <= self.after.unwrap_or(0)
            })
        {
            return Err(invalid_response());
        }
        if let Some(ref manager) = reply.manager {
            let super::ProjectManagerIdentity::Local { agent, generation } = manager else {
                return Err(invalid_response());
            };
            if crate::parse_agent_id(agent).is_err() || *generation < 1 {
                return Err(invalid_response());
            }
        }
        turns.validate()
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
    pub pruned_through: i64,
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

impl ProfileNativeChildUsage {
    pub fn validate(&self) -> Result<()> {
        validate_text(&self.profile)?;
        validate_text(&self.harness)?;
        let classified = self
            .turns_with_children
            .checked_add(self.turns_without_children)
            .and_then(|count| count.checked_add(self.turns_with_unknown_children));
        if self.sampled_turns == 0
            || classified != Some(self.sampled_turns)
            || self.token_samples_with_children > self.turns_with_children
            || self.token_samples_without_children > self.turns_without_children
            || self.median_parent_tokens_with_children.is_some()
                != (self.token_samples_with_children > 0)
            || self.median_parent_tokens_without_children.is_some()
                != (self.token_samples_without_children > 0)
            || self
                .median_parent_tokens_with_children
                .is_some_and(|tokens| tokens < 0)
            || self
                .median_parent_tokens_without_children
                .is_some_and(|tokens| tokens < 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "doctor native-child usage sample is invalid",
            ));
        }
        if let Some(policy) = &self.mcp_policy {
            validate_text(policy)?;
        }
        Ok(())
    }
}

/// One usage-summary scope: exactly one of `agent`, `project` or `root`.
/// `generation` narrows only the Agent scope to one retained generation.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageSummaryRequest {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_text"
    )]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub agent: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_generation"
    )]
    #[schemars(range(min = 0))]
    pub generation: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_text"
    )]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub project: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_text"
    )]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub root: Option<String>,
}

impl UsageSummaryRequest {
    pub fn validate(&self) -> Result<()> {
        let scopes = [&self.agent, &self.project, &self.root]
            .iter()
            .filter(|scope| scope.is_some())
            .count();
        if scopes != 1 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "usage summary needs exactly one of agent, project or root",
            ));
        }
        if let Some(agent) = &self.agent {
            validate_text(agent)?;
            crate::parse_agent_id(agent)?;
        }
        if let Some(project) = &self.project {
            validate_text(project)?;
        }
        if let Some(root) = &self.root {
            validate_text(root)?;
            crate::parse_agent_id(root)?;
        }
        if let Some(generation) = self.generation {
            if generation < 0 {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "generation must be nonnegative",
                ));
            }
            if self.agent.is_none() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "usage summary generation needs the agent scope",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &UsageSummaryResponse) -> Result<()> {
        if self.validate().is_err() {
            return Err(invalid_response());
        }
        if reply.scope.agent != self.agent
            || reply.scope.generation != self.generation
            || reply.scope.project != self.project
            || reply.scope.root != self.root
        {
            return Err(invalid_response());
        }
        reply.validate()?;
        Ok(())
    }
}

/// Echo of the requested scope, so a caller can bind the reply.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageScopeView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
}

/// Known turn-expenditure subtotals for one native scope. A counter is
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

impl UsageTurn {
    pub(super) fn validate(&self) -> Result<()> {
        validate_text(&self.turn_id)?;
        if let Some(model) = &self.model {
            validate_text(model)?;
        }
        let valid_cost = match &self.cost {
            UsageCost::Unknown => true,
            UsageCost::Estimate { usd } => usd.is_finite() && *usd >= 0.0,
            UsageCost::Provider { amount, unit } => {
                amount.is_finite() && *amount >= 0.0 && validate_text(unit).is_ok()
            }
        };
        if !valid_cost
            || [
                self.tokens.input_tokens,
                self.tokens.output_tokens,
                self.tokens.reasoning_tokens,
                self.tokens.thinking_tokens,
                self.tokens.cache_read_tokens,
                self.tokens.cache_write_tokens,
                self.tokens.total_tokens,
            ]
            .into_iter()
            .flatten()
            .any(|value| value < 0)
        {
            return Err(invalid_response());
        }
        Ok(())
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub totals: Option<AttemptUsageTotals>,
    pub turns: Vec<UsageTurn>,
    pub turns_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_child_turns: Vec<NativeChildUsageTurn>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native_child_turns_truncated: bool,
}

/// Subtotals for the turns in this Attempt's usage view. Each token counter
/// sums its supplied values. `recent_only` indicates earlier turns were omitted.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptUsageTotals {
    pub terminal_turns: usize,
    pub unpriced_turns: usize,
    pub unresolved_turns: usize,
    pub tokens: TurnCounterTotals,
    pub recent_only: bool,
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

impl TaskUsageView {
    pub(super) fn validate(&self) -> Result<()> {
        if self.attempts.len() > MAX_USAGE_ATTEMPTS {
            return Err(invalid_response());
        }
        let mut attempts = std::collections::BTreeSet::new();
        for attempt in &self.attempts {
            validate_text(&attempt.attempt_id)?;
            if attempt.generation < 0
                || !attempts.insert(&attempt.attempt_id)
                || attempt.turns.len() > MAX_ATTEMPT_USAGE_TURNS
                || attempt.native_child_turns.len() > MAX_ATTEMPT_USAGE_TURNS
            {
                return Err(invalid_response());
            }
            if let Some(totals) = &attempt.totals
                && (totals.unpriced_turns > totals.terminal_turns
                    || totals.recent_only != attempt.turns_truncated
                    || [totals.billed_usd, totals.estimated_usd]
                        .into_iter()
                        .flatten()
                        .any(|usd| !usd.is_finite() || usd < 0.0)
                    || (totals.usd_complete
                        && (totals.terminal_turns == 0
                            || totals.unpriced_turns != 0
                            || totals.unresolved_turns != 0
                            || (totals.billed_usd.is_none() && totals.estimated_usd.is_none()))))
            {
                return Err(invalid_response());
            }
            for turn in &attempt.turns {
                turn.validate()?;
            }
            let mut children = std::collections::BTreeSet::new();
            for child in &attempt.native_child_turns {
                validate_text(&child.child_session_id)?;
                validate_text(&child.parent_turn_id)?;
                child.turn.validate()?;
                if !children.insert((&child.child_session_id, &child.turn.turn_id)) {
                    return Err(invalid_response());
                }
            }
        }
        Ok(())
    }
}

/// How many counted turns lacked each turn counter. Turns without any usage
/// row count as missing every counter.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnCounterMissing {
    pub input_tokens: usize,
    pub output_tokens: usize,
    pub reasoning_tokens: usize,
    pub thinking_tokens: usize,
    pub cache_read_tokens: usize,
    pub cache_write_tokens: usize,
    pub total_tokens: usize,
}

/// Turn expenditure for one native attribution scope. Scopes never merge:
/// there is no cross-scope total, only these per-scope subtotals.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnScopeTotals {
    pub scope: String,
    pub turns_counted: usize,
    pub totals: TurnCounterTotals,
    pub turns_missing: TurnCounterMissing,
}

/// Turn expenditure over the retained terminal turns in scope, grouped by
/// native scope. `turns_counted` is every retained terminal turn examined;
/// `turns_without_usage` had no usage row at all. The excluded counts name
/// the retained non-terminal turns the sums skip: unknown turns may have
/// spent tokens this readback cannot see.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnExpenditure {
    pub turns_counted: usize,
    pub turns_without_usage: usize,
    /// Retained turns left out of the sums because they are not terminal:
    /// `unknown` turns may have spent tokens the readback cannot see, and
    /// `running` turns have not terminalized. Scopeless counts: a
    /// non-terminal turn carries no attributed usage scope.
    pub turns_unknown_excluded: usize,
    pub turns_running_excluded: usize,
    pub turns_missing: TurnCounterMissing,
    pub by_scope: Vec<TurnScopeTotals>,
}

impl TurnExpenditure {
    pub(super) fn validate(&self) -> Result<()> {
        let scoped: usize = self.by_scope.iter().map(|scope| scope.turns_counted).sum();
        if scoped + self.turns_without_usage != self.turns_counted {
            return Err(invalid_response());
        }
        let mut scopes = std::collections::BTreeSet::new();
        for scope in &self.by_scope {
            if scope.scope.trim().is_empty() || !scopes.insert(scope.scope.as_str()) {
                return Err(invalid_response());
            }
            for missing in [
                scope.turns_missing.input_tokens,
                scope.turns_missing.output_tokens,
                scope.turns_missing.reasoning_tokens,
                scope.turns_missing.thinking_tokens,
                scope.turns_missing.cache_read_tokens,
                scope.turns_missing.cache_write_tokens,
                scope.turns_missing.total_tokens,
            ] {
                if missing > scope.turns_counted {
                    return Err(invalid_response());
                }
            }
        }
        for missing in [
            self.turns_missing.input_tokens,
            self.turns_missing.output_tokens,
            self.turns_missing.reasoning_tokens,
            self.turns_missing.thinking_tokens,
            self.turns_missing.cache_read_tokens,
            self.turns_missing.cache_write_tokens,
            self.turns_missing.total_tokens,
        ] {
            if missing > self.turns_counted {
                return Err(invalid_response());
            }
        }
        Ok(())
    }

    pub fn reported_total(&self) -> Option<i64> {
        self.by_scope
            .iter()
            .filter_map(|scope| scope.totals.reported_total())
            .reduce(i64::saturating_add)
    }
}

/// One cumulative session counter: the subtotal over the snapshots that
/// supplied it, with explicit coverage. `complete` is true only when every
/// included snapshot supplied the counter.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTokenSubtotal {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<i64>,
    pub supplied: usize,
    pub missing: usize,
    pub complete: bool,
}

/// Cumulative session counters summed only where supplied; a partial sum
/// never reads as complete.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCumulativeTotals {
    pub input_tokens: SessionTokenSubtotal,
    pub output_tokens: SessionTokenSubtotal,
    pub cache_read_tokens: SessionTokenSubtotal,
    pub cache_write_tokens: SessionTokenSubtotal,
}

/// Cumulative session cost within one verbatim native unit. Units never mix
/// and amounts never convert.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCostTotal {
    pub unit: String,
    pub total_amount: f64,
    pub snapshots: usize,
}

/// Session facts over the latest snapshot per Agent generation in scope.
/// Context occupancy is point-in-time and never sums: only its coverage
/// reads back here.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionFacts {
    pub snapshots: usize,
    pub generations_without_snapshot: usize,
    pub cumulative_tokens: SessionCumulativeTotals,
    pub cost_by_unit: Vec<SessionCostTotal>,
    pub snapshots_without_cost: usize,
    /// Retained snapshots excluded from cumulative totals because their native
    /// subject is unknown. Point-in-time coverage still includes them.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub snapshots_without_subject: usize,
    pub context_occupancy_supplied: usize,
    pub context_capacity_supplied: usize,
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

/// Bounded token aggregates for one Agent role. Per-counter sample counts
/// make missing retained usage visible; context is averaged only over facts
/// with valid observed occupancy.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageRoleTotals {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<i64>,
    pub input_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
    pub output_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub average_context_tokens: Option<i64>,
    pub context_observations: usize,
    pub context_samples: usize,
    pub context_missing: usize,
}

/// Role usage for the authorized scope. Each observation is attributed at its
/// own timestamp.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageRoleSummary {
    pub managers: UsageRoleTotals,
    pub executors: UsageRoleTotals,
}

impl UsageRoleTotals {
    fn valid_for(&self, max_turn_samples: usize) -> bool {
        self.input_samples <= max_turn_samples
            && self.output_samples <= max_turn_samples
            && self.context_samples.checked_add(self.context_missing)
                == Some(self.context_observations)
            && self.input_tokens.is_some() == (self.input_samples > 0)
            && self.output_tokens.is_some() == (self.output_samples > 0)
            && self.average_context_tokens.is_some() == (self.context_samples > 0)
            && self.input_tokens.is_none_or(|tokens| tokens >= 0)
            && self.output_tokens.is_none_or(|tokens| tokens >= 0)
            && self.average_context_tokens.is_none_or(|tokens| tokens >= 0)
    }
}

impl UsageRoleSummary {
    fn valid_for(&self, max_turn_samples: usize) -> bool {
        self.managers.valid_for(max_turn_samples)
            && self.executors.valid_for(max_turn_samples)
            && self
                .managers
                .input_samples
                .saturating_add(self.executors.input_samples)
                <= max_turn_samples
            && self
                .managers
                .output_samples
                .saturating_add(self.executors.output_samples)
                <= max_turn_samples
    }
}

/// Bounded usage totals with explicit coverage. No partial sum presents as
/// complete: turn scopes stay separate, session subtotals carry their
/// missing counts, and `truncated`/`history_complete` say what was left out.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageSummaryResponse {
    pub scope: UsageScopeView,
    pub agents_included: usize,
    #[serde(default)]
    pub observed_native_agents: usize,
    pub generations_included: usize,
    pub truncated: bool,
    pub history_complete: bool,
    pub history_reason: String,
    pub pruned_through: i64,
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

impl UsageSummaryResponse {
    pub fn validate(&self) -> Result<()> {
        if self.history_reason.trim().is_empty() {
            return Err(invalid_response());
        }
        if self.observed_native_agents > self.agents_included {
            return Err(invalid_response());
        }
        if self.recent_turns.len() > MAX_USAGE_RECENT_TURNS {
            return Err(invalid_response());
        }
        let mut recent = std::collections::BTreeSet::new();
        for row in &self.recent_turns {
            if crate::parse_agent_id(&row.agent).is_err()
                || row.generation < 0
                || !recent.insert((&row.agent, row.generation, &row.turn.turn_id))
            {
                return Err(invalid_response());
            }
            row.turn.validate()?;
        }
        if self.pruned_through < 0 {
            return Err(invalid_response());
        }
        if !self.by_role.valid_for(self.turns.turns_counted) {
            return Err(invalid_response());
        }
        if self.generations_included < self.sessions.snapshots {
            return Err(invalid_response());
        }
        if self.sessions.snapshots + self.sessions.generations_without_snapshot
            != self.generations_included
        {
            return Err(invalid_response());
        }
        self.turns.validate()?;
        let mut units = std::collections::BTreeSet::new();
        for cost in &self.sessions.cost_by_unit {
            if cost.unit.trim().is_empty()
                || !(cost.total_amount.is_finite() && cost.total_amount >= 0.0)
                || cost.snapshots == 0
                || !units.insert(cost.unit.as_str())
            {
                return Err(invalid_response());
            }
        }
        let mut swarm_turns = std::collections::BTreeSet::new();
        for usage in &self.swarm_mcp {
            if crate::parse_agent_id(&usage.agent).is_err()
                || usage.generation < 0
                || usage.turn_id.trim().is_empty()
                || usage.calls == 0
                || usage.refusals > usage.calls
                || !swarm_turns.insert((
                    usage.agent.as_str(),
                    usage.generation,
                    usage.turn_id.as_str(),
                ))
            {
                return Err(invalid_response());
            }
        }
        if self.native_child_turns.len() > MAX_NATIVE_CHILD_TURN_MARKERS {
            return Err(invalid_response());
        }
        let mut native_child_turns = std::collections::BTreeSet::new();
        if self.native_child_turns.iter().any(|marker| {
            crate::parse_agent_id(&marker.agent).is_err()
                || marker.generation < 0
                || marker.turn_id.trim().is_empty()
                || !native_child_turns.insert((
                    marker.agent.as_str(),
                    marker.generation,
                    marker.turn_id.as_str(),
                ))
        }) {
            return Err(invalid_response());
        }
        let mut first_calls = std::collections::BTreeSet::new();
        if self.first_calls.len() > MAX_FIRST_CALL_TURNS
            || self.first_calls.len() > self.turns.turns_counted
            || self.first_calls.iter().any(|sample| {
                crate::parse_agent_id(&sample.agent).is_err()
                    || sample.generation < 0
                    || sample.turn_id.trim().is_empty()
                    || sample.input_tokens < 0
                    || !first_calls.insert((
                        sample.agent.as_str(),
                        sample.generation,
                        sample.turn_id.as_str(),
                    ))
            })
        {
            return Err(invalid_response());
        }
        Ok(())
    }
}

fn validate_text(value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "usage summary identifiers must be non-empty strings",
        ));
    }
    Ok(())
}

fn invalid_response() -> Error {
    Error::new(ErrorCode::Unknown, "usage summary response is invalid")
}

fn present_text<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(deserializer)?;
    if let Some(value) = &value {
        validate_text(value).map_err(serde::de::Error::custom)?;
    }
    Ok(value)
}

fn present_generation<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error> {
    let value = Option::<i64>::deserialize(deserializer)?;
    if value.is_some_and(|value| value < 0) {
        return Err(serde::de::Error::custom("generation must be nonnegative"));
    }
    Ok(value)
}

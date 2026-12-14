//! Managed launch definitions and historical Agent Goal reads.
//!
//! Native Goal mode parses but is refused with `unsupported`: the installed
//! harness plugins expose no Goal protocol. A money budget (`max_cost`) is
//! kept only from the Agent's native session cost in its own unit.

use super::reads::{validate_bounded_text, validate_identifier};
use crate::ErrorCode;
use crate::{Error, Result, api::coordination::normalize_claim_glob};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Longest retained check-output snippet in a Goal view.
pub const MAX_GOAL_OBSERVATION_BYTES: usize = 4 * 1024;
/// Longest Goal objective text.
pub const MAX_GOAL_TEXT_BYTES: usize = 64 * 1024;
/// Longest single check argv element or cwd.
pub const MAX_GOAL_CHECK_ARG_BYTES: usize = 4 * 1024;
/// Most check argv elements.
pub const MAX_GOAL_CHECK_ARGS: usize = 32;
/// Check timeout bounds in milliseconds.
pub const MIN_GOAL_CHECK_TIMEOUT_MS: i64 = 1_000;
pub const MAX_GOAL_CHECK_TIMEOUT_MS: i64 = 600_000;
pub const DEFAULT_GOAL_CHECK_TIMEOUT_MS: i64 = 60_000;
/// Upper bound for the internal status view of known Goal checks.
pub const MAX_GOAL_CHECK_DEADLINE_STATUS: usize = 256;
/// Upper bound for every Goal turn/round/progress limit.
pub const MAX_GOAL_LIMIT: i64 = 1_000_000;
/// Cadence bounds in milliseconds. Below a minute a cadence would spin
/// checks; above a week the Goal outlives any useful unattended window.
pub const MIN_GOAL_CADENCE_MS: i64 = 60_000;
pub const MAX_GOAL_CADENCE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Largest Goal money budget, in millionths of its unit.
pub const MAX_GOAL_COST_MICROS: i64 = 1_000_000_000_000_000;
/// Longest native cost unit name.
const MAX_GOAL_COST_UNIT_BYTES: usize = 64;
/// Most `scope` or `check_inputs` globs of one Goal.
pub const MAX_GOAL_SCOPE_GLOBS: usize = 32;
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalCheckDeadlineSource {
    Explicit,
    History,
    Fallback,
}

/// Read-only deadline and bounded history summary for one current project or Goal check.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalCheckDeadlineStatus {
    pub project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Redacted executable label; check identity is the full SHA-256 digest.
    pub check_program: String,
    pub check_id: String,
    pub deadline_ms: i64,
    pub history_size: u64,
    pub source: GoalCheckDeadlineSource,
    pub timeout_retry_safe: bool,
}

crate::wire_enum! {
    #[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub enum GoalMode {
        Eliot => "eliot",
        Native => "native",
    }
    parse_error: Invalid, "goal mode must be eliot or native",
}

crate::wire_enum! {
    #[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub enum GoalStatus {
        Active => "active",
        Paused => "paused",
        Cleared => "cleared",
        Completed => "completed",
        Blocked => "blocked",
    }
    parse_error: Internal, "invalid stored goal status",
}

/// Inputs shared by managed Task admission and historical Agent Goal views.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalDefinition {
    pub text: String,
    pub check: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_timeout_ms: Option<i64>,
    /// Owner assertion that this check is safe to rerun after a closed timeout.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub check_timeout_retry_safe: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_without_progress: Option<i64>,
    /// Legacy round cadence in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cadence_ms: Option<i64>,
    /// Allowed paths as project-relative globs under the workspace's Git root.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    /// When a launch narrows its project policy, paths must match both scope sets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policy_scope: Vec<String>,
    /// Protected check inputs, expressed as project-relative globs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub check_inputs: Vec<String>,
    /// Retained legacy cost cap in the native unit. Cost is accounting only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost: Option<GoalCostLimit>,
    /// One Owner-authorized model or effort change, applied once when the
    /// same failure repeats after the diagnosis step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation: Option<GoalEscalation>,
}

/// A Goal's one escalation: a `configure` of model and/or effort with the
/// Owner's stated reason. Never a ladder and never wider rights.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalEscalation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub reason: String,
}

impl GoalEscalation {
    fn validate(&self) -> Result<()> {
        if self.model.is_none() && self.effort.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal escalation needs a model or an effort",
            ));
        }
        for value in [&self.model, &self.effort].into_iter().flatten() {
            if value.trim().is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "goal escalation model and effort must be short names",
                ));
            }
        }
        if self.reason.trim().is_empty()
            || self.reason.len() > 256
            || self.reason.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal escalation needs a one-line reason of at most 256 bytes",
            ));
        }
        Ok(())
    }
}

/// A Goal's money budget: millionths of one verbatim native cost unit, such
/// as Claude's `usd_estimate`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalCostLimit {
    pub unit: String,
    pub amount_micros: i64,
}

impl GoalCostLimit {
    pub fn validate(&self) -> Result<()> {
        if self.unit.is_empty()
            || self.unit.len() > MAX_GOAL_COST_UNIT_BYTES
            || self
                .unit
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cost unit must be a nonempty native unit name of at most 64 bytes",
            ));
        }
        if !(1..=MAX_GOAL_COST_MICROS).contains(&self.amount_micros) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cost limit must be positive and at most 1e9 units",
            ));
        }
        Ok(())
    }
}

impl GoalDefinition {
    pub fn validate(&self) -> Result<()> {
        validate_bounded_text(
            &self.text,
            MAX_GOAL_TEXT_BYTES,
            "goal text must be nonempty and at most 64 KiB",
        )?;
        if self.check.is_empty() || self.check.len() > MAX_GOAL_CHECK_ARGS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal check requires 1 to 32 explicit argv elements",
            ));
        }
        for arg in &self.check {
            if arg.is_empty() || arg.len() > MAX_GOAL_CHECK_ARG_BYTES {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "goal check argv elements must be nonempty and at most 4 KiB",
                ));
            }
        }
        if let Some(cwd) = &self.check_cwd
            && (cwd.trim().is_empty() || cwd.len() > MAX_GOAL_CHECK_ARG_BYTES)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal check cwd must be nonempty and at most 4 KiB",
            ));
        }
        if self.check_timeout_ms.is_some_and(|timeout_ms| {
            !(MIN_GOAL_CHECK_TIMEOUT_MS..=MAX_GOAL_CHECK_TIMEOUT_MS).contains(&timeout_ms)
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal check timeout must be between 1s and 10m",
            ));
        }
        for (name, limit) in [
            ("max_turns", self.max_turns),
            ("max_rounds", self.max_rounds),
            ("max_without_progress", self.max_without_progress),
        ] {
            if let Some(limit) = limit
                && !(1..=MAX_GOAL_LIMIT).contains(&limit)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("goal {name} must be between 1 and 1000000"),
                ));
            }
        }
        if let Some(cadence_ms) = self.cadence_ms
            && !(MIN_GOAL_CADENCE_MS..=MAX_GOAL_CADENCE_MS).contains(&cadence_ms)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cadence must be between 1 minute and 7 days in milliseconds",
            ));
        }
        if let Some(limit) = &self.max_cost {
            limit.validate()?;
        }
        if let Some(escalation) = &self.escalation {
            escalation.validate()?;
        }
        for (name, globs) in [
            ("scope", &self.scope),
            ("policy_scope", &self.policy_scope),
            ("check_inputs", &self.check_inputs),
        ] {
            if globs.len() > MAX_GOAL_SCOPE_GLOBS {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("goal {name} takes at most {MAX_GOAL_SCOPE_GLOBS} globs"),
                ));
            }
            for glob in globs {
                normalize_claim_glob(glob).map_err(|_| {
                    Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "goal {name} globs are project-relative with / separators and *, ** and ? only"
                        ),
                    )
                })?;
            }
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalCounters {
    #[serde(default)]
    pub rounds: i64,
    #[serde(default)]
    pub turns_at_set: i64,
    #[serde(default)]
    pub turns_used: i64,
    #[serde(default)]
    pub consecutive_same_output: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_output_digest: Option<String>,
    /// Workspace fingerprint recorded after the last failed check, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_observation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_retry_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_at: Option<i64>,
    /// Session cost since the baseline snapshot in the `max_cost` unit, in millionths,
    /// as of the last round. Absent without a budget or while unverified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_spent_micros: Option<i64>,
    /// Why the spent cost could not be verified at the last round.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_unverified: Option<String>,
    /// Consecutive failed rounds whose fully captured check output repeated
    /// the previous one, whatever the workspace did.
    #[serde(default)]
    pub consecutive_same_failure: i64,
    /// Round whose continuation was the diagnosis step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnosis_round: Option<i64>,
    /// Round whose continuation followed the one escalation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_round: Option<i64>,
}

impl GoalCounters {
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("rounds", self.rounds),
            ("turns_at_set", self.turns_at_set),
            ("turns_used", self.turns_used),
            ("consecutive_same_output", self.consecutive_same_output),
            ("consecutive_same_failure", self.consecutive_same_failure),
        ] {
            if value < 0 {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("goal counter {name} must be nonnegative"),
                ));
            }
        }
        if let Some(observation) = &self.last_observation
            && observation.len() > MAX_GOAL_OBSERVATION_BYTES
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal observation exceeds 4 KiB",
            ));
        }
        if self.cost_spent_micros.is_some_and(|spent| spent < 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal spent cost must be nonnegative",
            ));
        }
        Ok(())
    }
}

/// Versioned checker-path identity snapshot stored with a Goal's starting point.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalScopeCheckIdentity {
    /// Version of the retained checker-path identity contract.
    pub version: u8,
    /// Checker paths and their resolution state at baseline capture.
    pub files: Vec<GoalScopeCheckFile>,
    /// The interpreter's entry point could not be identified safely.
    #[serde(default)]
    pub unverified_entry_point: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalScopeCheckFile {
    /// Original argv path, normalized lexically relative to the Git root.
    pub path: String,
    /// Whether the path was absent, unresolved, or resolved at baseline capture.
    pub resolution: GoalScopeCheckResolution,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum GoalScopeCheckResolution {
    Missing,
    Unresolved {
        link_target: Option<String>,
    },
    Resolved {
        target: String,
        link_target: Option<String>,
    },
}

/// Historical baseline for a scoped Agent Goal. Paths are relative to the Git root.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalScopeBase {
    pub root: String,
    /// HEAD at set; absent on an unborn branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// Content digest of each path that already differed from HEAD at set.
    /// That content is the starting point, not the Goal's work.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub changed: BTreeMap<String, String>,
    /// Resolved workspace targets shown by the legacy Goal view.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub check_files: Vec<String>,
    /// Versioned path identity snapshot. Legacy baselines without an identity
    /// use their recorded workspace targets and declared check inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_identity: Option<GoalScopeCheckIdentity>,
}

impl GoalScopeBase {
    pub fn start(&self) -> GoalScopeStart {
        GoalScopeStart {
            head: self.head.clone(),
            changed_paths: self.changed.len(),
            check_files: self.check_files.clone(),
        }
    }
}

/// What a Goal view shows of its recorded starting point, so a manager can
/// compare the final change with it.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalScopeStart {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// Paths already changed at set (their content then is not the Goal's work).
    pub changed_paths: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub check_files: Vec<String>,
}

crate::wire_enum! {
    /// Older daemons can report a running check. With the driver retired,
    /// an unresolved round has an unknown outcome.
    #[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub enum GoalMarkerState {
        Running => "running",
        Unknown => "unknown",
    }
    parse_error: Internal, "invalid stored goal marker state",
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRoundMarker {
    pub round_key: String,
    pub generation: i64,
    pub revision: i64,
    pub state: GoalMarkerState,
    pub updated_at: i64,
}

impl GoalRoundMarker {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.round_key, "goal round marker key must be nonempty")?;
        if self.generation < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal round marker generation must be nonnegative",
            ));
        }
        if self.revision < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal round marker revision must be nonnegative",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalView {
    pub agent: String,
    pub mode: GoalMode,
    pub generation: i64,
    pub revision: i64,
    /// Epoch-millisecond anchor of a cadenced Goal's slots, captured when
    /// the cadence was set and stable across pause/resume. Absent without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cadence_anchor_ms: Option<i64>,
    pub status: GoalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    pub definition: GoalDefinition,
    pub counters: GoalCounters,
    /// Starting point of a Goal with `scope` or `check_inputs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_start: Option<GoalScopeStart>,
    /// `untracked` without a legacy cost cap; otherwise retained accounting readback.
    pub cost_status: String,
    /// Epoch milliseconds of the native snapshot used as the cost baseline.
    /// Absent for a launch-zero baseline or a Goal without a recorded time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_baseline_observed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_round_key: Option<String>,
    /// Latest unresolved round for this generation, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round_marker: Option<GoalRoundMarker>,
    pub updated_at: i64,
}

impl GoalView {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.agent, "goal agent must be nonempty")?;
        if self.generation < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal generation must be nonnegative",
            ));
        }
        if self.revision < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal revision must be nonnegative",
            ));
        }
        if self.cadence_anchor_ms.is_some_and(|anchor| anchor < 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cadence anchor must be nonnegative",
            ));
        }
        if self.definition.cadence_ms.is_none() && self.cadence_anchor_ms.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cadence anchor needs a cadence",
            ));
        }
        if self.definition.cadence_ms.is_some() && self.cadence_anchor_ms.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cadenced goal needs its captured anchor",
            ));
        }
        self.definition.validate()?;
        self.counters.validate()?;
        if self
            .cost_baseline_observed_at
            .is_some_and(|at| at < 0 || self.definition.max_cost.is_none())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cost baseline observation is invalid",
            ));
        }
        validate_bounded_text(
            &self.cost_status,
            256,
            "goal cost status must be short text",
        )?;
        if let Some(marker) = &self.round_marker {
            marker.validate()?;
        }
        Ok(())
    }
}

fn default_mode() -> GoalMode {
    GoalMode::Eliot
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalGetRequest {
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
}

impl GoalGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.agent, "goal agent must be nonempty")
    }

    /// A missing Goal reads as none, never as an error.
    pub fn validate_response(&self, response: &Option<GoalView>) -> Result<()> {
        let Some(view) = response else {
            return self.validate();
        };
        if self.validate().is_err()
            || view.agent != self.agent
            || view.mode != self.mode
            || view.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.get response does not match the requested goal",
            ));
        }
        Ok(())
    }
}

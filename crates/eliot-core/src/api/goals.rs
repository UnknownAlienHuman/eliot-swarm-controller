//! Typed Eliot-mode Goal definitions, reads and explicit rounds.
//!
//! Native Goal mode parses but is refused with `unsupported`: the installed
//! harness plugins expose no Goal protocol. A money budget (`max_cost`) is
//! kept only from the Agent's native session cost in its own unit.

use crate::ErrorCode;
use crate::{Error, Result, api::coordination::normalize_claim_glob, limits::MAX_TEXT_BYTES};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Longest retained check-output snippet in a Goal view.
pub const MAX_GOAL_OBSERVATION_BYTES: usize = 4 * 1024;
pub const CHECK_SPAWN_RETRYABLE: &str = "check_spawn_retryable";
pub const UNSUCCESSFUL_TURN_NO_WORK: &str = "unsuccessful_turn_no_work";
pub const UNSUCCESSFUL_TURN_WORK_UNVERIFIED: &str = "unsuccessful_turn_work_unverified";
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
/// Number of recent successful runs retained for one project/check identity.
pub const GOAL_CHECK_HISTORY_LIMIT: usize = 20;
/// A deadline is history-derived only after this many successful runs.
pub const GOAL_CHECK_HISTORY_MIN_SAMPLES: usize = 3;
/// Upper bound for the internal status view of known Goal checks.
pub const MAX_GOAL_CHECK_DEADLINE_STATUS: usize = 256;
const GOAL_CHECK_DEADLINE_MULTIPLIER: i128 = 5;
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
/// Most paths already changed when a scoped Goal is set; a larger starting
/// change set is refused rather than recorded incompletely.
pub const MAX_GOAL_SCOPE_BASE_PATHS: usize = 512;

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

/// Use an explicit deadline when present; otherwise derive five times the
/// median of the newest 20 successful runs, with a 60-second short-history
/// fallback and a 60-to-600-second derived range. `history_ms` is newest first.
pub fn derive_goal_check_deadline_ms(
    explicit_timeout_ms: Option<i64>,
    history_ms: &[i64],
) -> (i64, GoalCheckDeadlineSource) {
    if let Some(timeout_ms) = explicit_timeout_ms {
        return (timeout_ms, GoalCheckDeadlineSource::Explicit);
    }

    let sample = &history_ms[..history_ms.len().min(GOAL_CHECK_HISTORY_LIMIT)];
    if sample.len() < GOAL_CHECK_HISTORY_MIN_SAMPLES {
        return (
            DEFAULT_GOAL_CHECK_TIMEOUT_MS,
            GoalCheckDeadlineSource::Fallback,
        );
    }

    let mut sorted = sample.to_vec();
    sorted.sort_unstable();
    let middle = sorted.len() / 2;
    let median_ms = if sorted.len().is_multiple_of(2) {
        (i128::from(sorted[middle - 1]) + i128::from(sorted[middle])) / 2
    } else {
        i128::from(sorted[middle])
    };
    let deadline_ms = (median_ms * GOAL_CHECK_DEADLINE_MULTIPLIER).clamp(
        i128::from(DEFAULT_GOAL_CHECK_TIMEOUT_MS),
        i128::from(MAX_GOAL_CHECK_TIMEOUT_MS),
    ) as i64;
    (deadline_ms, GoalCheckDeadlineSource::History)
}

/// Stable identity for a check's argv and optional working-directory override.
/// The normal Agent worktree is implicit, so linked worktrees share history.
pub fn goal_check_digest(check: &[String], cwd: Option<&str>) -> Result<String> {
    let encoded = serde_json::to_vec(&(check, cwd))
        .map_err(|_| Error::new(ErrorCode::Internal, "goal check argv could not be encoded"))?;
    Ok(crate::api::inference::sha256_hex(&encoded))
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalMode {
    Eliot,
    Native,
}

impl GoalMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Eliot => "eliot",
            Self::Native => "native",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "eliot" => Ok(Self::Eliot),
            "native" => Ok(Self::Native),
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "goal mode must be eliot or native",
            )),
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Active,
    Paused,
    Cleared,
    Completed,
    Blocked,
}

impl GoalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Cleared => "cleared",
            Self::Completed => "completed",
            Self::Blocked => "blocked",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "cleared" => Ok(Self::Cleared),
            "completed" => Ok(Self::Completed),
            "blocked" => Ok(Self::Blocked),
            _ => Err(Error::new(
                ErrorCode::Internal,
                "invalid stored goal status",
            )),
        }
    }
}

/// Goal-owned work for a folder assignment. The brief's Agent keeps working
/// under this check until its Goal completes or blocks, and only then
/// retires. The check runs in the Agent's own workspace.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignmentGoal {
    pub check: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_timeout_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub check_timeout_retry_safe: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_without_progress: Option<i64>,
}

impl AssignmentGoal {
    /// The Goal frozen for one selected brief.
    pub fn definition(&self, brief: &str) -> GoalDefinition {
        GoalDefinition {
            text: format!(
                "Finish the assigned brief {brief}. The Goal check decides when it is done."
            ),
            check: self.check.clone(),
            check_cwd: None,
            check_timeout_ms: self.check_timeout_ms,
            check_timeout_retry_safe: self.check_timeout_retry_safe,
            max_turns: self.max_turns,
            max_rounds: self.max_rounds,
            max_without_progress: self.max_without_progress,
            cadence_ms: None,
            scope: Vec::new(),
            policy_scope: Vec::new(),
            check_inputs: Vec::new(),
            max_cost: None,
            escalation: None,
        }
    }

    /// Assignment Goals drive automatically on idle, so they need a turn or
    /// round budget like any cadence-less Goal.
    pub fn validate(&self) -> Result<()> {
        let definition = self.definition("brief.md");
        definition.validate()?;
        definition.require_auto_bound()
    }
}

/// Frozen Goal inputs. Any change advances the Goal revision.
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
    #[serde(default, skip_serializing_if = "is_false")]
    pub check_timeout_retry_safe: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_without_progress: Option<i64>,
    /// Optional cadence in milliseconds. A cadenced Goal rounds on anchored
    /// time slots instead of idle events; without one rounds name idle seqs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cadence_ms: Option<i64>,
    /// Paths the Goal's work may change: project-relative globs (`/`, `*`,
    /// `**`, `?`) under the workspace's Git root. With it Swarm records the
    /// starting point at `set` and blocks the Goal on any change outside.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    /// When a launch narrows its project policy, paths must match both scope sets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policy_scope: Vec<String>,
    /// The check's own inputs, as the same globs. A passing check after one
    /// of them changed is not accepted as completion: the Goal blocks for a
    /// separate review. Workspace files named by the check argv are added.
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

    /// The `configure` args this escalation submits.
    pub fn configure_args(&self) -> serde_json::Value {
        let mut args = serde_json::Map::new();
        if let Some(model) = &self.model {
            args.insert("model".to_owned(), model.clone().into());
        }
        if let Some(effort) = &self.effort {
            args.insert("effort".to_owned(), effort.clone().into());
        }
        serde_json::Value::Object(args)
    }
}

/// What a failed round's continuation asks of the Agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GoalContinuationStage {
    /// Fix what the check reports.
    Repair,
    /// Two approaches failed the same way: diagnose before changing more.
    Diagnose,
    /// The same failure followed the diagnosis: the one escalation applies.
    Escalate,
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
        if self.text.trim().is_empty() || self.text.len() > MAX_GOAL_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal text must be nonempty and at most 64 KiB",
            ));
        }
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

    /// Whether Swarm records a starting point and checks the change scope.
    pub fn tracks_changes(&self) -> bool {
        !self.scope.is_empty() || !self.policy_scope.is_empty() || !self.check_inputs.is_empty()
    }

    /// Automatic `on_idle` driving needs a bound: a Goal without a cadence
    /// is driven on every idle event, so it must set `max_turns` or
    /// `max_rounds`. Cadenced Goals round only on explicit slots and need
    /// none. Checked at `set`, never on stored views.
    pub fn require_auto_bound(&self) -> Result<()> {
        if self.cadence_ms.is_none() && self.max_turns.is_none() && self.max_rounds.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal without a cadence drives automatically on idle and needs max_turns or max_rounds",
            ));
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
    /// Workspace fingerprint read right after the last failed check; the next
    /// round compares its pre-check read with it, so the check's own writes
    /// are never progress. Absent without a Git binding or after a failed read.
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
    /// The same-failure streak after a failed check with this output, and
    /// the continuation it calls for: the second identical failure in a row
    /// (two failed approaches) asks for one diagnosis, and an identical
    /// failure after that applies the Goal's one escalation, if any.
    pub fn failure_stage(
        &self,
        definition: &GoalDefinition,
        output_complete: bool,
        output_digest: Option<&str>,
    ) -> (i64, GoalContinuationStage) {
        let same = output_complete
            && output_digest.is_some()
            && self.last_output_digest.as_deref() == output_digest;
        let streak = if same {
            self.consecutive_same_failure.saturating_add(1)
        } else {
            0
        };
        let stage = if streak >= 2
            && self.diagnosis_round.is_some()
            && self.escalation_round.is_none()
            && definition.escalation.is_some()
        {
            GoalContinuationStage::Escalate
        } else if streak >= 1 && self.diagnosis_round.is_none() {
            GoalContinuationStage::Diagnose
        } else {
            GoalContinuationStage::Repair
        };
        (streak, stage)
    }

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

/// Starting point Swarm records at `set` for a Goal with `scope` or
/// `check_inputs`. Paths are relative to the Git root `root`.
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

/// Durable single-flight marker for one round: `running` while its check
/// runs, `unknown` when the round ended without a commit (check unknown,
/// interference, crash). An unknown marker burns its round key: the next
/// round needs a new idle key.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalMarkerState {
    Running,
    Unknown,
}

impl GoalMarkerState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "running" => Ok(Self::Running),
            "unknown" => Ok(Self::Unknown),
            _ => Err(Error::new(
                ErrorCode::Internal,
                "invalid stored goal marker state",
            )),
        }
    }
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
        if self.round_key.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal round marker key must be nonempty",
            ));
        }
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
    /// Live in-flight round if any, else the latest unknown marker of this
    /// generation. Absent when no round is unresolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round_marker: Option<GoalRoundMarker>,
    pub updated_at: i64,
}

impl GoalView {
    pub fn validate(&self) -> Result<()> {
        validate_agent(&self.agent)?;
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
        if self.cost_status.trim().is_empty() || self.cost_status.len() > 256 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal cost status must be short text",
            ));
        }
        if let Some(marker) = &self.round_marker {
            marker.validate()?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalSetRequest {
    pub id: String,
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
    pub definition: GoalDefinition,
}

fn default_mode() -> GoalMode {
    GoalMode::Eliot
}

impl GoalSetRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal set id must be nonempty",
            ));
        }
        validate_agent(&self.agent)?;
        self.definition.validate()?;
        // Native mode is refused as unsupported either way; only Eliot
        // Goals drive automatically and need the bound.
        if self.mode == GoalMode::Eliot {
            self.definition.require_auto_bound()?;
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &GoalView) -> Result<()> {
        if self.validate().is_err()
            || response.agent != self.agent
            || response.mode != self.mode
            || response.definition != self.definition
            || response.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.set response does not match the requested goal",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalGetRequest {
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
}

/// Empty request for the Owner-only readback that checks whether the retired
/// Agent Goal driver has no remaining durable launch, round, custody, or
/// continuation work.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct GoalRetirementStatusRequest {}

impl GoalRetirementStatusRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }

    pub fn validate_response(&self, response: &GoalRetirementStatus) -> Result<()> {
        let clear = response.legacy_launch_intents_without_plain == 0
            && response.frozen_goal_launch_commands == 0
            && response.live_goals == 0
            && response.pending_goal_rounds == 0
            && response.unknown_goal_round_records == 0
            && response.unsettled_goal_markers == 0
            && response.goal_continuation_commands == 0
            && response.pending_goal_audit_cycles == 0
            && response.audit_eligible_goals == 0
            && response.goal_audit_commands == 0
            && response.goal_auditor_custody == 0
            && response.unknown_goal_states == 0
            && response.missing_goal_commands == 0;
        if response.drained != clear {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal retirement status has an inconsistent drained flag",
            ));
        }
        Ok(())
    }
}

/// Counts of durable Goal work that must be absent before retiring the old
/// Goal driver. Any nonzero count, or unknown evidence, keeps `drained` false.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRetirementStatus {
    pub drained: bool,
    pub legacy_launch_intents_without_plain: u64,
    pub frozen_goal_launch_commands: u64,
    pub live_goals: u64,
    pub pending_goal_rounds: u64,
    pub unknown_goal_round_records: u64,
    pub unsettled_goal_markers: u64,
    pub goal_continuation_commands: u64,
    pub pending_goal_audit_cycles: u64,
    pub audit_eligible_goals: u64,
    pub goal_audit_commands: u64,
    pub goal_auditor_custody: u64,
    pub unknown_goal_states: u64,
    pub missing_goal_commands: u64,
}

impl GoalGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_agent(&self.agent)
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

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalPauseRequest {
    pub id: String,
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl GoalPauseRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal pause id must be nonempty",
            ));
        }
        validate_agent(&self.agent)?;
        if let Some(reason) = &self.reason
            && (reason.trim().is_empty() || reason.len() > MAX_GOAL_OBSERVATION_BYTES)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal pause reason must be nonempty and at most 4 KiB",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &GoalView) -> Result<()> {
        if self.validate().is_err()
            || response.agent != self.agent
            || response.mode != self.mode
            || response.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.pause response does not match the requested goal",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalClearRequest {
    pub id: String,
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
}

impl GoalClearRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal clear id must be nonempty",
            ));
        }
        validate_agent(&self.agent)
    }

    pub fn validate_response(&self, response: &GoalView) -> Result<()> {
        if self.validate().is_err()
            || response.agent != self.agent
            || response.mode != self.mode
            || response.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.clear response does not match the requested goal",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalResumeRequest {
    pub id: String,
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
}

impl GoalResumeRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal resume id must be nonempty",
            ));
        }
        validate_agent(&self.agent)
    }

    pub fn validate_response(&self, response: &GoalView) -> Result<()> {
        if self.validate().is_err()
            || response.agent != self.agent
            || response.mode != self.mode
            || response.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.resume response does not match the requested goal",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRoundCloseRequest {
    pub id: String,
    pub agent: String,
    /// A burned Eliot-mode key in the form `idle:SEQ` or `slot:N`.
    pub round: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
}

impl GoalRoundCloseRequest {
    pub fn round_key(&self) -> Result<(&str, i64)> {
        if let Some((kind, number)) = self.round.split_once(':')
            && matches!(kind, "idle" | "slot")
            && let Ok(number) = number.parse::<i64>()
            && number >= i64::from(kind == "slot")
            && self.round == format!("{kind}:{number}")
        {
            return Ok((kind, number));
        }
        Err(Error::new(
            ErrorCode::Invalid,
            "round must be idle:SEQ or slot:N",
        ))
    }

    pub fn validate(&self) -> Result<()> {
        validate_agent(&self.agent)?;
        self.round_key()?;
        if self.id.is_empty()
            || self.generation.is_some_and(|n| n < 1)
            || self.revision.is_some_and(|n| n < 1)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid Goal round close binding",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &GoalRoundCloseResponse) -> Result<()> {
        if super::agent_lifecycle::validate_ulid(&response.id).is_err()
            || response.agent != self.agent
            || response.round != self.round
            || response.generation < 1
            || response.revision < 1
            || self.generation.is_some_and(|n| n != response.generation)
            || self.revision.is_some_and(|n| n != response.revision)
            || response.event_seq < 1
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Goal round close receipt does not match the request",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoalRoundCloseResponse {
    /// The original assertion id, including when read back through a fresh request id.
    pub id: String,
    pub agent: String,
    pub round: String,
    pub generation: i64,
    pub revision: i64,
    pub event_seq: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRoundRequest {
    pub id: String,
    pub agent: String,
    #[serde(default = "default_mode")]
    pub mode: GoalMode,
    /// Idle-event key. Exactly one of the two key forms is present; the
    /// form must match the Goal (slots for cadenced Goals, idle seqs else).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_seq: Option<i64>,
    /// Anchored cadence slot index (first slot is 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<i64>,
}

impl GoalRoundRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "goal round id must be nonempty",
            ));
        }
        validate_agent(&self.agent)?;
        match (self.idle_seq, self.slot) {
            (Some(idle_seq), None) => {
                if idle_seq < 0 {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "goal round idle_seq must be nonnegative",
                    ));
                }
            }
            (None, Some(slot)) => {
                if slot < 1 {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "goal round slot must be at least 1",
                    ));
                }
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "goal round needs exactly one of idle_seq, slot",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &GoalRoundResponse) -> Result<()> {
        if self.validate().is_err()
            || response.id != self.id
            || response.view.agent != self.agent
            || response.view.mode != self.mode
            || response.view.validate().is_err()
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "goal.round response does not match the requested goal",
            ));
        }
        match response.outcome {
            GoalRoundOutcome::Continued => {
                if response
                    .command_id
                    .as_deref()
                    .is_none_or(|id| id.trim().is_empty() || id == self.id)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "goal.round continuation does not match the requested mutation",
                    ));
                }
                let Some(continuation) = &response.continuation else {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "goal.round continuation omits its admitted command",
                    ));
                };
                if Some(continuation.command_id.as_str()) != response.command_id.as_deref()
                    || continuation.agent.as_deref() != Some(self.agent.as_str())
                    || continuation.generation != Some(response.view.generation)
                    || continuation.linked_command.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "goal.round continuation does not match the requested mutation",
                    ));
                }
                if response.reason.is_some() {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "continued goal.round response must not carry a block reason",
                    ));
                }
            }
            GoalRoundOutcome::Blocked | GoalRoundOutcome::Retryable => {
                if response
                    .reason
                    .as_ref()
                    .is_none_or(|reason| reason.trim().is_empty())
                    || response.command_id.is_some()
                    || response.continuation.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "blocked or retryable goal.round response must carry only a reason",
                    ));
                }
                if response.outcome == GoalRoundOutcome::Retryable
                    && (response.view.status != GoalStatus::Active
                        || !matches!(
                            response.reason.as_deref(),
                            Some(
                                CHECK_SPAWN_RETRYABLE
                                    | UNSUCCESSFUL_TURN_NO_WORK
                                    | UNSUCCESSFUL_TURN_WORK_UNVERIFIED
                            )
                        ))
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "retryable goal.round response requires an active Goal and a recognized retry reason",
                    ));
                }
            }
            GoalRoundOutcome::Completed => {
                if response.reason.is_some()
                    || response.command_id.is_some()
                    || response.continuation.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "completed goal.round response must not carry a continuation",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalRoundOutcome {
    Completed,
    Blocked,
    Continued,
    Retryable,
}

/// Data of a retained `goal.round` event. The enclosing event binds the
/// Agent and generation. Observations remain in the owner-only Goal view.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRoundEvent {
    pub id: String,
    pub mode: GoalMode,
    pub revision: i64,
    pub round_key: String,
    pub outcome: GoalRoundEventOutcome,
    pub reason: Option<String>,
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_timeout_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_timeout_ms: Option<i64>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalRoundEventOutcome {
    Completed,
    Blocked,
    Continued,
    Retryable,
    Unknown,
}

impl From<GoalRoundOutcome> for GoalRoundEventOutcome {
    fn from(outcome: GoalRoundOutcome) -> Self {
        match outcome {
            GoalRoundOutcome::Completed => Self::Completed,
            GoalRoundOutcome::Blocked => Self::Blocked,
            GoalRoundOutcome::Continued => Self::Continued,
            GoalRoundOutcome::Retryable => Self::Retryable,
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoalRoundResponse {
    /// The original round mutation id, separate from its optional SEND id.
    pub id: String,
    pub outcome: GoalRoundOutcome,
    /// Blocked or retryable only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Continued only; the distinct SEND id frozen when the round was claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    pub view: GoalView,
    /// Continued only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<crate::api::CommandSubmitResponse>,
}

fn validate_agent(agent: &str) -> Result<()> {
    if agent.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "goal agent must be nonempty",
        ));
    }
    Ok(())
}

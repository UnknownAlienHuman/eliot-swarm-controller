//! Heavy-work and harness-doctor readbacks. The daemon owns
//! detection and commit; these DTOs only shape the fleet and per-Agent views.

use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Default fleet window for heavy work per Agent, in seconds.
pub const DEFAULT_OBSERVE_WINDOW_SECS: u64 = 3600;
/// Longest fleet window, in seconds (seven days).
pub const MAX_OBSERVE_WINDOW_SECS: u64 = 7 * 24 * 3600;
/// Most episodes returned in one fleet response.
pub const MAX_HEAVY_EPISODES: usize = 500;
/// Most harnesses reported by one doctor response.
pub const MAX_DOCTOR_HARNESSES: usize = 16;
/// Longest retained category or basis text on the wire.
pub const MAX_OBSERVE_TEXT_BYTES: usize = 128;

fn text(value: &str, field: &str) -> Result<()> {
    if super::text_violation(
        value,
        MAX_OBSERVE_TEXT_BYTES,
        true,
        super::ControlPolicy::Allow,
    )
    .is_some()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("observe {field} must be a bounded nonempty string"),
        ));
    }
    Ok(())
}

/// Heavy-work rollup for one Agent generation: episode count, latest
/// category and total CPU. Absent (`None` on the parent) when no heavy
/// episode was ever recorded.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeavySummaryView {
    pub episodes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_ended_at: Option<i64>,
    pub total_cpu_ms: u64,
}

impl HeavySummaryView {
    pub fn validate(&self) -> Result<()> {
        if let Some(category) = &self.latest_category {
            text(category, "heavy category")?;
        }
        if let Some(ended) = self.latest_ended_at
            && ended < 0
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy end time is invalid",
            ));
        }
        if self.episodes == 0 && self.latest_category.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy latest needs its episode count",
            ));
        }
        Ok(())
    }
}

/// One closed heavy episode as recorded in the journal.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeavyEpisodeView {
    pub agent: String,
    pub generation: i64,
    pub category: String,
    pub category_source: String,
    pub started_at: i64,
    pub ended_at: i64,
    pub end_source: String,
    pub duration_ms: i64,
    pub cpu_ms: i64,
    pub peak_rss_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

impl HeavyEpisodeView {
    /// Strict parse of our own `activity.heavy` payload next to its binding.
    pub fn from_record(agent: &str, generation: i64, data: &Value) -> Result<Self> {
        let get_i64 = |field: &str| {
            data.get(field).and_then(Value::as_i64).ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("observe heavy episode lacks {field}"),
                )
            })
        };
        let get_u64 = |field: &str| {
            data.get(field).and_then(Value::as_u64).ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("observe heavy episode lacks {field}"),
                )
            })
        };
        let get_text = |field: &str| {
            data.get(field)
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        format!("observe heavy episode lacks {field}"),
                    )
                })
                .map(str::to_owned)
        };
        let view = Self {
            agent: agent.to_owned(),
            generation,
            category: get_text("category")?,
            category_source: get_text("category_source")?,
            started_at: get_i64("started_at")?,
            ended_at: get_i64("ended_at")?,
            end_source: get_text("end_source")?,
            duration_ms: get_i64("duration_ms")?,
            cpu_ms: get_i64("cpu_ms")?,
            peak_rss_bytes: get_u64("peak_rss_bytes")?,
            exit_code: data
                .get("exit_code")
                .and_then(Value::as_i64)
                .and_then(|code| i32::try_from(code).ok()),
        };
        view.validate()?;
        Ok(view)
    }

    pub fn validate(&self) -> Result<()> {
        crate::parse_agent_id(&self.agent)?;
        if self.generation < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy generation is invalid",
            ));
        }
        text(&self.category, "heavy category")?;
        text(&self.category_source, "heavy category source")?;
        text(&self.end_source, "heavy end source")?;
        if self.ended_at < self.started_at || self.duration_ms < 0 || self.cpu_ms < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy times are invalid",
            ));
        }
        Ok(())
    }
}

/// Heavy work for one Agent over a window: newest episodes first plus totals.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeavyAgentTotals {
    pub agent: String,
    #[serde(deserialize_with = "events")]
    pub episodes: Vec<HeavyEpisodeView>,
    pub total_duration_ms: u64,
    pub total_cpu_ms: u64,
    pub peak_rss_bytes: u64,
}

impl HeavyAgentTotals {
    pub fn validate(&self) -> Result<()> {
        crate::parse_agent_id(&self.agent)?;
        if self.episodes.len() > MAX_HEAVY_EPISODES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy page exceeds its bound",
            ));
        }
        for episode in &self.episodes {
            episode.validate()?;
            if episode.agent != self.agent {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "observe heavy episode escapes its agent",
                ));
            }
        }
        Ok(())
    }
}

fn events<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<HeavyEpisodeView>, D::Error> {
    let raw = Vec::<Value>::deserialize(deserializer)?;
    if raw.len() > MAX_HEAVY_EPISODES {
        return Err(serde::de::Error::custom(
            "observe heavy page exceeds its bound",
        ));
    }
    raw.into_iter()
        .map(|value| {
            if !value.is_object() {
                return Err(serde::de::Error::custom(
                    "observe heavy episode must be an object",
                ));
            }
            let view: HeavyEpisodeView =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            view.validate().map_err(serde::de::Error::custom)?;
            Ok(view)
        })
        .collect()
}

/// Fleet heavy-work readback over a window.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserveHeavyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_secs: Option<u64>,
}

impl ObserveHeavyRequest {
    pub fn effective_window_secs(&self) -> u64 {
        self.window_secs.unwrap_or(DEFAULT_OBSERVE_WINDOW_SECS)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(agent) = &self.agent {
            crate::parse_agent_id(agent)?;
        }
        if self.generation.is_some_and(|generation| generation < 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy generation is invalid",
            ));
        }
        if self.generation.is_some() && self.agent.is_none() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy generation needs its agent",
            ));
        }
        if self.effective_window_secs() == 0
            || self.effective_window_secs() > MAX_OBSERVE_WINDOW_SECS
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy window is out of range",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &ObserveHeavyResponse) -> Result<()> {
        if self.validate().is_err() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy request is invalid",
            ));
        }
        if reply.window_secs != self.effective_window_secs() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy window was not honored",
            ));
        }
        let mut count = 0;
        for totals in &reply.agents {
            totals.validate()?;
            if let Some(agent) = &self.agent
                && totals.agent != *agent
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "observe heavy agent escapes its filter",
                ));
            }
            if let Some(generation) = self.generation
                && totals
                    .episodes
                    .iter()
                    .any(|episode| episode.generation != generation)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "observe heavy generation escapes its filter",
                ));
            }
            count += totals.episodes.len();
        }
        if count > MAX_HEAVY_EPISODES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "observe heavy page exceeds its bound",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserveHeavyResponse {
    pub window_secs: u64,
    pub since: i64,
    #[serde(deserialize_with = "totals")]
    pub agents: Vec<HeavyAgentTotals>,
    pub truncated: bool,
}

fn totals<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<HeavyAgentTotals>, D::Error> {
    let raw = Vec::<Value>::deserialize(deserializer)?;
    if raw.len() > 1000 {
        return Err(serde::de::Error::custom(
            "observe heavy fleet exceeds its bound",
        ));
    }
    raw.into_iter()
        .map(|value| {
            if !value.is_object() {
                return Err(serde::de::Error::custom(
                    "observe heavy totals must be an object",
                ));
            }
            let totals: HeavyAgentTotals =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            totals.validate().map_err(serde::de::Error::custom)?;
            Ok(totals)
        })
        .collect()
}

/// Facts from the installed executable, ordinary Agents and provider readbacks.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorHarnessEntry {
    pub harness: String,
    pub installed: bool,
    pub version: Option<String>,
    pub signed_in: Option<bool>,
    pub quota_remaining_percent: Option<u8>,
    pub quota_retry_at_ms: Option<i64>,
    /// Earliest retry for a quota-limited route, not a harness-wide allowance.
    pub route_quota_retry_at_ms: Option<i64>,
    pub check_outcome: HarnessCheckOutcome,
    pub failure_error: Option<String>,
    pub action: String,
}

impl DoctorHarnessEntry {
    pub fn summary(&self) -> String {
        let version = self.version.as_deref().unwrap_or("version unknown");
        if !self.installed {
            return format!("{}: not installed; {}", self.harness, self.action);
        }
        let login = match self.signed_in {
            Some(true) => "signed in",
            Some(false) => "signed out",
            None => "sign-in unknown",
        };
        let quota = match self.quota_remaining_percent {
            Some(0) => "empty".to_owned(),
            Some(p) => format!("{p}% left"),
            None if self.route_quota_retry_at_ms.is_some() => "empty on a route".to_owned(),
            None => "unknown".to_owned(),
        };
        let mut line = format!(
            "{}: installed {version}; {login}; quota {quota}",
            self.harness
        );
        if let Some(at) = self
            .quota_retry_at_ms
            .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        {
            let event = if self.quota_remaining_percent == Some(0) {
                "retry"
            } else {
                "resets"
            };
            line.push_str(&format!(" ({event} {at:.0})"));
        }
        if let Some(at) = self
            .route_quota_retry_at_ms
            .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        {
            if self.quota_remaining_percent.is_some() {
                line.push_str("; route quota empty");
            }
            line.push_str(&format!(" (retry {at:.0})"));
        }
        line.push_str(&format!("; {}", self.check_outcome.as_str()));
        if let Some(error) = &self.failure_error {
            line.push_str(&format!(": {error}"));
        }
        if !self.action.is_empty() {
            line.push_str(&format!("; {}", self.action));
        }
        line
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessCheckOutcome {
    NotUsedYet,
    Inconclusive,
    Works,
    Failed,
}

impl HarnessCheckOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotUsedYet => "not used yet",
            Self::Inconclusive => "no successful turn yet",
            Self::Works => "works",
            Self::Failed => "starts fail",
        }
    }
}

/// Last used version, without polling installations on status reads.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCheckStatus {
    pub harness: String,
    pub version: String,
    pub outcome: HarnessCheckOutcome,
    pub checked_at: Option<i64>,
    pub failure_error: Option<String>,
}

/// An explicit profile command whose executable is absent.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileCommandIssue {
    pub profile: String,
    pub harness: String,
    pub configured_cmd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<crate::api::harness::HarnessCandidate>,
}

impl ProfileCommandIssue {
    pub fn validate(&self) -> Result<()> {
        let valid = |value: &str, max: usize| {
            !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
        };
        if !valid(&self.profile, 128)
            || !super::is_supported_harness(&self.harness)
            || !valid(&self.configured_cmd, 4096)
            || self.replacement.as_ref().is_some_and(|replacement| {
                !valid(&replacement.cmd, 4096)
                    || replacement
                        .version
                        .as_deref()
                        .is_some_and(|version| !valid(version, 256))
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "doctor profile command issue is invalid",
            ));
        }
        Ok(())
    }

    pub fn validate_list(issues: &[Self]) -> Result<()> {
        if issues.len() > super::MAX_LISTED_PROFILES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "doctor profile command issues are oversized",
            ));
        }
        let mut profiles = std::collections::HashSet::new();
        for issue in issues {
            issue.validate()?;
            if !profiles.insert(issue.profile.as_str()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "doctor profile command issues repeat",
                ));
            }
        }
        Ok(())
    }
}

/// Request for `harness.doctor`. Empty object: no parameters.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessDoctorRequest {}

impl HarnessDoctorRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }

    pub fn validate_response(&self, reply: &HarnessDoctorResponse) -> Result<()> {
        if reply.harnesses.is_empty() || reply.harnesses.len() > MAX_DOCTOR_HARNESSES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "doctor response is empty or oversized",
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for entry in &reply.harnesses {
            text(&entry.harness, "doctor harness")?;
            if !seen.insert(entry.harness.as_str()) {
                return Err(Error::new(ErrorCode::Invalid, "doctor harnesses repeat"));
            }
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessDoctorResponse {
    pub harnesses: Vec<DoctorHarnessEntry>,
    pub issues: Vec<String>,
}

/// Bounded per-Agent work summary covering Git progress versus frozen `base_oid`
/// (commits ahead, changed files, insertions and deletions across committed and
/// dirty work, last write and commit times) and current-turn tool/message counts.
/// When Git or caps prevent observation, `available` is `false` with `reason`
/// and all Git counters stay `None` — never a fake zero.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkSummaryView {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_ahead: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_changed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insertions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_write_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub messages: Option<u64>,
}

impl WorkSummaryView {
    pub fn unavailable(reason: impl Into<String>, turn_counts: Option<(u64, u64)>) -> Self {
        let (tool_calls, messages) = match turn_counts {
            Some((tools, msgs)) => (Some(tools), Some(msgs)),
            None => (None, None),
        };
        Self {
            available: false,
            reason: Some(reason.into()),
            commits_ahead: None,
            files_changed: None,
            insertions: None,
            deletions: None,
            last_write_at: None,
            last_commit_at: None,
            tool_calls,
            messages,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.available {
            if self.reason.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "available work summary must not carry an unavailable reason",
                ));
            }
            if self.commits_ahead.is_none()
                || self.files_changed.is_none()
                || self.insertions.is_none()
                || self.deletions.is_none()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "available work summary requires Git counters",
                ));
            }
        } else {
            let Some(reason) = &self.reason else {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "unavailable work summary requires a reason",
                ));
            };
            text(reason, "work reason")?;
            if self.commits_ahead.is_some()
                || self.files_changed.is_some()
                || self.insertions.is_some()
                || self.deletions.is_some()
                || self.last_write_at.is_some()
                || self.last_commit_at.is_some()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "unavailable work summary must not report Git counters",
                ));
            }
        }
        if self.last_write_at.is_some_and(|ts| ts < 0)
            || self.last_commit_at.is_some_and(|ts| ts < 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "work summary timestamp is invalid",
            ));
        }
        if self.tool_calls.is_some() != self.messages.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "work summary turn activity requires both tool_calls and messages",
            ));
        }
        Ok(())
    }
}

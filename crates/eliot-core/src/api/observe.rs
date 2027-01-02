//! Harness doctor and work readbacks.

use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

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

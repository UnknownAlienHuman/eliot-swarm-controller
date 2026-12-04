//! Retained operational settings and legacy automation migration markers.

use super::{MAX_PROFILE_NAME_LEN, read_config, validate_routing_role};
use eliot_core as core;
use eliot_core::ErrorCode;
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};

/// Legacy Run grants are parsed only so startup can report an explicit
/// migration blocker before dispatch starts.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunGrantConfig {
    #[serde(default)]
    pub(crate) interpreters: BTreeMap<String, toml::Value>,
    #[serde(default)]
    pub(crate) run_env: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct AutomationConfig {
    #[serde(default = "default_max_event_backlog")]
    pub(crate) max_event_backlog: i64,
    /// Omission enables guarded child completion cleanup and previews age-based cleanup.
    /// Explicit `true` also permits age-based removal. Explicit `false` pauses both.
    #[serde(default)]
    pub(crate) auto_cleanup: Option<bool>,
    /// Minimum age before automatic cleanup, measured from the later of the
    /// artifact creation and the exact terminal generation end.
    #[serde(default = "default_auto_cleanup_after")]
    pub(crate) auto_cleanup_after: String,
    #[serde(default)]
    pub(crate) git_base_notices: GitBaseNoticeConfig,
    #[serde(default)]
    pub(crate) run: RunGrantConfig,
    #[serde(default)]
    pub(crate) assignments: BTreeMap<String, AssignmentConfig>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct GitBaseNoticeConfig {
    pub(crate) enabled: bool,
    pub(crate) wake: bool,
}

impl Default for GitBaseNoticeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            wake: true,
        }
    }
}

/// Settings-owned identity and bounds for a routing-aware backlog assignment.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct AssignmentConfig {
    pub(crate) folder: String,
    pub(crate) workspace: String,
    #[serde(default = "default_assignment_role")]
    pub(crate) role: String,
    pub(crate) max_busy: u32,
    pub(crate) interval: String,
    /// Clean up build/temp directories and managed worktrees after an
    /// applied stop retires an assignment Agent, through the existing
    /// completion-rule stop path. Off by default; not a second executor.
    #[serde(default)]
    pub(crate) cleanup_on_retire: bool,
    /// Off pauses the assignment: its launch timer starts no brief, while
    /// the completion rule still retires the Agents already running.
    #[serde(default = "default_assignment_enabled")]
    pub(crate) enabled: bool,
    /// Goal-owned work: each brief's Agent keeps working under this check
    /// and retires when its Goal completes or blocks, not on its first
    /// completed turn. Absent keeps one-turn work.
    #[serde(default)]
    pub(crate) goal: Option<core::api::AssignmentGoal>,
}

impl Default for AutomationConfig {
    fn default() -> Self {
        Self {
            max_event_backlog: default_max_event_backlog(),
            auto_cleanup: None,
            auto_cleanup_after: default_auto_cleanup_after(),
            git_base_notices: GitBaseNoticeConfig::default(),
            run: RunGrantConfig::default(),
            assignments: BTreeMap::new(),
        }
    }
}

impl AutomationConfig {
    pub(super) fn validate(self, _source: &str) -> core::Result<Self> {
        if self.max_event_backlog <= 0 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: automation.max_event_backlog must be a positive integer",
            ));
        }
        if self.auto_cleanup_after.trim() != self.auto_cleanup_after
            || self.auto_cleanup_after.is_empty()
            || self.auto_cleanup_after.len() > 64
            || crate::automation::parse_positive_duration_ms(&self.auto_cleanup_after).is_err()
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: automation.auto_cleanup_after must be a positive duration",
            ));
        }
        if !self.run.interpreters.is_empty() || !self.run.run_env.is_empty() {
            return Err(core::Error::new(
                ErrorCode::Unsupported,
                "legacy automation Run grants are no longer supported; move the action to an accepted Task or message trigger",
            ));
        }
        for (key, assignment) in &self.assignments {
            if assignment.enabled {
                return Err(core::Error::new(
                    ErrorCode::Unsupported,
                    format!(
                        "legacy folder assignment `{key}` is enabled; migrate it to an accepted cron folder trigger before restarting"
                    ),
                ));
            }
            if key.is_empty()
                || key.len() > MAX_PROFILE_NAME_LEN
                || !key.chars().all(|character| {
                    character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
                })
                || assignment.folder.trim().is_empty()
                || !Path::new(&assignment.folder).is_absolute()
                || !Path::new(&assignment.workspace).is_absolute()
                || assignment.workspace.trim().is_empty()
                || assignment.folder.chars().any(char::is_control)
                || assignment.workspace.chars().any(char::is_control)
                || assignment.max_busy == 0
                || assignment.max_busy > 1000
                || assignment.interval.trim() != assignment.interval
                || assignment.interval.is_empty()
                || crate::automation::parse_positive_duration_ms(&assignment.interval).is_err()
            {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: automation assignment has invalid identity, paths, capacity or interval",
                ));
            }
            validate_routing_role(&assignment.role)?;
            if let Some(goal) = &assignment.goal {
                goal.validate().map_err(|error| {
                    core::Error::new(
                        ErrorCode::ProfileError,
                        format!("config.toml: automation assignment goal: {}", error.message),
                    )
                })?;
            }
        }
        Ok(self)
    }
}

fn default_max_event_backlog() -> i64 {
    100_000
}

fn default_auto_cleanup_after() -> String {
    "7d".to_owned()
}

fn default_assignment_enabled() -> bool {
    true
}

fn default_assignment_role() -> String {
    "worker".to_owned()
}

pub(crate) fn load_automation_config(data_root: &Path) -> core::Result<AutomationConfig> {
    read_automation_config(data_root).map(|(config, _)| config)
}

pub(crate) fn load_automation_config_snapshot(
    data_root: &Path,
) -> core::Result<(Option<String>, AutomationConfig)> {
    let (config, source) = read_automation_config(data_root)?;
    let revision = source.as_deref().map(super::profiles_edit::revision_of);
    Ok((revision, config))
}

fn read_automation_config(data_root: &Path) -> core::Result<(AutomationConfig, Option<String>)> {
    let Some((config, source)) = read_config(data_root)? else {
        return Ok((AutomationConfig::default(), None));
    };
    let config = config.automation.validate(&source)?;
    Ok((config, Some(source)))
}

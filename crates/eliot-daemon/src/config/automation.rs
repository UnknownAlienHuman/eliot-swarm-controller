//! Retained operational settings and legacy automation migration markers.

use super::read_config;
use crate::monitor::GitBaseNoticeConfig;
use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_core::api::AutomaticCleanupPolicy;
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub(crate) struct AutomationConfig {
    #[serde(default)]
    auto_cleanup: Option<bool>,
    /// Minimum age before automatic cleanup, measured from the later of the
    /// artifact creation and the exact terminal generation end.
    #[serde(default = "default_auto_cleanup_after")]
    pub(crate) auto_cleanup_after: String,
    #[serde(default)]
    pub(crate) git_base_notices: GitBaseNoticeConfig,
    #[serde(default)]
    pub(crate) assignments: BTreeMap<String, AssignmentConfig>,
}

/// Flags for legacy folder cutover and cleanup of already-admitted Agents.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct AssignmentConfig {
    #[serde(default)]
    pub(crate) cleanup_on_retire: bool,
}

impl Default for AutomationConfig {
    fn default() -> Self {
        Self {
            auto_cleanup: None,
            auto_cleanup_after: default_auto_cleanup_after(),
            git_base_notices: GitBaseNoticeConfig::default(),
            assignments: BTreeMap::new(),
        }
    }
}

impl AutomationConfig {
    pub(crate) fn auto_cleanup_policy(&self) -> AutomaticCleanupPolicy {
        match self.auto_cleanup {
            None | Some(true) => AutomaticCleanupPolicy::Enabled,
            Some(false) => AutomaticCleanupPolicy::Disabled,
        }
    }

    pub(super) fn validate(self) -> core::Result<Self> {
        if self.auto_cleanup_after.trim() != self.auto_cleanup_after
            || self.auto_cleanup_after.is_empty()
            || self.auto_cleanup_after.len() > 64
            || crate::common::parse_positive_duration_ms(&self.auto_cleanup_after).is_err()
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: automation.auto_cleanup_after must be a positive duration",
            ));
        }
        Ok(self)
    }
}

fn default_auto_cleanup_after() -> String {
    "7d".to_owned()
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
    let config = config.automation.validate()?;
    Ok((config, Some(source)))
}

//! Settings shared by local readers and the revision-checked settings API.
use crate::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::time::Duration;

pub fn invalid(path: &str, reason: &str) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!("config.toml: {path}: {reason}"),
    )
}

/// Report the field, never the rejected value.
pub fn decode<T: DeserializeOwned>(path: &str, value: &Value) -> Result<T> {
    serde_path_to_error::deserialize(value).map_err(|error| {
        let field = error.path().to_string();
        invalid(&format!("{path}.{field}"), "invalid setting value")
    })
}

/// Only the original keys are editable. An older reader ignores newer keys.
pub fn overlay(
    path: &str,
    base: &mut Value,
    value: &Value,
    unknown: &mut impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    if let Value::Object(table) = base {
        let entries = value
            .as_object()
            .ok_or_else(|| invalid(path, "expected a table"))?;
        for (key, item) in entries {
            let field = format!("{path}.{key}");
            if let Some(slot) = table.get_mut(key) {
                overlay(&field, slot, item, unknown)?;
            } else {
                unknown(&field)?;
            }
        }
    } else {
        // Arrays replace the whole value, including arrays of tables.
        if let Some(template) = base.get(0).filter(|item| item.is_object())
            && let Some(items) = value.as_array()
        {
            for (index, item) in items.iter().enumerate() {
                overlay(
                    &format!("{path}[{index}]"),
                    &mut template.clone(),
                    item,
                    unknown,
                )?;
            }
        }
        *base = value.clone();
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CliSettings {
    /// Waiting for stopped agents to resume after an update restart.
    update_resume_wait_secs: u64,
    /// Waiting for the old daemon to exit after a committed restart.
    update_restart_exit_wait_secs: u64,
    /// Waiting for a rollback candidate daemon to exit.
    update_candidate_exit_wait_secs: u64,
    /// A new release binary answering `--operator-release-info`.
    update_release_info_timeout_secs: u64,
    /// One `daemon.restart_status` read during an update drain.
    update_restart_status_timeout_secs: u64,
    /// One drain progress report read during an update.
    update_drain_report_timeout_secs: u64,
    /// Waiting for one agent stop during a stand/operator shutdown.
    operator_stop_wait_secs: u64,
    /// Waiting for process custody to settle after a stop.
    custody_settle_secs: u64,
    /// One call to an operating-system tool (schtasks, systemctl).
    external_tool_timeout_secs: u64,
    /// One git call while creating a stand's scratch repository.
    stand_git_timeout_secs: u64,
    /// The git program the stand setup invokes.
    git_program: String,
}

impl Default for CliSettings {
    fn default() -> Self {
        Self {
            update_resume_wait_secs: 120,
            update_restart_exit_wait_secs: 120,
            update_candidate_exit_wait_secs: 5,
            update_release_info_timeout_secs: 5,
            update_restart_status_timeout_secs: 5,
            update_drain_report_timeout_secs: 2,
            operator_stop_wait_secs: 90,
            custody_settle_secs: 10,
            external_tool_timeout_secs: 30,
            stand_git_timeout_secs: 10,
            git_program: "git".to_owned(),
        }
    }
}

impl CliSettings {
    pub fn update_resume_wait(&self) -> Duration {
        Duration::from_secs(self.update_resume_wait_secs)
    }

    pub fn update_restart_exit_wait(&self) -> Duration {
        Duration::from_secs(self.update_restart_exit_wait_secs)
    }

    pub fn update_candidate_exit_wait(&self) -> Duration {
        Duration::from_secs(self.update_candidate_exit_wait_secs)
    }

    pub fn update_release_info_timeout(&self) -> Duration {
        Duration::from_secs(self.update_release_info_timeout_secs)
    }

    pub fn update_restart_status_timeout(&self) -> Duration {
        Duration::from_secs(self.update_restart_status_timeout_secs)
    }

    pub fn update_drain_report_timeout(&self) -> Duration {
        Duration::from_secs(self.update_drain_report_timeout_secs)
    }

    pub fn operator_stop_wait(&self) -> Duration {
        Duration::from_secs(self.operator_stop_wait_secs)
    }

    pub fn custody_settle(&self) -> Duration {
        Duration::from_secs(self.custody_settle_secs)
    }

    pub fn external_tool_timeout(&self) -> Duration {
        Duration::from_secs(self.external_tool_timeout_secs)
    }

    pub fn stand_git_timeout(&self) -> Duration {
        Duration::from_secs(self.stand_git_timeout_secs)
    }

    pub fn git_program(&self) -> &str {
        &self.git_program
    }

    pub fn parse(value: &Value) -> Result<Self> {
        let settings: Self = decode("cli", value)?;
        for (name, value) in serde_json::json!(settings).as_object().unwrap() {
            if value.as_u64().is_some_and(|n| !(1..=86_400).contains(&n)) {
                return Err(invalid(
                    &format!("cli.{name}"),
                    "must be between 1 and 86400 seconds",
                ));
            }
        }
        let program = &settings.git_program;
        if program.is_empty() || program.chars().any(char::is_control) || program != program.trim()
        {
            return Err(invalid(
                "cli.git_program",
                "must be a non-empty program name or path without control characters",
            ));
        }
        Ok(settings)
    }
}

//! The `[cli]` section of the owner's `config.toml`.
//!
//! These seconds bound how long the CLI itself waits for the outside
//! world: a daemon draining during an update, an operating-system tool
//! (schtasks, systemctl), a new release binary's first answer. They
//! depend on this computer and on those programs, not on Swarm logic.
//! The build carries the original values; the owner overrides
//! individual keys in `[cli]`, and the CLI re-reads the file on every
//! load, so an edit applies to the next command without rebuilding. A
//! bad key is an error naming the full key (`cli.<key>`); a missing
//! file or section yields the original values. The daemon does not
//! parse this section — it only keeps it from being reported as an
//! unknown field.

use super::support::Failure;
use eliot_core::{Error, ErrorCode};
use serde::Deserialize;
use std::{path::Path, time::Duration};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
struct CliSettingsFile {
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

impl Default for CliSettingsFile {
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

/// The CLI's external timings and program names, resolved from `[cli]`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CliSettings {
    file: CliSettingsFile,
}

impl CliSettings {
    pub(crate) fn update_resume_wait(&self) -> Duration {
        Duration::from_secs(self.file.update_resume_wait_secs)
    }

    pub(crate) fn update_restart_exit_wait(&self) -> Duration {
        Duration::from_secs(self.file.update_restart_exit_wait_secs)
    }

    pub(crate) fn update_candidate_exit_wait(&self) -> Duration {
        Duration::from_secs(self.file.update_candidate_exit_wait_secs)
    }

    pub(crate) fn update_release_info_timeout(&self) -> Duration {
        Duration::from_secs(self.file.update_release_info_timeout_secs)
    }

    pub(crate) fn update_restart_status_timeout(&self) -> Duration {
        Duration::from_secs(self.file.update_restart_status_timeout_secs)
    }

    pub(crate) fn update_drain_report_timeout(&self) -> Duration {
        Duration::from_secs(self.file.update_drain_report_timeout_secs)
    }

    pub(crate) fn operator_stop_wait(&self) -> Duration {
        Duration::from_secs(self.file.operator_stop_wait_secs)
    }

    pub(crate) fn custody_settle(&self) -> Duration {
        Duration::from_secs(self.file.custody_settle_secs)
    }

    pub(crate) fn external_tool_timeout(&self) -> Duration {
        Duration::from_secs(self.file.external_tool_timeout_secs)
    }

    pub(crate) fn stand_git_timeout(&self) -> Duration {
        Duration::from_secs(self.file.stand_git_timeout_secs)
    }

    pub(crate) fn git_program(&self) -> &str {
        &self.file.git_program
    }
}

fn key_error(key: &str, detail: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!("config.toml: cli.{key}: {detail}"),
    )
}

/// Load the `[cli]` section of `<data_dir>/config.toml`.
pub(crate) fn load_cli_settings(data_dir: &Path) -> Result<CliSettings, Failure> {
    let path = data_dir.join("config.toml");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CliSettings::default());
        }
        Err(error) => {
            return Err(Failure::for_read(Error::new(
                ErrorCode::ProfileError,
                format!("config.toml: cannot read {}: {error}", path.display()),
            )));
        }
    };
    let document: toml::Table = toml::from_str(&text).map_err(|error| {
        Failure::for_read(Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: cli: {error}"),
        ))
    })?;
    let Some(section) = document.get("cli") else {
        return Ok(CliSettings::default());
    };
    let file: CliSettingsFile = section.clone().try_into().map_err(|error| {
        Failure::for_read(Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: cli: {error}"),
        ))
    })?;
    let fields: [(&str, u64); 10] = [
        ("update_resume_wait_secs", file.update_resume_wait_secs),
        (
            "update_restart_exit_wait_secs",
            file.update_restart_exit_wait_secs,
        ),
        (
            "update_candidate_exit_wait_secs",
            file.update_candidate_exit_wait_secs,
        ),
        (
            "update_release_info_timeout_secs",
            file.update_release_info_timeout_secs,
        ),
        (
            "update_restart_status_timeout_secs",
            file.update_restart_status_timeout_secs,
        ),
        (
            "update_drain_report_timeout_secs",
            file.update_drain_report_timeout_secs,
        ),
        ("operator_stop_wait_secs", file.operator_stop_wait_secs),
        ("custody_settle_secs", file.custody_settle_secs),
        (
            "external_tool_timeout_secs",
            file.external_tool_timeout_secs,
        ),
        ("stand_git_timeout_secs", file.stand_git_timeout_secs),
    ];
    for (name, value) in fields {
        if !(1..=86_400).contains(&value) {
            return Err(Failure::for_read(key_error(
                name,
                "must be between 1 and 86400 seconds",
            )));
        }
    }
    if file.git_program.is_empty()
        || file.git_program.chars().any(char::is_control)
        || file.git_program != file.git_program.trim()
    {
        return Err(Failure::for_read(key_error(
            "git_program",
            "must be a non-empty program name or path without control characters",
        )));
    }
    Ok(CliSettings { file })
}

/// Load `[cli]` from the CLI's own data directory (the `--data-dir`
/// choice, `ELIOT_HOME`, or the saved/default root), for the call
/// sites that operate on something else (a release folder, a stand
/// workspace) and have no data directory at hand.
pub(crate) fn load_cli_settings_default_dir() -> Result<CliSettings, Failure> {
    let root = eliot_client::resolve_data_dir(None).map_err(Failure::for_read)?;
    load_cli_settings(&root)
}

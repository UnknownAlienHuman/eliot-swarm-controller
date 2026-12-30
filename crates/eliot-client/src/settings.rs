//! The `[client]` section of the owner's `config.toml`.
//!
//! The client library serves the CLI and the desktop, and both run on
//! the owner's computer against a daemon on the same computer. The
//! seconds below bound how long the client waits for that daemon and
//! for the computer it runs on; they are not Swarm logic. The build
//! carries the original values; the owner overrides individual keys in
//! `[client]`, and this module re-reads the file on every load, so an
//! edit applies to the next call without rebuilding or restarting
//! anything. A bad key is an error naming the full key
//! (`client.<key>`); a missing file or section yields the original
//! values. The daemon does not parse this section — it only keeps it
//! from being reported as an unknown field.

use eliot_core::{Error, ErrorCode, Result};
use serde::Deserialize;
use std::{path::Path, time::Duration};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
struct ClientSettingsFile {
    /// One daemon RPC with no method-specific budget.
    call_timeout_secs: u64,
    /// Waiting for a daemon this client started to become ready.
    startup_wait_secs: u64,
    /// One status probe while starting or stopping a daemon.
    startup_rpc_timeout_secs: u64,
    /// Waiting for the running daemon to repair a data-dir ACL.
    acl_repair_wait_secs: u64,
    /// Window for one IPC connect probe.
    ipc_probe_secs: u64,
}

impl Default for ClientSettingsFile {
    fn default() -> Self {
        Self {
            call_timeout_secs: 35,
            startup_wait_secs: 30,
            startup_rpc_timeout_secs: 2,
            acl_repair_wait_secs: 6,
            ipc_probe_secs: 2,
        }
    }
}

/// The client's external timings, resolved from `[client]`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientSettings {
    file: ClientSettingsFile,
}

impl ClientSettings {
    pub fn call_timeout(&self) -> Duration {
        Duration::from_secs(self.file.call_timeout_secs)
    }

    pub fn startup_wait(&self) -> Duration {
        Duration::from_secs(self.file.startup_wait_secs)
    }

    pub fn startup_rpc_timeout(&self) -> Duration {
        Duration::from_secs(self.file.startup_rpc_timeout_secs)
    }

    pub fn acl_repair_wait(&self) -> Duration {
        Duration::from_secs(self.file.acl_repair_wait_secs)
    }

    pub fn ipc_probe(&self) -> Duration {
        Duration::from_secs(self.file.ipc_probe_secs)
    }
}

fn key_error(key: &str, detail: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!("config.toml: client.{key}: {detail}"),
    )
}

/// Load the `[client]` section of `<data_dir>/config.toml`.
pub fn load_client_settings(data_dir: &Path) -> Result<ClientSettings> {
    let path = data_dir.join("config.toml");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ClientSettings::default());
        }
        Err(error) => {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!("config.toml: cannot read {}: {error}", path.display()),
            ));
        }
    };
    let document: toml::Table = toml::from_str(&text).map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: client: {error}"),
        )
    })?;
    let Some(section) = document.get("client") else {
        return Ok(ClientSettings::default());
    };
    let file: ClientSettingsFile = section.clone().try_into().map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: client: {error}"),
        )
    })?;
    let fields: [(&str, u64); 5] = [
        ("call_timeout_secs", file.call_timeout_secs),
        ("startup_wait_secs", file.startup_wait_secs),
        ("startup_rpc_timeout_secs", file.startup_rpc_timeout_secs),
        ("acl_repair_wait_secs", file.acl_repair_wait_secs),
        ("ipc_probe_secs", file.ipc_probe_secs),
    ];
    for (name, value) in fields {
        if !(1..=86_400).contains(&value) {
            return Err(key_error(name, "must be between 1 and 86400 seconds"));
        }
    }
    Ok(ClientSettings { file })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_yields_original_values() {
        let settings = load_client_settings(Path::new("no-such-dir-m27")).unwrap();
        assert_eq!(settings.call_timeout(), Duration::from_secs(35));
        assert_eq!(settings.startup_wait(), Duration::from_secs(30));
        assert_eq!(settings.startup_rpc_timeout(), Duration::from_secs(2));
    }
}

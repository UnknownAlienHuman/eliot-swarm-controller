//! Read the CLI's local settings afresh for each command.
use super::support::Failure;
use eliot_core::{Error, ErrorCode, api::local_settings::CliSettings};
use std::path::Path;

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
    let document: serde_json::Value = toml::from_str(&text).map_err(|error| {
        Failure::for_read(Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: cli: {error}"),
        ))
    })?;
    let Some(section) = document.get("cli") else {
        return Ok(CliSettings::default());
    };
    CliSettings::parse(section).map_err(Failure::for_read)
}

/// Load `[cli]` from the CLI's own data directory (the `--data-dir`
/// choice, `ELIOT_HOME`, or the saved/default root), for the call
/// sites that operate on something else (a release folder, a stand
/// workspace) and have no data directory at hand.
pub(crate) fn load_cli_settings_default_dir() -> Result<CliSettings, Failure> {
    let root = eliot_client::resolve_data_dir(None).map_err(Failure::for_read)?;
    load_cli_settings(&root)
}

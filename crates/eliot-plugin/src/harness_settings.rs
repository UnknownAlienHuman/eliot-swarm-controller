//! Per-harness settings from the owner's `config.toml`.
//!
//! Everything a plugin knows about another program lives in the
//! `[harness.<name>]` section of the one writable settings file. The build
//! carries only the original values, supplied by the plugin as a TOML
//! document; the file overrides individual keys. The file is re-read on
//! every load, so an edit applies to the next agent start, model read or
//! quota read without rebuilding or restarting Swarm. A bad key is an
//! error naming the full key (`harness.<name>.<key>`); a missing file or
//! section yields the original values.

use eliot_core::{Error, ErrorCode, Result};
use serde::de::DeserializeOwned;
use std::{path::PathBuf, sync::OnceLock};

static CONFIG_FILE: OnceLock<PathBuf> = OnceLock::new();

/// Record where `config.toml` lives. The daemon records it for its own
/// process; a plugin records the path the daemon passes at initialize.
pub fn set_config_file(path: impl Into<PathBuf>) {
    let _ = CONFIG_FILE.set(path.into());
}

pub fn config_file() -> Option<PathBuf> {
    CONFIG_FILE.get().cloned()
}

fn key_error(harness: &str, key: &str, detail: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!("config.toml: harness.{harness}.{key}: {detail}"),
    )
}

/// Load the settings for one harness: the plugin's original values
/// (`defaults`, a TOML document holding the section body) overlaid with
/// the `[harness.<name>]` section of `config.toml`, key by key.
pub fn load<T: DeserializeOwned>(harness: &str, defaults: &str) -> Result<T> {
    let mut merged: toml::Value = toml::from_str(defaults).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("built-in harness defaults for {harness} are invalid: {error}"),
        )
    })?;
    if let Some(section) = file_section(harness)? {
        let table = section
            .as_table()
            .ok_or_else(|| key_error(harness, "", "the section must be a table"))?;
        for (key, value) in table {
            let defaults_table = merged.as_table_mut().expect("defaults are a table");
            if !defaults_table.contains_key(key) {
                return Err(key_error(harness, key, "unknown setting"));
            }
            check_keys(harness, defaults_table, key, value)?;
            // Validate this one key against the original values so a bad
            // value names its key instead of failing the whole section.
            let mut probe = merged.clone();
            overlay(
                probe.as_table_mut().expect("defaults are a table"),
                key,
                value.clone(),
            );
            if let Err(error) = probe.clone().try_into::<T>() {
                return Err(key_error(harness, key, error));
            }
            merged = probe;
        }
    }
    merged.try_into().map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: harness.{harness}: {error}"),
        )
    })
}

/// Reject keys inside a nested table that the original values do not
/// define, naming the dotted key.
fn check_keys(
    harness: &str,
    defaults: &toml::map::Map<String, toml::Value>,
    key: &str,
    value: &toml::Value,
) -> Result<()> {
    if let (Some(toml::Value::Table(known)), toml::Value::Table(incoming)) =
        (defaults.get(key), value)
    {
        for (inner_key, inner_value) in incoming {
            if !known.contains_key(inner_key) {
                return Err(key_error(
                    harness,
                    &format!("{key}.{inner_key}"),
                    "unknown setting",
                ));
            }
            check_keys(harness, known, inner_key, inner_value)?;
        }
    }
    Ok(())
}

fn overlay(table: &mut toml::map::Map<String, toml::Value>, key: &str, value: toml::Value) {
    match (table.get_mut(key), value) {
        (Some(toml::Value::Table(existing)), toml::Value::Table(incoming)) => {
            for (inner_key, inner_value) in incoming {
                overlay(existing, &inner_key, inner_value);
            }
        }
        (slot, value) => *slot.expect("key checked by caller") = value,
    }
}

fn file_section(harness: &str) -> Result<Option<toml::Value>> {
    let Some(path) = config_file() else {
        return Ok(None);
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!("config.toml: cannot read {}: {error}", path.display()),
            ));
        }
    };
    let document: toml::Value = toml::from_str(&text).map_err(|error| {
        Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: harness.{harness}: {error}"),
        )
    })?;
    Ok(document
        .get("harness")
        .and_then(|harness_table| harness_table.get(harness))
        .cloned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Sample {
        name: String,
        count: u64,
        #[serde(default)]
        flags: Vec<String>,
    }

    const DEFAULTS: &str = "name = \"original\"\ncount = 3\nflags = [\"a\"]\n";

    #[test]
    fn missing_file_yields_defaults() {
        let sample: Sample = load("sample", DEFAULTS).unwrap();
        assert_eq!(sample.name, "original");
        assert_eq!(sample.count, 3);
    }
}

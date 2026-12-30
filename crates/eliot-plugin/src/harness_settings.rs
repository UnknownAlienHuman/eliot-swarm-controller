//! Per-harness settings from the owner's `config.toml`.
//!
//! Everything a plugin knows about another program lives in the
//! `[harness.<name>]` section of the one writable settings file. The build
//! carries only the original values, supplied by the plugin as a TOML
//! document; the file overrides individual keys. The file is re-read on
//! every load, so an edit applies to the next agent start, model read or
//! quota read without rebuilding or restarting Swarm. A missing file or
//! section yields the original values. An unknown key is skipped with a
//! warning on stderr (an older build must survive a file written by a
//! newer one); a value of the wrong type is an error naming the full key.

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
                warn_unknown(harness, key);
                continue;
            }
            let value = &filter_keys(harness, defaults_table, key, value.clone());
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

fn warn_unknown(harness: &str, key: &str) {
    eprintln!("config.toml: harness.{harness}.{key}: unknown setting, ignored");
}

/// Drop keys inside a nested table that the original values do not
/// define, warning with the dotted key; known keys keep their values.
fn filter_keys(
    harness: &str,
    defaults: &toml::map::Map<String, toml::Value>,
    key: &str,
    value: toml::Value,
) -> toml::Value {
    if let (Some(toml::Value::Table(known)), toml::Value::Table(incoming)) =
        (defaults.get(key), &value)
    {
        let mut kept = toml::map::Map::new();
        for (inner_key, inner_value) in incoming {
            if !known.contains_key(inner_key) {
                warn_unknown(harness, &format!("{key}.{inner_key}"));
                continue;
            }
            kept.insert(
                inner_key.clone(),
                filter_keys(harness, known, inner_key, inner_value.clone()),
            );
        }
        return toml::Value::Table(kept);
    }
    value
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

    #[derive(Debug, Deserialize, PartialEq)]
    struct Nested {
        name: String,
        inner: Inner,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Inner {
        speed: u64,
        label: String,
    }

    const NESTED_DEFAULTS: &str = "name = \"original\"\n[inner]\nspeed = 5\nlabel = \"base\"\n";

    #[test]
    fn unknown_keys_are_skipped_and_bad_types_error() {
        let path = std::env::temp_dir().join(format!(
            "eliot-harness-settings-test-{}.toml",
            std::process::id()
        ));
        std::fs::write(
            &path,
            "[harness.nested]\nbogus = 1\nname = \"changed\"\n[harness.nested.inner]\nnope = true\nspeed = 9\n",
        )
        .unwrap();
        set_config_file(path.clone());
        let nested: Nested = load("nested", NESTED_DEFAULTS).unwrap();
        assert_eq!(nested.name, "changed");
        assert_eq!(nested.inner.speed, 9);
        assert_eq!(nested.inner.label, "base");

        std::fs::write(&path, "[harness.nested.inner]\nspeed = \"fast\"\n").unwrap();
        let error = load::<Nested>("nested", NESTED_DEFAULTS).unwrap_err();
        assert!(
            error.to_string().contains("harness.nested.inner"),
            "{error}"
        );
        let _ = std::fs::remove_file(&path);
    }
}

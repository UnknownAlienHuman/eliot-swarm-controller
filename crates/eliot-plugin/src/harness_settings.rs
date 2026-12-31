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

use eliot_core::api::local_settings::{decode, overlay};
use eliot_core::{Error, ErrorCode, Result};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{path::PathBuf, sync::OnceLock};

static CONFIG_FILE: OnceLock<PathBuf> = OnceLock::new();

/// Record where `config.toml` lives. The daemon records it for its own
/// process; a plugin records the path the daemon passes at initialize.
pub fn set_config_file(path: impl Into<PathBuf>) {
    let path = path.into();
    let _ = CONFIG_FILE.set(path.clone());
    eliot_core::api::HarnessCapabilities::set_config_file(path);
}

pub fn config_file() -> Option<PathBuf> {
    CONFIG_FILE.get().cloned()
}

/// The same defaults and typed decoder used by the plugin at launch.
pub struct Declaration {
    name: &'static str,
    defaults: &'static str,
    check: fn(&str, &Value) -> Result<()>,
}

impl Declaration {
    pub const fn new<T: DeserializeOwned>(name: &'static str, defaults: &'static str) -> Self {
        Self::with_check(name, defaults, |path, value| {
            decode::<T>(path, value).map(drop)
        })
    }

    pub const fn with_check(
        name: &'static str,
        defaults: &'static str,
        check: fn(&str, &Value) -> Result<()>,
    ) -> Self {
        Self {
            name,
            defaults,
            check,
        }
    }
}

static DECLARATIONS: OnceLock<&[Declaration]> = OnceLock::new();

pub fn register(declarations: &'static [Declaration]) {
    let _ = DECLARATIONS.set(declarations);
}

fn original(name: &str, defaults: &str) -> Result<Value> {
    toml::from_str(defaults).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid built-in defaults for {name}"),
        )
    })
}

pub fn defaults() -> Result<Value> {
    let mut effective = serde_json::json!({});
    for d in DECLARATIONS.get().copied().unwrap_or_default() {
        effective[d.name] = original(d.name, d.defaults)?;
    }
    Ok(effective)
}

pub fn validate(effective: &Value) -> Result<()> {
    for d in DECLARATIONS.get().copied().unwrap_or_default() {
        (d.check)(&format!("harness.{}", d.name), &effective[d.name])?;
    }
    Ok(())
}

pub fn load<T: DeserializeOwned>(harness: &str, defaults: &str) -> Result<T> {
    let path = format!("harness.{harness}");
    let mut merged = original(harness, defaults)?;
    if let Some(section) = file_section(harness)? {
        overlay(&path, &mut merged, &section, &mut |field| {
            eprintln!(
                "config.toml: {}: unknown setting, ignored",
                eliot_core::redact_secret_shapes(field)
            );
            Ok(())
        })?;
    }
    decode(&path, &merged)
}

fn file_section(harness: &str) -> Result<Option<Value>> {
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
    let document: Value = toml::from_str(&text).map_err(|error| {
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

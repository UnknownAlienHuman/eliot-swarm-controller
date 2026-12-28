//! Child environments for ACP launches and bounded read-only native commands.

#[cfg(windows)]
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use eliot_core::{Error, ErrorCode, Result};
use serde_json::Value;

use crate::session::{TargetEnvironment, target_environment};

#[cfg(windows)]
pub fn prepend_system32_to_path(environment: &mut Vec<(OsString, OsString)>) -> Result<()> {
    let system_root = std::env::var_os("SystemRoot")
        .or_else(|| std::env::var_os("WINDIR"))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                format!(
                    "{} Windows system root is unavailable",
                    super::vendor::label()
                ),
            )
        })?;
    let system32 = PathBuf::from(system_root).join("System32");
    if !system32.is_absolute() || !system32.is_dir() {
        return Err(Error::new(
            ErrorCode::Unavailable,
            format!(
                "{} Windows System32 directory is unavailable",
                super::vendor::label()
            ),
        ));
    }

    let path_index = environment
        .iter()
        .position(|(name, _)| name.to_string_lossy().eq_ignore_ascii_case("PATH"));
    let existing_path = match path_index {
        Some(index) => Some(environment[index].1.clone()),
        None => std::env::var_os("PATH"),
    };
    let mut path_entries = vec![system32];
    if let Some(existing_path) = existing_path.filter(|path| !path.is_empty()) {
        path_entries.extend(std::env::split_paths(&existing_path));
    }
    let path = std::env::join_paths(path_entries).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            format!("{} Windows child PATH is invalid", super::vendor::label()),
        )
    })?;
    if let Some(index) = path_index {
        environment[index].1 = path;
    } else {
        environment.push((OsString::from("PATH"), path));
    }
    Ok(())
}

/// Build the child environment for the read-only `model.list` catalogue
/// probe: the same construction as the launch path (`target_environment`
/// over the frozen `pass_env` names plus the Windows `System32` prepend),
/// resolved from the plugin's own minimal process environment. Agent
/// identity is never added here: discovery carries no Agent credentials, and
/// frozen `pass_env` names in Eliot's reserved namespace are refused rather
/// than leaked into the child.
pub fn reader_environment(snapshot: &Value) -> Result<TargetEnvironment> {
    let mut object = serde_json::Map::new();
    if let Some(names) = snapshot.get("pass_env").and_then(Value::as_array) {
        for name in names.iter().filter_map(Value::as_str) {
            if name
                .get(..6)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ELIOT_"))
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "discovery cannot receive reserved ELIOT_* environment names",
                ));
            }
            if let Some(value) = std::env::var_os(name) {
                let value = value.into_string().map_err(|_| {
                    Error::new(
                        ErrorCode::Invalid,
                        format!(
                            "{} model.list environment is not valid Unicode",
                            super::vendor::label()
                        ),
                    )
                })?;
                object.insert(name.to_owned(), Value::String(value));
            }
        }
    }
    #[cfg_attr(
        not(windows),
        allow(unused_mut, reason = "only Windows prepends System32 to PATH")
    )]
    let mut environment = target_environment(
        Some(&Value::Object(object)),
        snapshot.get("pass_env"),
        super::vendor::label(),
    )?;
    #[cfg(windows)]
    prepend_system32_to_path(&mut environment.variables)?;
    Ok(environment)
}

/// Strip the Windows verbatim path prefix (`\\?\`, including the long-UNC
/// `\\?\UNC\` form) so a canonicalized directory can be handed to native
/// tooling that builds `file://` URLs from its roots: AGY 1.5.3 rejects the
/// escaped `?` and drops the whole root, with its hooks, without firing.
/// The stripped path names the identical directory on Windows; elsewhere,
/// and for non-UTF-8 paths, this is the identity.
pub fn without_verbatim_prefix(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let Some(text) = path.as_os_str().to_str() else {
            return path.to_owned();
        };
        if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{unc}"));
        }
        if let Some(plain) = text.strip_prefix(r"\\?\") {
            return PathBuf::from(plain);
        }
        path.to_owned()
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

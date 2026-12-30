//! Private Runtime temp directories and their ordinary age-based cleanup.
#[cfg(windows)]
use crate::platform::data_dir::ensure_private_data_dir;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_store::ProjectionReaders;
use serde_json::Value;
use std::{fs, path::Path, time::Duration};

pub(crate) const RUNTIME_TEMP_VARIABLES: [&str; 3] = ["TEMP", "TMP", "TMPDIR"];
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

pub(crate) fn apply_environment(
    environment: &mut serde_json::Map<String, Value>,
    temp: Option<&str>,
) {
    if let Some(temp) = temp {
        environment.retain(|name, _| {
            !RUNTIME_TEMP_VARIABLES
                .iter()
                .any(|key| name.eq_ignore_ascii_case(key))
        });
        environment.extend(
            RUNTIME_TEMP_VARIABLES.map(|name| (name.to_owned(), Value::String(temp.to_owned()))),
        );
    }
}

pub(crate) fn prepare(root: &Path, owner: &str) -> Result<Option<String>> {
    #[cfg(not(windows))]
    {
        let _ = (root, owner);
        Ok(None)
    }
    #[cfg(windows)]
    {
        let plugins = ensure_private_data_dir(root.join("plugins"))?;
        let path = ensure_private_data_dir(plugins.join(format!("temp-{owner}")))?;
        Ok(Some(eliot_core::display_path(&path.to_string_lossy())))
    }
}

pub(crate) fn sweep(root: &Path, policy: &SecretPolicy) -> Result<()> {
    let plugins = root.join("plugins");
    if !plugins.exists() {
        return Ok(());
    }
    crate::platform::data_dir::ensure_private_root(&plugins)?;
    let readers = ProjectionReaders::new(root.join("eliot.db"));
    let Ok(entries) = fs::read_dir(&plugins) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(owner) = name.strip_prefix("temp-") else {
            continue;
        };
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.file_type().is_dir()
            || metadata
                .modified()
                .ok()
                .is_none_or(|m| m.elapsed().unwrap_or_default() < RETENTION)
        {
            continue;
        }
        if !matches!(
            readers.read(|store| store.runtime_temp_unused(owner)),
            Ok(true)
        ) {
            continue;
        }
        if let Err(error) = crate::platform::script_file::cleanup::remove_dir_all(&plugins, &path) {
            crate::logging::record(
                policy,
                "daemon.runtime_temp_cleanup_failed",
                &[("runtime_temp", &name)],
                Some(&Error::new(
                    ErrorCode::PlatformIo,
                    format!("remove old Runtime temp directory: {error}"),
                )),
            );
        }
    }
    Ok(())
}

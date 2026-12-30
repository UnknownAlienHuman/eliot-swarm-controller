//! Private Runtime scratch space and age-based cleanup.
#[cfg(windows)]
use crate::platform::data_dir::ensure_private_data_dir;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::peer::journal::Binding;
use eliot_store::ProjectionReaders;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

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
    sweep_files(root, policy, legacy_update_file);
    let plugins = root.join("plugins");
    if !plugins.exists() {
        return Ok(());
    }
    crate::platform::data_dir::ensure_private_root(&plugins)?;
    let interrupted = plugins.join("interrupted");
    if interrupted.exists() && crate::platform::data_dir::ensure_private_root(&interrupted).is_ok()
    {
        sweep_files(&interrupted, policy, |name| journal_base(name).is_some());
    }
    let readers = ProjectionReaders::new(root.join("eliot.db"));
    let Ok(entries) = fs::read_dir(&plugins) else {
        return Ok(());
    };
    let mut journals = BTreeMap::<PathBuf, Vec<PathBuf>>::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(base) = journal_base(name) {
            let parts = journals.entry(plugins.join(base)).or_default();
            if name != base {
                parts.push(path);
            }
            continue;
        }
        let old = expired(&path, fs::Metadata::is_dir);
        let unused = if let Some(owner) = name.strip_prefix("temp-") {
            if !old {
                continue;
            }
            readers.read(|s| s.runtime_temp_unused(owner))
        } else if let Some((owner, tail)) = name.split_once("-g")
            && let Some((generation, suffix)) = tail.split_once('-')
            && let Ok(generation) = generation.parse::<i64>()
        {
            if suffix != "agy" {
                // Other plugins may keep files here. Retire only Claude's launch file.
                let rules = path.join("owner-rules.md");
                if old
                    && eliot_core::parse_mutation_id(suffix).is_ok()
                    && rules.is_file()
                    && matches!(
                        readers.read(|s| s.runtime_generation_unused(owner, generation)),
                        Ok(true)
                    )
                {
                    if let Err(error) = fs::remove_file(rules) {
                        log_failure(policy, &path, error);
                    }
                    let _ = fs::remove_dir(path);
                }
                continue;
            }
            readers.read(|s| s.runtime_session_unused(owner, generation, old))
        } else {
            continue;
        };
        if matches!(unused, Ok(true))
            && let Err(error) =
                crate::platform::script_file::cleanup::remove_dir_all(&plugins, &path)
        {
            log_failure(policy, &path, error);
        }
    }
    // Keep the binding until every segment has aged out and been removed.
    for (base, parts) in journals {
        if !parts
            .iter()
            .chain([&base])
            .all(|p| expired(p, fs::Metadata::is_file))
        {
            continue;
        }
        let Ok(mut file) = fs::File::open(&base) else {
            continue;
        };
        let Ok(binding) = Binding::read(&mut file) else {
            continue;
        };
        drop(file);
        if binding.path(&plugins).is_ok_and(|p| p == base)
            && matches!(
                readers.read(|s| s.runtime_journal_unused(&binding.scope)),
                Ok(true)
            )
        {
            for path in parts.iter().chain([&base]) {
                if let Err(error) = fs::remove_file(path) {
                    log_failure(policy, path, error);
                    break;
                }
            }
        }
    }
    Ok(())
}

fn journal_base(name: &str) -> Option<&str> {
    let base = match name.rsplit_once('.')? {
        (base, n) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => base,
        _ => name,
    };
    (base.starts_with("runtime-") && base.ends_with(".journal")).then_some(base)
}

fn legacy_update_file(name: &str) -> bool {
    let id = if let Some(tail) = name.strip_prefix(".eliot.db.update-") {
        tail.split_once(".tmp").and_then(|(id, suffix)| {
            matches!(suffix, "" | "-wal" | "-shm" | "-journal").then_some(id)
        })
    } else {
        name.strip_prefix("control-backup-")
            .or_else(|| name.strip_prefix("config.toml.update-"))
            .and_then(|tail| tail.strip_suffix(".json"))
    };
    id.is_some_and(|id| eliot_core::parse_mutation_id(id).is_ok())
}

fn expired(path: &Path, kind: fn(&fs::Metadata) -> bool) -> bool {
    path.symlink_metadata().is_ok_and(|m| {
        kind(&m)
            && !crate::platform::is_reparse_point(&m)
            && m.modified()
                .is_ok_and(|t| t.elapsed().unwrap_or_default() >= RETENTION)
    })
}

fn sweep_files(dir: &Path, policy: &SecretPolicy, matches: impl Fn(&str) -> bool) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if entry.file_name().to_str().is_some_and(&matches)
            && expired(&path, fs::Metadata::is_file)
            && let Err(error) = fs::remove_file(&path)
        {
            log_failure(policy, &path, error);
        }
    }
}

fn log_failure(policy: &SecretPolicy, path: &Path, error: std::io::Error) {
    crate::logging::record(
        policy,
        "daemon.runtime_temp_cleanup_failed",
        &[(
            "file",
            &path.file_name().unwrap_or_default().to_string_lossy(),
        )],
        Some(&Error::new(
            ErrorCode::PlatformIo,
            format!("remove expired file or directory: {error}"),
        )),
    );
}

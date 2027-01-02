//! Private scratch and journals belong to one Runtime generation.
use crate::platform::data_dir::ensure_private_root;
use crate::router::PluginHost;
use eliot_core::{Error, ErrorCode, ExecutionScope, Result, SecretPolicy};
use eliot_plugin::peer::journal::Binding;
use eliot_store::{ProjectionReaders, Store};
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
        let path = root.join("plugins").join(format!("temp-{owner}"));
        ensure_private_root(&path)?;
        Ok(Some(eliot_core::display_path(&path.to_string_lossy())))
    }
}

pub(crate) fn sweep(
    root: &Path,
    policy: &SecretPolicy,
    host: &PluginHost,
    readers: &ProjectionReaders,
) -> Result<()> {
    sweep_update_files(root, policy);
    let plugins = root.join("plugins");
    let mut journals = BTreeMap::<PathBuf, Vec<PathBuf>>::new();
    let interrupted = plugins.join("interrupted");
    for dir in [&plugins, &interrupted] {
        if !dir.exists() {
            continue;
        }
        ensure_private_root(dir)?;
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let path = entry.path();
            if let Some(base) = journal_base(name) {
                let parts = journals.entry(dir.join(base)).or_default();
                if name != base {
                    parts.push(path);
                }
            } else if dir == &plugins
                && entry.file_type().is_ok_and(|t| t.is_dir())
                && matches!(
                    readers.read(|store| unused_directory(store, name)),
                    Ok(true)
                )
                && let Err(error) =
                    crate::platform::script_file::cleanup::remove_dir_all(dir, &path)
            {
                log_failure(policy, &path, error);
            }
        }
    }
    for (base, parts) in journals {
        let Ok(mut file) = fs::File::open(&base) else {
            continue;
        };
        let Ok(binding) = Binding::read(&mut file) else {
            continue;
        };
        drop(file);
        if binding.path(&plugins)?.file_name() != base.file_name() {
            continue;
        }
        let unused = readers.read(|store| match &binding.scope {
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => Ok(store.runtime_generation_unused(agent_id, *generation)?
                && store
                    .generation_start_command(agent_id, *generation)?
                    .is_some_and(|start| start.id == binding.start_op_id)),
            ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            } => store.task_runtime_unused(Some(task_id), Some(*r#gen), attempt_id, false),
        })?;
        if !unused {
            continue;
        }
        match tokio::runtime::Handle::current()
            .block_on(host.drain_finished_journal(base.clone(), &binding))
        {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                crate::logging::record(policy, "daemon.journal_replay_failed", &[], Some(&error));
                continue;
            }
        }
        // Keep the binding until the last busy segment has gone.
        for path in parts.iter().chain([&base]) {
            if let Err(error) = fs::remove_file(path) {
                log_failure(policy, path, error);
                break;
            }
        }
    }
    let _ = fs::remove_dir(interrupted);
    Ok(())
}

fn unused_directory(store: &Store, name: &str) -> Result<bool> {
    if let Some(owner) = name.strip_prefix("temp-") {
        if let Some(attempt) = owner.strip_prefix("task-") {
            return store.task_runtime_unused(None, None, attempt, false);
        }
        if let Some((id, generation)) = owner.split_once('-')
            && let Ok(generation) = generation.parse::<i64>()
            && format!("{id}-{generation}") == owner
        {
            return store.runtime_generation_unused(id, generation);
        }
        return Ok(false);
    }
    let Some((owner, tail)) = name.rsplit_once("-g") else {
        return Ok(false);
    };
    let Some((number, suffix)) = tail.split_once('-') else {
        return Ok(false);
    };
    let Ok(generation) = number.parse::<i64>() else {
        return Ok(false);
    };
    if generation.to_string() != number {
        return Ok(false);
    }
    if suffix == "agy" {
        return store.runtime_session_unused(owner, generation);
    }
    if eliot_core::parse_mutation_id(suffix.strip_suffix("-hooks").unwrap_or(suffix)).is_err() {
        return Ok(false);
    }
    if let Some((task, attempt)) = owner.strip_prefix("task-").and_then(|s| s.rsplit_once('-')) {
        return store.task_runtime_unused(Some(task), Some(generation), attempt, false);
    }
    store.runtime_generation_unused(owner, generation)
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

fn expired(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|m| {
        m.is_file()
            && !crate::platform::is_reparse_point(&m)
            && m.modified()
                .is_ok_and(|t| t.elapsed().unwrap_or_default() >= RETENTION)
    })
}

fn sweep_update_files(dir: &Path, policy: &SecretPolicy) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if entry.file_name().to_str().is_some_and(legacy_update_file)
            && expired(&path)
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
            format!("remove unused file or directory: {error}"),
        )),
    );
}

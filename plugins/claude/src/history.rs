//! Claude's native transcript inventory and cleanup.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::{
    protocol::NativeDeleteParams,
    session::decode,
    turn_readback::{find_exact_history, is_native_uuid},
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

// Keep the existing native scope without exposing the config path.
pub(crate) fn claude_scope(config_dir: Option<&str>) -> String {
    match config_dir.filter(|dir| !dir.trim().is_empty()) {
        Some(dir) => {
            let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| PathBuf::from(dir));
            let mut canonical = canonical.to_string_lossy().into_owned();
            if cfg!(windows) {
                canonical = canonical.to_lowercase();
            }
            let hash = eliot_core::fnv1a64(&canonical);
            format!("claude-config:{hash:016x}")
        }
        None => "claude-config:default".to_owned(),
    }
}

pub(crate) fn discover(raw: &Value) -> Result<Value> {
    use eliot_core::api::DiscoverSubject;
    use std::io::{BufRead, BufReader, Read};
    let query: eliot_plugin::DiscoverParams = decode(raw, "Invalid Claude discovery")?;
    if query.archived {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Claude does not list archived sessions",
        ));
    }
    let files = crate::settings::load()?.files;
    let env = &query.target_environment;
    let scope = claude_scope(env[&files.config_dir_env].as_str());
    let mut inventory = Vec::new();
    let mut open = std::collections::HashSet::new();
    let entries = |path: PathBuf| std::fs::read_dir(path).into_iter().flatten().flatten();
    for root in transcript_roots(env, &scope).unwrap_or_default() {
        for entry in entries(root.join("sessions")) {
            if let Some(pid) = entry
                .path()
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse().ok())
                && eliot_plugin::native_transport::process_birth_identity(pid).is_ok()
                && let Ok(bytes) = std::fs::read(entry.path())
                && let Ok(record) = serde_json::from_slice::<Value>(&bytes)
                && let Some(id) = record["sessionId"].as_str()
            {
                open.insert(id.to_owned());
            }
        }
        for project in entries(root.join(&files.projects_dir)) {
            for entry in entries(project.path()) {
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == "jsonl")
                    && let Some(id) = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .filter(|id| is_native_uuid(id))
                    && let Ok(modified) = entry.metadata().and_then(|m| m.modified())
                {
                    inventory.push((modified, id.to_owned(), path));
                }
            }
        }
    }
    inventory.sort_unstable_by(|a, b| b.cmp(a));
    // A resumed session can have transcripts in more than one project directory.
    let mut seen = std::collections::HashSet::new();
    inventory.retain(|(_, id, _)| seen.insert(id.clone()));
    let start = query
        .cursor
        .as_deref()
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| Error::invalid_field("cursor", "a transcript offset"))?;
    let next = start.saturating_add(query.limit);
    let cursor = (next < inventory.len()).then(|| next.to_string());
    let subjects = inventory
        .into_iter()
        .skip(start)
        .take(query.limit)
        .filter_map(|(modified, id, path)| {
            let file = std::fs::File::open(path).ok()?;
            for line in BufReader::new(file.take(1 << 20))
                .lines()
                .map_while(std::result::Result::ok)
            {
                let Ok(record) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if record["type"] == "user" && record["sessionId"] == id {
                    let content = &record["message"]["content"];
                    let title = content.as_str().or_else(|| content[0]["text"].as_str());
                    return Some(DiscoverSubject {
                        state: if open.contains(&id) {
                            "active"
                        } else {
                            "unknown"
                        }
                        .into(),
                        native_ref: id,
                        workspace: record["cwd"].as_str().map(str::to_owned),
                        title: title.map(|text| eliot_core::bound_chars(text, 256)),
                        updated_at: modified
                            .duration_since(std::time::UNIX_EPOCH)
                            .ok()
                            .map(|d| d.as_millis() as i64),
                        ..Default::default()
                    });
                }
            }
            None
        })
        .collect::<Vec<_>>();
    Ok(
        json!({"harness":"claude","native_scope":scope,"subjects":subjects,"next_cursor":cursor,
        "coverage":{"kind":"transcripts","complete":cursor.is_none()}}),
    )
}

pub(crate) async fn delete(raw: &Value) -> Result<Value> {
    let params: NativeDeleteParams = decode(raw, "Invalid Claude delete binding")?;
    tokio::task::spawn_blocking(move || {
        delete_transcript(&params)?;
        Ok(json!({"deleted": true}))
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Unavailable, "Claude delete reader stopped"))?
}

fn delete_transcript(params: &NativeDeleteParams) -> Result<()> {
    if params.profile["harness"] != "claude" || !is_native_uuid(&params.native_ref) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Claude delete needs a UUID session reference",
        ));
    }
    let environment = params.target_environment.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Claude delete needs its target environment",
        )
    })?;
    let scope = params.native_scope.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Claude delete needs the retained native scope",
        )
    })?;
    let roots = transcript_roots(environment, scope).ok_or_else(|| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "Claude delete scope differs from the retained native scope",
        )
    })?;
    let settings = crate::settings::load()?;
    let deadline = Instant::now() + Duration::from_secs(settings.files.history_timeout_secs);
    let Some(path) = resolve_transcript(&settings, &roots, &params.native_ref, deadline)? else {
        return Ok(());
    };
    if !roots
        .iter()
        .any(|root| path.starts_with(root.join(&settings.files.projects_dir)))
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "Claude delete resolved outside the retained projects root",
        ));
    }
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::NativeDeleteFailed,
                "Claude transcript delete did not confirm the session",
            ));
        }
    }
    Ok(())
}

fn transcript_roots(environment: &Value, scope: &str) -> Option<Vec<PathBuf>> {
    let settings = crate::settings::load_or_defaults();
    let get_env = |key: &str| environment[key].as_str().filter(|s| !s.is_empty());
    let config = get_env(&settings.files.config_dir_env);
    if claude_scope(config) != scope {
        return None;
    }
    let roots = if let Some(config) = config {
        vec![PathBuf::from(config)]
    } else {
        [
            settings.files.home_env_unix.as_str(),
            settings.files.home_env_windows.as_str(),
        ]
        .into_iter()
        .filter_map(get_env)
        .map(|home| PathBuf::from(home).join(&settings.files.home_dir))
        .collect()
    };
    Some(
        roots
            .into_iter()
            .filter(|root| root.is_absolute())
            .filter_map(|root| root.canonicalize().ok())
            .collect(),
    )
}

fn resolve_transcript(
    settings: &crate::settings::ClaudeSettings,
    roots: &[PathBuf],
    native_ref: &str,
    deadline: Instant,
) -> Result<Option<PathBuf>> {
    let filename = format!("{native_ref}.jsonl");
    find_exact_history(
        roots
            .iter()
            .map(|root| root.join(&settings.files.projects_dir)),
        1,
        |name| name == filename,
        deadline,
    )
}

//! Claude's native transcript cleanup.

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

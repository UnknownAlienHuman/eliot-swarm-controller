//! Read exact terminal evidence from retained Codex history.

use eliot_core::ErrorCode;
use eliot_core::{Error, NativeStoreBinding, Result, api::TurnResolveStatus};
use eliot_plugin::{
    protocol::NativeTurnEvidenceRequest,
    turn_readback::{find_exact_history, is_native_uuid, read_history_records},
};
use serde_json::{Value, json};
use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::time::Instant as TokioInstant;

use crate::native::{NativeClient, NativeLaunch};
use crate::{discovery, host};

pub(crate) async fn read(raw: &Value) -> Result<Value> {
    let request: NativeTurnEvidenceRequest = serde_json::from_value(raw.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Invalid Codex history binding"))?;
    tokio::task::spawn_blocking(move || {
        let outcome = terminal(&request)?;
        Ok(
            json!({"native_scope":request.native_scope,"native_ref":request.native_ref,
            "turn_id":request.turn_id,"outcome":outcome}),
        )
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Unavailable, "Codex history reader stopped"))?
}

/// A cold reader can report an exact interrupted turn even when the original
/// process exited before writing a terminal rollout record.
pub(crate) async fn task_read(
    request: NativeTurnEvidenceRequest,
    launch: NativeLaunch,
    metadata_secrets: Vec<String>,
    diagnostic_secrets: Vec<String>,
) -> Result<Value> {
    let profile = request.profile.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "Codex Task history profile is invalid",
        )
    })?;
    if profile.get("harness").and_then(Value::as_str) != Some("codex") {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Codex Task history requires a Codex profile",
        ));
    }
    let binding = selected_store(&request)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "Codex Task history scope does not match an available native store",
        )
    })?;
    if !is_native_uuid(&request.native_ref) || !is_native_uuid(&request.turn_id) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Codex Task history binding is not a native UUID",
        ));
    }

    let mut launch = discovery::pinned_launch_for_binding(&launch, &binding)?;
    // A cold evidence reader needs only the pinned store selectors. Do not
    // carry Task credentials, provider keys, or route credentials into it.
    launch.environment.retain(|(name, _)| {
        name.to_string_lossy().eq_ignore_ascii_case("CODEX_HOME")
            || name
                .to_string_lossy()
                .eq_ignore_ascii_case("CODEX_SQLITE_HOME")
    });
    prepend_history_overrides(&mut launch.args);

    let deadline = TokioInstant::now() + Duration::from_secs(30);
    let (mut native, drainer, _) = discovery::start_initialized_reader(
        launch,
        &metadata_secrets,
        &diagnostic_secrets,
        deadline,
    )
    .await?;
    let result = read_task_turn(&native.client(), &request).await;
    let cleanup = discovery::finish_reader(&mut native, Some(drainer)).await;
    let (outcome, matched_turn_id) = result?;
    cleanup?;
    let mut envelope = json!({
        "native_scope": request.native_scope,
        "native_ref": request.native_ref,
        "turn_id": request.turn_id,
        "outcome": outcome,
    });
    if let Some(detector_op_id) = request.detector_op_id {
        envelope["detector_op_id"] = json!(detector_op_id);
        envelope["matched_turn_id"] = json!(matched_turn_id);
    }
    Ok(envelope)
}

fn prepend_history_overrides(args: &mut Vec<OsString>) {
    let Some(position) = args.iter().position(|arg| arg == OsStr::new("app-server")) else {
        return;
    };
    let overrides = [
        "features.plugins=false",
        "features.remote_plugin=false",
        "features.apps=false",
    ];
    let mut result = Vec::with_capacity(args.len() + overrides.len() * 2);
    result.extend(args[..position].iter().cloned());
    for value in overrides {
        result.push(OsString::from("-c"));
        result.push(OsString::from(value));
    }
    result.extend(args[position..].iter().cloned());
    *args = result;
}

async fn read_task_turn(
    client: &NativeClient,
    request: &NativeTurnEvidenceRequest,
) -> Result<(Option<TurnResolveStatus>, Option<String>)> {
    let thread = host::read_owned_thread(client, &request.native_ref).await?;
    if thread.pointer("/status/type").and_then(Value::as_str) != Some("notLoaded") {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex Task history thread/read did not return notLoaded",
        ));
    }
    if let Some(operation_id) = request.detector_op_id.as_deref() {
        if operation_id.trim().is_empty() || operation_id.contains('\0') {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex Task detector operation ID is invalid",
            ));
        }
        let matched = host::find_task_detector_turn(
            client,
            &request.native_ref,
            operation_id,
            &request.turn_id,
        )
        .await?;
        return Ok((None, matched));
    }
    let Some(turn) = host::find_owned_turn(
        client,
        &request.native_ref,
        &request.turn_id,
        TokioInstant::now() + Duration::from_secs(30),
    )
    .await?
    else {
        return Ok((None, None));
    };
    match turn.get("status").and_then(Value::as_str) {
        Some("completed") => Ok((Some(TurnResolveStatus::Completed), None)),
        Some("failed") => Ok((Some(TurnResolveStatus::Failed), None)),
        Some("interrupted") => Ok((Some(TurnResolveStatus::Interrupted), None)),
        Some("inProgress") | None => Ok((None, None)),
        Some(_) => Err(Error::new(
            ErrorCode::NativeReadback,
            "Codex Task history turn has an unknown status",
        )),
    }
}

fn selected_store(r: &NativeTurnEvidenceRequest) -> Result<Option<NativeStoreBinding>> {
    let get_env = |key: &str| r.target_environment[key].as_str().filter(|s| !s.is_empty());
    let binding = r
        .profile
        .get("native_store_binding")
        .map(|value| serde_json::from_value::<NativeStoreBinding>(value.clone()))
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Invalid retained Codex store binding",
            )
        })?;
    let home_paths = if let Some(binding) = &binding {
        if binding.native_scope != r.native_scope {
            return Ok(None);
        }
        vec![PathBuf::from(&binding.home)]
    } else if let Some(home) = get_env("CODEX_HOME") {
        vec![PathBuf::from(home)]
    } else {
        ["USERPROFILE", "HOME"]
            .into_iter()
            .filter_map(get_env)
            .map(|home| PathBuf::from(home).join(".codex"))
            .collect()
    };
    let mut selected = Vec::new();
    for path in home_paths {
        if !path.is_absolute() {
            continue;
        }
        let Ok(home) = path.canonicalize() else {
            continue;
        };
        let root = binding
            .as_ref()
            .map(|b| b.root.as_str())
            .or_else(|| get_env("CODEX_SQLITE_HOME"));
        let root = match root {
            Some(path) if PathBuf::from(path).is_absolute() => {
                match PathBuf::from(path).canonicalize() {
                    Ok(root) => root,
                    Err(_) => continue,
                }
            }
            Some(_) => continue,
            None => home.clone(),
        };
        let (Some(home_text), Some(root_text)) = (home.to_str(), root.to_str()) else {
            continue;
        };
        let native_scope = discovery::store_scope(home_text, &home, &root)?;
        if native_scope == r.native_scope {
            let binding = NativeStoreBinding {
                home: home_text.to_owned(),
                root: root_text.to_owned(),
                native_scope,
            };
            if !selected.contains(&binding) {
                selected.push(binding);
            }
        }
    }
    Ok(if selected.len() == 1 {
        selected.pop()
    } else {
        None
    })
}

fn terminal(r: &NativeTurnEvidenceRequest) -> Result<Option<TurnResolveStatus>> {
    if r.profile["harness"] != "codex"
        || !is_native_uuid(&r.native_ref)
        || !is_native_uuid(&r.turn_id)
    {
        return Ok(None);
    }
    let Some(store) = selected_store(r)? else {
        return Ok(None);
    };
    read_rollout_terminal(
        Path::new(&store.home),
        &r.native_ref,
        &r.turn_id,
        Instant::now() + Duration::from_secs(5),
    )
}

pub(crate) fn read_rollout_terminal(
    home: &Path,
    native_ref: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<Option<TurnResolveStatus>> {
    use TurnResolveStatus::{Completed, Failed, Interrupted};
    if !is_native_uuid(native_ref) || !is_native_uuid(turn_id) {
        return Ok(None);
    }
    let suffix = format!("-{native_ref}.jsonl");
    let Some(path) = find_exact_history(
        [home.join("sessions"), home.join("archived_sessions")],
        4,
        |name| name.starts_with("rollout-") && name.ends_with(&suffix),
        deadline,
    )?
    else {
        return Ok(None);
    };
    let Some(root) = path
        .strip_prefix(home)
        .ok()
        .and_then(|p| p.components().next())
        .map(|c| home.join(c.as_os_str()))
    else {
        return Ok(None);
    };
    let mut header = false;
    let mut result = None;
    read_history_records(&path, &root, deadline, turn_id.as_bytes(), |record| {
        let kind = record["type"].as_str();
        let p = &record["payload"];
        if !header {
            if kind != Some("session_meta") || p["id"].as_str() != Some(native_ref) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex rollout header does not bind the requested session",
                ));
            }
            header = true;
            return Ok(());
        }
        if kind != Some("event_msg") || p["turn_id"].as_str() != Some(turn_id) {
            return Ok(());
        }
        let status = match p["type"].as_str() {
            Some("task_complete" | "turn_complete") => match p.get("error") {
                None | Some(Value::Null) => Completed,
                Some(Value::Object(e)) if e.get("message").and_then(Value::as_str).is_some() => {
                    Failed
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Invalid exact Codex terminal",
                    ));
                }
            },
            Some("task_aborted" | "turn_aborted") => match p["reason"].as_str() {
                Some(reason) if crate::native::types::known_turn_abort_reason(reason) => {
                    Interrupted
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Unrecognized exact Codex abort",
                    ));
                }
            },
            _ => return Ok(()),
        };
        if result
            .replace(status)
            .is_some_and(|before| before != status)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Conflicting Codex terminals for one turn",
            ));
        }
        Ok(())
    })?;
    Ok(result)
}

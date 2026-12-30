//! The daemon's calls to the Owner's local-model program (the extension
//! named by `[daemon.local] extension`, `local` by default).
//!
//! The daemon knows only the program's four commands — `models`,
//! `up --model ID`, `unload --model ID`, `down` — and passes its JSON
//! answers through. Which server the program drives, where it lives and
//! how it loads a model are the program's own business; another server
//! is another program with the same commands. The extension's process
//! profile (executable, arguments, environment) is the accepted
//! extension configuration, exactly as the foreground launcher reads it.

use crate::config::local_config;
use crate::rpc_latency::StoreHandle;
use eliot_core::api::ProcessProfile;
use eliot_core::{Error, ErrorCode, Result};
use serde_json::Value;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// This daemon loaded a model through the program, so its exit owes the
/// program a `down`. The program itself only ever stops a server whose
/// PID it recorded, so a server somebody else started is never stopped.
static USED: AtomicBool = AtomicBool::new(false);
/// Two Agents that start together must not start two servers.
static UP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn profile(store: &StoreHandle) -> Result<ProcessProfile> {
    let name = local_config().extension;
    let accepted = store.read(|snapshot| snapshot.extension_config())?;
    let mut definition = accepted.definition;
    let profile_id = definition.extensions.remove(&name).ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            format!("local model extension {name} is not in the accepted configuration"),
        )
    })?;
    let profile = definition
        .process_profiles
        .remove(&profile_id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "accepted extension process profile is missing",
            )
        })?;
    profile.validate_foreground()?;
    Ok(profile)
}

/// Run the program once and read its one JSON answer. A failure answer
/// (`{"error": ...}`) becomes the error itself, in the program's words:
/// that line is what the person sees.
#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "The daemon runs the Owner's configured local-model program and reads its answer."
)]
async fn run(store: &StoreHandle, args: &[&str], wait: Duration) -> Result<Value> {
    let profile = profile(store)?;
    let mut command = tokio::process::Command::new(&profile.executable);
    // Windows programs need SystemRoot and a profile may not pass it, so
    // the daemon supplies its own — the foreground extension launcher
    // does the same. Without it the server never answers.
    #[cfg(windows)]
    let system_root = std::env::var_os("SystemRoot").map(|value| ("SystemRoot".to_owned(), value));
    #[cfg(not(windows))]
    let system_root: Option<(String, std::ffi::OsString)> = None;
    command
        .args(
            profile
                .args
                .iter()
                .map(String::as_str)
                .chain(args.iter().copied()),
        )
        .env_clear()
        .envs(
            profile
                .pass_env
                .iter()
                .filter_map(|name| std::env::var_os(name).map(|value| (name.clone(), value)))
                .chain(system_root),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(cwd) = &profile.cwd {
        command.current_dir(Path::new(cwd));
    }
    let output = tokio::time::timeout(wait, command.output())
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                format!(
                    "the local model program did not answer in {} seconds",
                    wait.as_secs()
                ),
            )
        })?
        .map_err(|error| {
            Error::new(
                ErrorCode::Unavailable,
                format!("the local model program could not start: {error}"),
            )
        })?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let last = stdout.lines().rev().find(|line| !line.trim().is_empty());
    if let Some(line) = last
        && let Ok(answer) = serde_json::from_str::<Value>(line)
    {
        if let Some(error) = answer["error"].as_str() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("local model: {error}"),
            ));
        }
        if output.status.success() {
            return Ok(answer);
        }
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let tail = stderr
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .or(last)
        .unwrap_or("no answer");
    Err(Error::new(
        ErrorCode::Unavailable,
        format!("local model: {tail}"),
    ))
}

/// `models`: what the program has and in which state.
pub(crate) async fn models(store: &StoreHandle) -> Result<Value> {
    run(
        store,
        &["models"],
        Duration::from_secs(local_config().call_wait_secs),
    )
    .await
}

/// `up --model ID`: start the server if needed and load the model, waiting
/// until it is loaded. An already loaded model answers at once.
pub(crate) async fn up(store: &StoreHandle, model: &str) -> Result<Value> {
    let _one = UP.lock().await;
    // Before the call: an interrupted load leaves a server behind too.
    USED.store(true, Ordering::SeqCst);
    run(
        store,
        &["up", "--model", model],
        Duration::from_secs(local_config().up_wait_secs),
    )
    .await
}

/// `up` for an Agent that starts. Without the extension the person runs the
/// endpoint, and the Agent starts as it is.
pub(crate) async fn up_for_agent(store: &StoreHandle, snapshot: &Value) -> Result<()> {
    let Some(model) = model_for_profile(snapshot) else {
        return Ok(());
    };
    match profile(store) {
        Err(error) if error.code == ErrorCode::NotFound => Ok(()),
        _ => up(store, &model).await.map(drop),
    }
}

/// `unload --model ID`: unload the model; the server keeps running.
pub(crate) async fn unload(store: &StoreHandle, model: &str) -> Result<Value> {
    run(
        store,
        &["unload", "--model", model],
        Duration::from_secs(local_config().call_wait_secs),
    )
    .await
}

/// `down`: stop the server the program started.
pub(crate) async fn down(store: &StoreHandle) -> Result<Value> {
    let answer = run(
        store,
        &["down"],
        Duration::from_secs(local_config().call_wait_secs),
    )
    .await?;
    USED.store(false, Ordering::SeqCst);
    Ok(answer)
}

/// Daemon exit: when this daemon loaded a model, give the server back.
/// A failure here never blocks the exit; the program's recorded PID lets
/// the next `up` or `down` settle it.
pub(crate) async fn down_on_exit(store: &StoreHandle) {
    if USED.swap(false, Ordering::SeqCst) {
        let _ = run(
            store,
            &["down"],
            Duration::from_secs(local_config().call_wait_secs),
        )
        .await;
    }
}

/// The local model id a frozen profile snapshot will talk to, when the
/// profile carries a `local_provider`: the profile model string is
/// `<provider>/<model id>`, and the id must be one the provider declares.
fn model_for_profile(snapshot: &Value) -> Option<String> {
    let provider = snapshot.get("local_provider")?;
    let provider_id = provider["id"].as_str()?;
    let model = snapshot["model"].as_str()?;
    let id = model.strip_prefix(provider_id)?.strip_prefix('/')?;
    provider["models"]
        .as_array()?
        .iter()
        .any(|entry| entry["id"].as_str() == Some(id))
        .then(|| id.to_owned())
}

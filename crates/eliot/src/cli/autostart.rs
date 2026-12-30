//! Per-user daemon startup registration for supported operating systems.
use super::support::Failure;
use std::path::Path;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(windows)]
pub(super) mod windows;
#[cfg(any(windows, target_os = "linux"))]
use eliot_daemon::{
    DataDir,
    crash::{LaunchFailure, RestartManager},
    operator::{binary_sha256, lock_transition},
};
#[cfg(windows)]
use windows as platform;

#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) async fn install(_: &Path, _: bool, _: bool) -> Result<u8, Failure> {
    Err(Failure::new(
        2,
        "daemon autostart is supported on Windows and Linux",
    ))
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) use install as uninstall;

#[cfg(any(windows, target_os = "linux"))]
pub(crate) async fn install(root: &Path, json: bool, dry_run: bool) -> Result<u8, Failure> {
    if dry_run {
        return platform::install(root, json, true).await;
    }
    DataDir::open(root).map_err(Failure::for_read)?;
    let _transition = lock_transition(root).map_err(Failure::for_read)?;
    platform::install(root, json, false).await
}

#[cfg(any(windows, target_os = "linux"))]
fn running_image_hash(root: &Path) -> Option<(u32, String)> {
    let info = eliot_client::data_dir::daemon_info(root).ok()??;
    if !eliot_client::daemon_alive(&info).unwrap_or(false) {
        return None;
    }
    let binary = eliot_daemon::operator::running_binary(&info).ok()?;
    let sha = binary_sha256(&binary).ok()?;
    Some((info.pid, sha))
}

#[cfg(any(windows, target_os = "linux"))]
fn select_installed_image(root: &Path) -> Result<bool, Failure> {
    let binary = std::env::current_exe().map_err(|e| io_failure("locate supervisor", e))?;
    let hash = binary_sha256(&binary).map_err(Failure::for_read)?;
    let data = DataDir::open_existing(root).map_err(Failure::for_mutation)?;
    // Skip the write only when the selected release is already running.
    // A fresh id would restart the running daemon for nothing and race
    // the next update. Any other case writes a new selection exactly as
    // before, which also releases a Release hold on the repaired image.
    if let Ok(image) = data.supervisor_image()
        && image.sha256 == hash
        && running_image_hash(root).is_some_and(|(_, sha)| sha == hash)
    {
        return Ok(false);
    }
    data.select_supervisor_image(&binary, &hash, None)
        .map_err(Failure::for_mutation)?;
    Ok(true)
}

#[cfg(any(windows, target_os = "linux"))]
fn selection_effect_note(root: &Path, changed: bool) -> String {
    let hash = std::env::current_exe()
        .ok()
        .and_then(|binary| binary_sha256(&binary).ok())
        .unwrap_or_default();
    let short: String = hash.chars().take(12).collect();
    if short.is_empty() {
        return "selection recorded; the supervisor starts it on the next launch".to_owned();
    }
    let word = if changed { "newly" } else { "already" };
    match running_image_hash(root) {
        Some((pid, sha)) if sha == hash => {
            if changed {
                format!(
                    "release {short} is already running (pid {pid}); selection updated to match it"
                )
            } else {
                format!(
                    "release {short} is already selected and running (pid {pid}); nothing changes"
                )
            }
        }
        Some((pid, _)) => {
            format!(
                "release {short} {word} selected; it starts when the running daemon (pid {pid}) exits"
            )
        }
        None => format!("release {short} {word} selected; the supervisor starts it"),
    }
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) async fn uninstall(root: &Path, json: bool, dry_run: bool) -> Result<u8, Failure> {
    if dry_run
        || !root
            .try_exists()
            .map_err(|e| io_failure("inspect daemon root", e))?
    {
        return platform::uninstall(root, json, dry_run).await;
    }
    let data = DataDir::open_existing(root).map_err(Failure::for_read)?;
    let _transition = lock_transition(root).map_err(Failure::for_read)?;
    let result = platform::uninstall(root, json, false).await?;
    data.remove_supervisor_image()
        .map_err(Failure::for_mutation)?;
    Ok(result)
}

#[cfg(any(windows, target_os = "linux"))]
use std::{
    fs,
    path::{Component, PathBuf},
};

#[cfg(target_os = "linux")]
const MAX_OUTPUT_BYTES: usize = 16 * 1024;

#[cfg(any(windows, target_os = "linux"))]
fn owner_stop_stamp(root: &Path) -> Result<Option<std::time::SystemTime>, Failure> {
    match fs::metadata(root.join(eliot_client::data_dir::OWNER_STOP_FILE)) {
        Ok(metadata) => metadata.modified().map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
    .map_err(|e| io_failure("inspect owner stop evidence", e))
}

#[cfg(any(windows, target_os = "linux"))]
pub(super) async fn run_scheduled_daemon(
    root: &Path,
    #[cfg(windows)] mut desktop: bool,
) -> Result<u8, Failure> {
    use std::time::Duration;
    use tokio::time::{Instant, sleep_until};

    if !eliot_client::client_is_owner(root).map_err(Failure::for_read)? {
        return Err(Failure::new(
            3,
            "daemon supervision requires the local Owner",
        ));
    }
    eliot_daemon::operator::repair_startup_data_root(root).map_err(Failure::for_read)?;
    let data = DataDir::open_existing(root).map_err(Failure::for_read)?;
    let Some(_owner) = data.try_supervisor_lock().map_err(Failure::for_read)? else {
        return Ok(0);
    };
    if !data.supervisor_installed().map_err(Failure::for_read)? {
        RestartManager::Release
            .report_once(root)
            .map_err(Failure::for_read)?;
        return Ok(0);
    }
    let before = owner_stop_stamp(root)?;
    let mut launched = data.supervisor_image().ok().map(|image| image.id);
    let mut delay = Duration::ZERO;
    let mut retry = Instant::now();
    let mut held = None;
    loop {
        if owner_stop_stamp(root)?.is_some_and(|stamp| Some(stamp) != before)
            || !data.supervisor_installed().map_err(Failure::for_read)?
        {
            return Ok(0);
        }
        let poll = || sleep_until(Instant::now() + Duration::from_millis(250));
        if let Some((cause, fact)) = held {
            if RestartManager::input(cause, root) == fact {
                poll().await;
                continue;
            }
            held = None;
        }
        // The updater keeps operator.lock through health and rollback. Only
        // a fresh handoff can start a child inside that transition.
        let transition = match lock_transition(root) {
            Ok(lock) => Some(lock),
            Err(error) if error.code == eliot_core::ErrorCode::OperatorBusy => None,
            Err(error) => return Err(Failure::for_read(error)),
        };
        let image = match data.supervisor_image() {
            Ok(image) => image,
            Err(_) if transition.is_none() => {
                poll().await;
                continue;
            }
            Err(_) => {
                RestartManager::Release
                    .report_once(root)
                    .map_err(Failure::for_read)?;
                held = Some((RestartManager::Release, RestartManager::Release.input(root)));
                continue;
            }
        };
        // While another holder owns the transition, only an open handoff
        // that holder wrote may start. Install never marks its selection;
        // both updater handoffs do, and the mark resolves on every read,
        // so a selection written before the transition never starts inside
        // it. A handoff still starts once per id: a launched handoff that
        // is down waits for the holder like any other launched selection.
        if transition.is_none() && !image.handoff {
            poll().await;
            continue;
        }
        if (transition.is_none() || Instant::now() < retry)
            && launched.as_ref().is_none_or(|id| id == &image.id)
        {
            drop(transition);
            poll().await;
            continue;
        }
        // A foreign daemon (including one already running at logon) keeps
        // sole custody. Stay here to observe its Stop, update or crash.
        let offline = match data.acquire_daemon_lock() {
            Ok(lock) => lock,
            Err(error) if error.code == eliot_core::ErrorCode::DaemonAlreadyRunning => {
                drop(transition);
                poll().await;
                continue;
            }
            Err(error) => return Err(Failure::for_read(error)),
        };
        #[cfg(not(windows))]
        let verified = binary_sha256(&image.binary).is_ok_and(|hash| hash == image.sha256);
        #[cfg(windows)]
        let pin = super::update::pin_update_release(&image.binary, &image.sha256);
        #[cfg(windows)]
        let verified = pin.is_ok();
        if !verified {
            RestartManager::Release
                .report_once(root)
                .map_err(Failure::for_read)?;
            held = Some((RestartManager::Release, RestartManager::Release.input(root)));
            continue;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The supervisor owns daemon starts."
        )]
        #[expect(
            clippy::disallowed_types,
            reason = "The supervisor waits for this foreground child."
        )]
        let mut command = tokio::process::Command::new(&image.binary);
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::{
                CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW,
            };
            command.creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB);
        }
        command
            .arg("--data-dir")
            .arg(root)
            .args(["daemon", "--foreground"])
            .current_dir(image.binary.parent().expect("validated image"))
            .env("ELIOT_SUPERVISOR_LAUNCH", &image.id)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        #[cfg(windows)]
        if image.handoff {
            let previous = eliot_client::daemon_info(root).map_err(Failure::for_read)?;
            desktop = previous.is_some_and(|old| old.desktop);
        }
        #[cfg(windows)]
        if desktop {
            command.arg("--desktop");
        }
        if let Some(attempt) = image.attempt {
            command.args(["--upgrade-attempt", &attempt]);
        }
        if owner_stop_stamp(root)?.is_some_and(|stamp| Some(stamp) != before) {
            return Ok(0);
        }
        if launched.as_ref() != Some(&image.id) {
            delay = Duration::ZERO;
        }
        launched = Some(image.id);
        drop(offline);
        let started = Instant::now();
        let child = command.spawn();
        drop(transition);
        #[cfg(windows)]
        drop(pin);
        let status = match child {
            Ok(mut child) => child.wait().await,
            Err(error) => Err(error),
        };
        let code = status.as_ref().ok().and_then(|s| s.code());
        if let Some(cause) = RestartManager::permanent(code) {
            let fact = cause.input(root);
            // A rollback can replace the failed selection before wait reports
            // the exit. Never put the new image on hold for its predecessor.
            if data
                .supervisor_image()
                .is_ok_and(|image| Some(&image.id) == launched.as_ref())
            {
                cause.report_once(root).map_err(Failure::for_read)?;
                held = Some((cause, fact));
            }
        } else if code == Some(RestartManager::RESTART.into()) {
            delay = Duration::ZERO;
        } else {
            let failure = match status {
                Err(error) => error.raw_os_error().map(LaunchFailure::Os),
                Ok(_) if cfg!(windows) => code.map(LaunchFailure::Exit),
                Ok(_) => None,
            };
            delay = RestartManager::next_delay(root, delay, started.elapsed(), failure);
        }
        retry = Instant::now() + delay;
    }
}

#[cfg(any(windows, target_os = "linux"))]
fn canonical_data_dir(
    data_dir: &Path,
    create: bool,
    allow_missing: bool,
    data_dir_failure: fn(eliot_core::Error) -> Failure,
) -> Result<PathBuf, Failure> {
    if create {
        let private_dir = eliot_daemon::DataDir::open(data_dir).map_err(data_dir_failure)?;
        return canonical_path(private_dir.path(), "data directory");
    }
    match fs::symlink_metadata(data_dir) {
        Ok(_) => {
            let private_dir =
                eliot_client::DataDir::open_existing(data_dir).map_err(data_dir_failure)?;
            canonical_path(private_dir.path(), "data directory")
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && allow_missing => {
            canonical_missing_path(data_dir, "data directory")
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Err(Failure::new(
            1,
            "cannot plan daemon autostart because the data directory does not exist",
        )),
        Err(error) => Err(io_failure("inspect the private data directory", error)),
    }
}

#[cfg(any(windows, target_os = "linux"))]
fn canonical_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
    let canonical = fs::canonicalize(path)
        .map_err(|error| io_failure(&format!("canonicalize {label}"), error))?;
    platform::validate_path(&canonical, label)
}

#[cfg(any(windows, target_os = "linux"))]
pub(super) fn canonical_missing_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
    let mut ancestor = if path.is_absolute() {
        path.to_path_buf()
    } else {
        #[cfg(windows)]
        return Err(Failure::new(2, "data directory must be an absolute path"));
        #[cfg(target_os = "linux")]
        std::env::current_dir()
            .map_err(|error| io_failure("locate current directory", error))?
            .join(path)
    };
    if ancestor
        .components()
        .any(|part| part == Component::ParentDir)
    {
        return Err(Failure::new(
            2,
            format!("{label} paths may not contain parent traversal"),
        ));
    }
    let subject = if cfg!(windows) {
        "data-directory"
    } else {
        label
    };
    let ancestor_label = if cfg!(windows) {
        "existing data-directory ancestor"
    } else {
        label
    };
    let mut missing = Vec::new();
    loop {
        match fs::metadata(&ancestor) {
            Ok(metadata) if metadata.is_dir() => {
                let mut resolved = canonical_path(&ancestor, ancestor_label)?;
                for component in missing.iter().rev() {
                    resolved.push(component);
                }
                return platform::validate_path(&resolved, label);
            }
            Ok(_) => {
                return Err(Failure::new(
                    2,
                    format!("the existing {subject} ancestor is not a directory"),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let Some((parent, name)) = ancestor.parent().zip(ancestor.file_name()) else {
                    return Err(Failure::new(
                        2,
                        if cfg!(windows) {
                            "cannot resolve a missing data directory without an existing ancestor"
                                .to_owned()
                        } else {
                            format!("cannot resolve {label} without an existing ancestor")
                        },
                    ));
                };
                missing.push(name.to_os_string());
                ancestor = parent.to_path_buf();
            }
            Err(error) => return Err(io_failure(&format!("inspect a {subject} ancestor"), error)),
        }
    }
}

#[cfg(target_os = "linux")]
fn safe_output(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(400)
        .collect::<String>()
        .trim()
        .to_owned()
}

#[cfg(any(windows, target_os = "linux"))]
fn io_failure(action: &str, error: std::io::Error) -> Failure {
    Failure::new(1, format!("{action}: {error}"))
}

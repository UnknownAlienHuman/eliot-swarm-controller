//! Check a disposable copy, stop the old daemon, back up and replace it.
use super::daemon::shutdown_daemon;
use super::operator::{
    check_same_daemon, require_running, start_owned, wait_for_exit, wait_for_supervised_daemon,
};
use super::support::{Failure, mutation_id, print_value_or_human};
use eliot_client::{DaemonInfo, daemon_alive, startup::daemon_now_ms};
use eliot_core::api::{DaemonShutdownRequest, ShutdownMode};
use eliot_daemon::operator::{
    self, binary_sha256, lock_transition, replacement_data_dir, running_binary,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::time::timeout;

fn print_update_value(value: &Value, json_output: bool) {
    print_value_or_human(value, json_output, || {
        if value["state"] == "rolled_back" {
            outln!(
                "Update failed ({}); the previous release is running again (PID {}).",
                value["update_error"]
                    .as_str()
                    .and_then(|s| s.lines().next())
                    .unwrap_or_default(),
                value["pid"]
            );
            return;
        }
        outln!(
            "Daemon update: {}",
            value["state"].as_str().unwrap_or_default()
        );
        for (key, field) in value.as_object().into_iter().flatten() {
            if key != "state" && !field.is_null() {
                outln!(
                    "{}: {}",
                    key.replace('_', " "),
                    field
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| field.to_string())
                );
            }
        }
    });
}

pub(super) async fn run(
    source: PathBuf,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    if !eliot_client::client_is_owner(&data_dir).map_err(Failure::for_read)? {
        return Err(Failure::new(3, "daemon update requires the local Owner"));
    }
    let mut transition = Some(lock_transition(&data_dir).map_err(Failure::for_read)?);
    let (old, _) = require_running(&data_dir).await?;
    let root = replacement_data_dir(&data_dir, &old).map_err(Failure::for_read)?;
    let data = eliot_daemon::DataDir::open_existing(&root).map_err(Failure::for_read)?;
    let scheduled = data.supervisor_installed().map_err(Failure::for_read)?;
    let running = running_binary(&old).map_err(Failure::for_read)?;
    let previous_dir = running
        .parent()
        .ok_or_else(|| Failure::new(2, "invalid previous release path"))?;
    let binary = release_binary(&source)?;
    let working_directory = binary
        .parent()
        .ok_or_else(|| Failure::new(2, "invalid release working directory"))?
        .to_owned();
    let image_directory =
        eliot_daemon::operator::update_images_directory(&data_dir).map_err(Failure::for_read)?;
    #[cfg(windows)]
    let previous_desktop_hash =
        eliot_daemon::operator::recorded_desktop_sha256(&data_dir).map_err(Failure::for_read)?;
    #[cfg(target_os = "linux")]
    let previous_desktop_hash: Option<String> = None;
    // Stage a content-addressed copy before inspecting it. The original path can
    // change during the update; metadata, preflight, and spawn must all use
    // the same staged bytes.
    let (launch_binary, sha256) = prepare_update_release(&binary, &image_directory)?;
    #[cfg(windows)]
    let _launch_pin = pin_update_release(&launch_binary, &sha256)?;
    let (previous_binary, previous_hash) = prepare_update_release(&running, &image_directory)?;
    #[cfg(windows)]
    let _previous_pin = pin_update_release(&previous_binary, &previous_hash)?;
    let previous = release_info(&previous_binary).await?;
    let candidate = release_info(&launch_binary).await?;
    #[cfg(windows)]
    let desktop = desktop_binary(&binary, &image_directory)?;
    #[cfg(windows)]
    let previous_desktop = super::app::installed_binary(&root)
        .map(|cli| desktop_binary(&cli, &image_directory))
        .transpose()?
        .flatten();
    #[cfg(not(windows))]
    let desktop: Option<(PathBuf, String)> = None;
    let id = mutation_id(None)?;
    let copy = root.join(format!(".eliot.db.update-{id}.tmp"));
    operator::copy_update_store(&root, &copy).map_err(Failure::for_read)?;
    let check = release_command(&launch_binary)
        .arg("--operator-check-store")
        .arg(&copy)
        .output()
        .await;
    let _ = std::fs::remove_file(copy);
    let check = check.map_err(|e| Failure::new(2, format!("check replacement Store: {e}")))?;
    if !check.status.success() {
        return Err(Failure::new(
            2,
            format!(
                "Replacement failed on Store copy: {}",
                String::from_utf8_lossy(&check.stderr).trim()
            ),
        ));
    }
    #[cfg(target_os = "linux")]
    let container = eliot_daemon::stage_container_update(
        &root,
        &old,
        eliot_daemon::ContainerUpdate {
            attempt: id.clone(),
            binary: launch_binary.clone(),
            cwd: working_directory.clone(),
            sha256: sha256.clone(),
            protocol: candidate.container_runtime_protocol,
            store_schema: candidate.store_schema,
        },
    )
    .await
    .map_err(Failure::for_read)?;
    #[cfg(not(target_os = "linux"))]
    let container = false;
    if scheduled
        && (container
            || data
                .try_supervisor_lock()
                .map_err(Failure::for_read)?
                .is_some()
            || [&previous, &candidate].iter().any(|r| {
                r.supervisor_restart_exit != Some(eliot_daemon::crash::RestartManager::RESTART)
            }))
    {
        return Err(Failure::new(
            3,
            "daemon update requires the installed supervisor running with restart support",
        ));
    }
    // Supervisors need the restart exit code, not an Owner stop marker.
    let mode = if scheduled || container {
        ShutdownMode::Restart
    } else {
        ShutdownMode::Force
    };
    check_same_daemon(&root, &old)?;
    shutdown_daemon(&root, &DaemonShutdownRequest::new(&id, mode)).await?;
    wait_for_stop(&root, &old).await?;
    let mut copied = false;
    let next = async {
        let since = daemon_now_ms();
        #[cfg(target_os = "linux")]
        if container {
            let pid = eliot_daemon::supervised_update_pid(&root, &id)
                .await
                .map_err(Failure::for_read)?;
            copied = true;
            let info = wait_for_supervised_daemon(&root, Some(pid), &old, since).await?;
            eliot_daemon::accept_container_update(&root, &id)
                .await
                .map_err(Failure::for_read)?;
            return Ok(info.pid);
        }
        operator::backup_store(&root).map_err(Failure::for_read)?;
        copied = true;
        if scheduled {
            data.select_supervisor_image(&launch_binary, &sha256)
                .map_err(Failure::for_mutation)?;
            drop(transition.take());
            return wait_for_supervised_daemon(&root, None, &old, since)
                .await
                .map(|info| info.pid);
        }
        start_owned(&root, &launch_binary, &working_directory).await
    }
    .await;
    let mut reply =
        json!({"previous_pid":old.pid,"backup":copied.then(||root.join(operator::BACKUP))});
    let pid = match next {
        Ok(pid) => pid,
        Err(error) => {
            let mut restored = false;
            let rollback = async {
                if scheduled && transition.is_none() {
                    transition = Some(lock_transition(&root).map_err(Failure::for_read)?);
                }
                let last = eliot_client::daemon_info(&root)
                    .map_err(Failure::for_read)?
                    .unwrap_or(old);
                if (scheduled || container) && daemon_alive(&last).map_err(Failure::for_read)? {
                    operator::stop_published_candidate(&last).map_err(Failure::for_read)?;
                    wait_for_exit(
                        &last,
                        crate::cli::local_settings::load_cli_settings(&root)?
                            .update_candidate_exit_wait(),
                    )
                    .await?;
                }
                if copied {
                    operator::restore_store(&root).map_err(Failure::for_read)?;
                    restored = true;
                }
                let since = daemon_now_ms();
                #[cfg(target_os = "linux")]
                if container {
                    let pid =
                        eliot_daemon::rollback_container_update(&root, &id, Some(&previous_hash))
                            .await
                            .map_err(Failure::for_read)?;
                    return wait_for_supervised_daemon(&root, Some(pid), &last, since)
                        .await
                        .map(|info| info.pid);
                }
                if scheduled {
                    data.select_supervisor_image(&previous_binary, &previous_hash)
                        .map_err(Failure::for_mutation)?;
                    drop(transition.take());
                    return wait_for_supervised_daemon(&root, None, &last, since)
                        .await
                        .map(|info| info.pid);
                }
                start_owned(&root, &previous_binary, previous_dir).await
            }
            .await;
            reply["update_error"] = json!(error.message);
            reply["store_restored"] = json!(restored);
            let exit = match rollback {
                Ok(pid) => {
                    reply["state"] = json!("rolled_back");
                    reply["pid"] = json!(pid);
                    reply["binary"] = json!(previous_binary);
                    reply["sha256"] = json!(previous_hash);
                    1
                }
                Err(error) => {
                    reply["state"] = json!("rollback_failed");
                    reply["rollback_error"] = json!(error.message);
                    4
                }
            };
            print_update_value(&reply, json_output);
            return Ok(exit);
        }
    };
    #[cfg(windows)]
    let (desktop_result, desktop_failed, app_report) = {
        let sync = super::app::sync(&root, &launch_binary, &sha256, desktop.as_ref());
        let mut companion = desktop.clone();
        let (report, directory) = match &sync {
            Ok(Some(dir)) => {
                if let Some((image, _)) = &mut companion {
                    *image = dir.join("swarm-desktop.exe");
                }
                (Some("synced".to_owned()), dir)
            }
            Ok(None) => (None, &working_directory),
            Err(error) => (Some(error.message.clone()), &working_directory),
        };
        let (result, failed) = start_companion(&data_dir, companion, directory).await;
        (result, failed || sync.is_err(), report)
    };
    #[cfg(not(windows))]
    let (desktop_result, desktop_failed, app_report) = (None::<Value>, false, None::<String>);
    if !desktop_failed {
        let mut retained = vec![sha256.as_str(), previous_hash.as_str()];
        if let Some((_, hash)) = &desktop {
            retained.push(hash);
        }
        if let Some(hash) = previous_desktop_hash.as_deref() {
            retained.push(hash);
        }
        #[cfg(windows)]
        if let Some((_, hash)) = &previous_desktop {
            retained.push(hash);
        }
        if let Err(error) = super::cleanup::prune_update_images(
            &data_dir,
            &retained,
            previous_desktop_hash.is_none(),
        ) {
            reply["staged_image_cleanup_error"] = json!(error);
        }
    }
    reply["state"] = json!(if desktop_failed { "partial" } else { "ready" });
    reply["pid"] = json!(pid);
    reply["binary"] = json!(eliot_core::display_path(&launch_binary.to_string_lossy()));
    reply["version"] = json!(candidate.version);
    reply["sha256"] = json!(sha256);
    reply["desktop"] = json!(desktop_result);
    reply["app"] = json!(app_report);
    print_update_value(&reply, json_output);
    Ok(u8::from(desktop_failed))
}

async fn wait_for_stop(path: &Path, old: &DaemonInfo) -> Result<(), Failure> {
    let settings = crate::cli::local_settings::load_cli_settings(path)?;
    let exit = wait_for_exit(old, settings.update_restart_exit_wait()).await;
    #[cfg(windows)]
    if exit.as_ref().is_err_and(|error| error.exit_code == 5) {
        // Verify the exact old daemon before ending its Job custody and starting a replacement.
        check_same_daemon(path, old)?;
        eliot_daemon::operator::stop_published_candidate(old).map_err(Failure::for_read)?;
        return wait_for_exit(old, settings.update_candidate_exit_wait()).await;
    }
    exit
}

fn release_binary(source: &Path) -> Result<PathBuf, Failure> {
    let source = if source.is_dir() {
        source.join(format!("swarm{}", std::env::consts::EXE_SUFFIX))
    } else {
        source.to_owned()
    };
    let path = source.canonicalize().map_err(|error| {
        Failure::new(
            2,
            format!("resolve release binary {}: {error}", source.display()),
        )
    })?;
    if !path.is_file() {
        return Err(Failure::new(
            2,
            format!("release binary is not a regular file: {}", path.display()),
        ));
    }
    Ok(path)
}

/// Create or verify a versioned launch image in the private updater directory.
/// The caller separately preserves the selected release's working directory.
fn prepare_update_release(
    source: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
) -> Result<(PathBuf, String), Failure> {
    prepare_update_image(source, directory, ".swarm-release-")
}

fn prepare_update_image(
    source: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
    prefix: &str,
) -> Result<(PathBuf, String), Failure> {
    let digest = binary_sha256(source).map_err(Failure::for_read)?;
    let artifact = directory
        .path()
        .join(format!("{prefix}{digest}{}", std::env::consts::EXE_SUFFIX));
    if artifact.exists() {
        operator::validate_update_image(&artifact).map_err(Failure::for_read)?;
        if binary_sha256(&artifact).map_err(Failure::for_read)? == digest {
            return Ok((artifact, digest));
        }
        directory
            .remove_image(&artifact, None)
            .map_err(Failure::for_read)?;
    }
    std::fs::copy(source, &artifact)
        .map_err(|e| Failure::new(2, format!("stage release image: {e}")))?;
    let mut permissions = std::fs::metadata(&artifact)
        .map_err(|e| Failure::new(2, e.to_string()))?
        .permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&artifact, permissions).map_err(|e| Failure::new(2, e.to_string()))?;
    Ok((artifact, digest))
}

#[cfg(windows)]
pub(super) fn pin_update_release(
    path: &Path,
    expected_sha256: &str,
) -> Result<std::fs::File, Failure> {
    use std::os::windows::fs::OpenOptionsExt;

    let pin = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(1) // FILE_SHARE_READ
        .open(path)
        .map_err(|error| Failure::new(2, format!("pin versioned release image: {error}")))?;
    if binary_sha256(path).map_err(Failure::for_read)? != expected_sha256 {
        return Err(Failure::new(
            2,
            "versioned release image changed before it could be pinned",
        ));
    }
    Ok(pin)
}

#[derive(serde::Deserialize)]
struct ReleaseInfo {
    version: String,
    store_schema: i64,
    supervisor_restart_exit: Option<u8>,
    #[cfg(target_os = "linux")]
    #[serde(default)]
    container_runtime_protocol: u8,
}

#[expect(
    clippy::disallowed_types,
    reason = "This helper owns the bounded release inspection subprocess."
)]
fn release_command(binary: &Path) -> tokio::process::Command {
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs the owned release inspection process."
    )]
    let mut command = tokio::process::Command::new(binary);
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("ELIOT_") {
            command.env_remove(name);
        }
    }
    command.stdin(Stdio::null()).kill_on_drop(true);
    command
}

async fn release_info(binary: &Path) -> Result<ReleaseInfo, Failure> {
    let mut command = release_command(binary);
    command.arg("--operator-release-info");
    let output = timeout(
        crate::cli::local_settings::load_cli_settings_default_dir()?.update_release_info_timeout(),
        command.output(),
    )
    .await
    .map_err(|_| {
        Failure::new(
            2,
            "release binary did not report its update metadata within 5 seconds",
        )
    })?
    .map_err(|error| Failure::new(2, format!("read replacement binary version: {error}")))?;
    if !output.status.success() {
        return Err(Failure::new(
            2,
            format!(
                "release {} does not support reversible daemon updates",
                binary.display()
            ),
        ));
    }
    let info: ReleaseInfo = serde_json::from_slice(&output.stdout)
        .map_err(|_| Failure::new(2, "release metadata is invalid"))?;
    if info.store_schema <= 0
        || !info.version.starts_with("swarm ")
        || info.version.len() > 128
        || info.version.chars().any(char::is_control)
    {
        return Err(Failure::new(2, "release metadata is invalid"));
    }
    Ok(info)
}

#[cfg(windows)]
fn desktop_binary(
    binary: &Path,
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
) -> Result<Option<(PathBuf, String)>, Failure> {
    let desktop = binary.with_file_name("swarm-desktop.exe");
    if !desktop.is_file() {
        return Ok(None);
    }
    let (staged, hash) = prepare_update_image(&desktop, directory, ".swarm-desktop-release-")?;
    Ok(Some((staged, hash)))
}

#[cfg(windows)]
async fn start_companion(
    data_dir: &Path,
    desktop: Option<(PathBuf, String)>,
    working_directory: &Path,
) -> (Option<Value>, bool) {
    match eliot_daemon::operator::recorded_desktop_running(data_dir) {
        Ok(false) => return (None, false),
        Err(error) => return (Some(json!({"reason": error.to_string()})), true),
        Ok(true) => {}
    }
    let Some((binary, sha256)) = desktop else {
        return (
            Some(json!({"reason": "release contains no desktop companion"})),
            false,
        );
    };
    match eliot_daemon::operator::start_desktop_in_directory(
        data_dir,
        &binary,
        working_directory,
        sha256.clone(),
    )
    .await
    {
        Ok(pid) => (Some(json!({"pid": pid, "sha256": sha256})), false),
        Err(error) => (Some(json!({"reason": error.to_string()})), true),
    }
}

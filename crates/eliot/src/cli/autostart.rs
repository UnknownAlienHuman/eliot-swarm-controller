//! Per-user daemon startup registration for supported operating systems.
use super::support::Failure;
use std::path::Path;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "linux")]
pub(super) use linux::report_restart_failure;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use supervisor::run_scheduled_daemon;
#[cfg(any(windows, target_os = "linux"))]
pub(super) use supervisor::run_standalone_supervisor;
#[cfg(windows)]
use windows as platform;

#[cfg(any(windows, target_os = "linux"))]
mod supervisor {
    use super::{Failure, Path, fs};

    #[cfg(windows)]
    pub(in crate::cli) async fn run_scheduled_daemon(data_dir: &Path) -> Result<u8, Failure> {
        supervise_daemon(data_dir, None).await
    }

    pub(in crate::cli) async fn run_standalone_supervisor(
        data_dir: &Path,
        instance: &str,
    ) -> Result<u8, Failure> {
        supervise_daemon(data_dir, Some(instance)).await
    }

    async fn supervise_daemon(data_dir: &Path, instance: Option<&str>) -> Result<u8, Failure> {
        use eliot_daemon::crash::{
            DAEMON_RESTART_LIMIT, DaemonRestartBudget, RestartManager, record_restart_failure,
        };
        let data = eliot_client::DataDir::open_existing(data_dir)
            .map_err(|_| Failure::new(1, "supervised daemon data directory is unavailable"))?;
        let root = data.path().to_path_buf();

        let executable = std::env::current_exe()
            .map_err(|_| Failure::new(1, "supervised daemon executable is unavailable"))?;
        if !executable.is_file() {
            return Err(Failure::new(
                1,
                "supervised daemon executable is unavailable",
            ));
        }

        let owner_stop_before = owner_stop_stamp(&root)?;
        let mut budget = DaemonRestartBudget::default();
        if let Some(instance) = instance {
            let Some(info) = eliot_client::daemon_info(&root)
                .map_err(Failure::for_read)?
                .filter(|info| info.instance_id() == instance)
            else {
                return Ok(0);
            };
            // The original daemon keeps the sole write end. A clean stop or
            // update disarms us. EOF alone never proves process exit.
            use std::io::Read;
            let mut byte = [0u8; 1];
            if std::io::stdin().read_exact(&mut byte).is_ok() && byte == [1] {
                return Ok(0);
            }
            while eliot_client::daemon_alive(&info).map_err(Failure::for_read)? {
                tokio::time::sleep_until(
                    tokio::time::Instant::now() + std::time::Duration::from_millis(250),
                )
                .await;
            }
            if owner_stop_changed(&root, owner_stop_before)? || another_daemon_owns_root(&root)? {
                return Ok(0);
            }
            budget.record_start();
            let _ = record_restart_failure(
                &root,
                ulid::Ulid::generate(),
                RestartManager::UnexpectedExit,
            );
        }
        loop {
            if owner_stop_changed(&root, owner_stop_before)? || another_daemon_owns_root(&root)? {
                return Ok(0);
            }
            budget.record_start();
            #[expect(
                clippy::disallowed_methods,
                reason = "The Windows scheduled action supervises the exact installed Swarm executable."
            )]
            #[expect(
                clippy::disallowed_types,
                reason = "The Windows scheduled action owns this foreground daemon child."
            )]
            let mut command = tokio::process::Command::new(&executable);
            // Task Scheduler can place this supervisor in a Job. The daemon's
            // pre-Store membership check refuses a child that cannot break away.
            #[cfg(windows)]
            {
                use windows_sys::Win32::System::Threading::{
                    CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW,
                };
                command.creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB);
            }
            #[cfg(target_os = "linux")]
            command.process_group(0);
            let child = command
                .arg("--data-dir")
                .arg(&root)
                .args(["daemon", "--foreground"])
                .env("ELIOT_DAEMON_SUPERVISED", "1")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true)
                .spawn();

            if let Ok(mut child) = child {
                let status = child.wait().await.map_err(|_| {
                    Failure::new(
                        1,
                        "supervised daemon child outcome is unknown; automatic retry stopped",
                    )
                })?;
                if status.success() {
                    return Ok(0);
                }
                if !owner_stop_changed(&root, owner_stop_before)? {
                    let _ = record_restart_failure(
                        &root,
                        ulid::Ulid::generate(),
                        RestartManager::UnexpectedExit,
                    );
                }
            }

            if owner_stop_changed(&root, owner_stop_before)? || another_daemon_owns_root(&root)? {
                return Ok(0);
            }
            if budget.exhausted() {
                record_restart_failure(
                    &root,
                    ulid::Ulid::generate(),
                    if instance.is_some() {
                        RestartManager::StandaloneSupervisor
                    } else {
                        RestartManager::WindowsTaskScheduler
                    },
                )
                .map_err(|_| {
                    Failure::new(1, "could not persist daemon restart exhaustion evidence")
                })?;
                return Err(Failure::new(
                    1,
                    "Daemon restart limit reached; see swarm status for recovery",
                ));
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "The scheduled action waits for the shared daemon restart interval."
            )]
            tokio::time::sleep(DAEMON_RESTART_LIMIT.retry_delay()).await;
        }
    }

    fn another_daemon_owns_root(root: &Path) -> Result<bool, Failure> {
        let info = eliot_client::daemon_info(root)
            .map_err(|_| Failure::new(1, "could not verify supervised daemon ownership"))?;
        let Some(info) = info else {
            return Ok(false);
        };
        eliot_client::daemon_alive(&info)
            .map_err(|_| Failure::new(1, "could not verify supervised daemon ownership"))
    }

    fn owner_stop_stamp(root: &Path) -> Result<Option<std::time::SystemTime>, Failure> {
        match fs::metadata(root.join(eliot_client::data_dir::OWNER_STOP_FILE)) {
            Ok(metadata) => metadata
                .modified()
                .map(Some)
                .map_err(|_| Failure::new(1, "could not inspect owner stop evidence")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(Failure::new(1, "could not inspect owner stop evidence")),
        }
    }

    fn owner_stop_changed(
        root: &Path,
        before: Option<std::time::SystemTime>,
    ) -> Result<bool, Failure> {
        let after = owner_stop_stamp(root)?;
        Ok(after.is_some() && after != before)
    }
}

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
pub(crate) use platform::{install, uninstall};
#[cfg(any(windows, target_os = "linux"))]
use std::{
    fs,
    path::{Component, PathBuf},
};

#[cfg(target_os = "linux")]
const MAX_OUTPUT_BYTES: usize = 16 * 1024;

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
fn canonical_missing_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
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

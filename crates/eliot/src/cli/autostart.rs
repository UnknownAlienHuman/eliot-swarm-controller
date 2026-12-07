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
use windows as platform;
#[cfg(windows)]
pub(super) use windows::run_scheduled_daemon;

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

#[cfg(any(windows, target_os = "linux"))]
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

#[cfg(any(windows, target_os = "linux"))]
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

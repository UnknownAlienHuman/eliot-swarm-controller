//! Platform IPC, private data-dir and process-custody helpers (L1).
//!
//! Owner: platform slice. Daemon worker and `plugin_host` consume this API.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::{ffi::OsString, path::Path};

pub mod custody;
pub mod data_dir;
pub mod ipc;
mod process_observation;
#[cfg(any(windows, target_os = "linux"))]
pub(crate) mod runtime_protocol;
pub(crate) mod script_file;

#[cfg(unix)]
pub(crate) mod unix;
#[cfg(windows)]
pub(crate) mod windows;

pub use custody::{CustodyGuarantee, OwnedChild, RestartCustody, restart_custody};
pub use data_dir::DataDir;
pub(crate) use data_dir::repair_managed_dir_acl;
pub(crate) use eliot_client::ForeignDataDirAce;
pub(crate) use eliot_client::platform::is_reparse_point;
pub use ipc::{IpcListener, IpcStream};
pub use process_observation::CustodyObserver;

#[cfg(windows)]
pub(crate) const BASE_ENVIRONMENT_NAMES: &[&str] = &[
    "USERPROFILE",
    "HOME",
    "LOCALAPPDATA",
    "SystemRoot",
    "SystemDrive",
    "ProgramData",
    "ProgramFiles",
    "PATHEXT",
    "PATH",
    "TEMP",
];

#[cfg(not(windows))]
pub(crate) const BASE_ENVIRONMENT_NAMES: &[&str] = &["HOME", "PATH", "TEMP"];

pub(crate) fn minimal_plugin_environment() -> Vec<(OsString, OsString)> {
    BASE_ENVIRONMENT_NAMES
        .iter()
        .filter_map(|name| std::env::var_os(name).map(|value| (OsString::from(*name), value)))
        .collect()
}

fn io_error(action: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

/// Hold the host awake as a turn starts, before the next power poll. A failed
/// request never blocks the turn; the poll retries and records the failure.
pub(crate) fn assert_turn_power() {
    #[cfg(windows)]
    let _ = windows::assert_turn_power();
}

pub fn binary_sha256(path: &Path) -> Result<String> {
    let file = std::fs::File::open(path).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("open release binary: {error}"),
        )
    })?;
    binary_reader_sha256(file)
}

pub(crate) fn binary_reader_sha256(file: impl std::io::Read) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, BufReader};
    let mut reader = BufReader::new(file);
    let mut hash = Sha256::new();
    loop {
        let bytes = reader.fill_buf().map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("hash release binary: {error}"),
            )
        })?;
        if bytes.is_empty() {
            break;
        }
        hash.update(bytes);
        let len = bytes.len();
        reader.consume(len);
    }
    Ok(eliot_core::hex_digest(&hash.finalize()))
}

/// Return free bytes available to the current owner on the filesystem that
/// contains `path`.
pub(crate) fn available_disk_space(path: &Path) -> Result<u64> {
    disk_space(path).map(|(available, _)| available)
}

/// Return free bytes available to the current owner and total bytes on the
/// filesystem containing `path`.
pub(crate) fn disk_space(path: &Path) -> Result<(u64, u64)> {
    #[cfg(windows)]
    {
        windows::disk_space(path)
    }
    #[cfg(unix)]
    {
        unix::disk_space(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            ErrorCode::Unsupported,
            "free disk space is unavailable on this platform",
        ))
    }
}

// A CLI can be idle while its session is still open via --resume ID.
fn names_session(argv: &[String], session: &str) -> bool {
    argv.iter()
        .any(|arg| arg == session || arg.split_once('=').is_some_and(|(_, id)| id == session))
}

pub(crate) fn session_open(command: &str, session: &str) -> bool {
    let Some(image) = Path::new(command)
        .file_name()
        .and_then(|name| name.to_str())
    else {
        return false;
    };
    #[cfg(windows)]
    {
        windows::session_open(image, session)
    }
    #[cfg(target_os = "linux")]
    {
        unix::session_open(image, session)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (image, session);
        false
    }
}

/// Bounded live metadata for one inspected process node.
#[derive(Clone, Debug)]
pub(crate) struct ProcessNodeInfo {
    pub(crate) parent_pid: Option<u32>,
    pub(crate) process_group: Option<i32>,
    pub(crate) image_path: Option<String>,
    pub(crate) command_line: Option<String>,
    pub(crate) argv: Vec<String>,
}

/// Inspect the sampled live identity's parent, image and bounded command line.
pub(crate) fn inspect_process_node(pid: u32, start_time: u64) -> Option<ProcessNodeInfo> {
    #[cfg(windows)]
    {
        windows::inspect_process_node(pid, start_time)
    }
    #[cfg(target_os = "linux")]
    {
        unix::inspect_process_node(pid, start_time)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (pid, start_time);
        None
    }
}

/// Wall-clock Unix milliseconds of a custody `start_time` (Windows creation
/// FILETIME, Linux ticks since boot). `None` when the platform cannot convert.
pub(crate) fn process_start_unix_ms(start_time: u64) -> Option<i64> {
    #[cfg(windows)]
    {
        windows::process_start_unix_ms(start_time)
    }
    #[cfg(target_os = "linux")]
    {
        unix::process_start_unix_ms(start_time)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = start_time;
        None
    }
}

/// Whether this platform's exact process identity is still running.
pub(crate) fn exact_process_alive(identity: &eliot_core::ProcessIdentity) -> Result<bool> {
    #[cfg(windows)]
    {
        windows::recorded_process_alive_with_snapshot(identity.pid, identity.start_time)
    }
    #[cfg(unix)]
    {
        #[cfg(target_os = "linux")]
        if unix::runtime::is_retained_runtime(identity) {
            return unix::runtime::recorded_member_alive(identity);
        }
        if unix::host_boot_id()? != identity.host_boot_id {
            return Ok(false);
        }
        eliot_client::platform::linux_process::recorded_process_alive(
            identity.pid,
            identity.start_time,
        )
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = identity;
        Err(Error::new(
            ErrorCode::Unsupported,
            "process liveness is unavailable",
        ))
    }
}

/// Wait until the exact process identity ends, using the OS exit event.
pub(crate) async fn wait_process_exit(identity: &eliot_core::ProcessIdentity) -> Result<()> {
    #[cfg(windows)]
    {
        windows::wait_process_exit(identity).await
    }
    #[cfg(target_os = "linux")]
    {
        unix::wait_process_exit(identity).await
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = identity;
        Err(Error::new(
            ErrorCode::Unsupported,
            "process exit wait is unavailable",
        ))
    }
}

#[cfg(windows)]
pub(crate) use windows::{PinnedProcess, pin_process};

#[cfg(not(windows))]
pub(crate) use unix::{PinnedProcess, pin_process};

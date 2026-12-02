//! Detached startup and liveness for a published daemon identity.

use crate::DaemonInfo;
use eliot_core::{Error, Result};
#[cfg(not(windows))]
use std::path::Path;

/// Start a daemon process that is independent of the caller's Unix
/// session, with standard streams disconnected.
#[cfg(not(windows))]
#[allow(
    unsafe_code,
    reason = "The child calls async-signal-safe setsid before exec to leave the caller's session."
)]
pub fn start_detached_daemon(executable: &Path, data_dir: &Path) -> std::io::Result<()> {
    #[expect(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "This statement constructs the Unix daemon process owned by this helper."
    )]
    let mut command = std::process::Command::new(executable);
    command
        .arg("--data-dir")
        .arg(data_dir)
        .arg("daemon")
        .arg("--foreground")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        // SAFETY: this pre-exec hook only invokes setsid, which is async-signal-safe.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    command.spawn().map(drop)
}

pub fn daemon_alive(info: &DaemonInfo) -> Result<bool> {
    #[cfg(windows)]
    return crate::platform::windows::recorded_process_alive(
        info.pid,
        birth_time(info, "windows-creation-filetime:")?,
    );

    #[cfg(target_os = "linux")]
    return crate::platform::linux_process::recorded_process_alive(
        info.pid,
        birth_time(info, "linux-start-ticks:")?,
    );

    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = info;
        Err(Error::new(
            "platform_unsupported",
            "cannot prove daemon process identity",
        ))
    }
}

/// A positive exit of the process published with this endpoint is independent
/// of pipe readiness. Most RPCs finish before the first process check.
pub(crate) async fn wait_for_daemon_exit(info: &DaemonInfo) {
    #[cfg(windows)]
    if let Ok(birth) = birth_time(info, "windows-creation-filetime:") {
        crate::platform::windows::wait_recorded_process_exit(info.pid, birth).await;
        return;
    }
    #[cfg(target_os = "linux")]
    loop {
        #[expect(
            clippy::disallowed_methods,
            reason = "Bound the exact-peer check for an outstanding local RPC."
        )]
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        match daemon_alive(info) {
            Ok(false) => return,
            Ok(true) => {}
            Err(_) => break,
        }
    }
    let _ = info;
    std::future::pending::<()>().await;
}

#[cfg(any(windows, target_os = "linux"))]
pub fn birth_time(info: &DaemonInfo, prefix: &str) -> Result<u64> {
    info.process_birth
        .strip_prefix(prefix)
        .and_then(|value| value.parse().ok())
        .filter(|value| *value != 0)
        .ok_or_else(|| {
            Error::new(
                "daemon_metadata",
                "daemon process birth identity is invalid",
            )
        })
}

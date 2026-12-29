//! Detached startup and liveness for a published daemon identity.

use crate::DaemonInfo;
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

/// The updater runs a staged desktop from the installed release directory.
pub fn sibling_swarm_executable() -> Result<PathBuf> {
    let client = std::env::current_exe()
        .map_err(|error| crate::io_error("locate current executable", error))?;
    let name = format!("swarm{}", std::env::consts::EXE_SUFFIX);
    let sibling = client.with_file_name(&name);
    if sibling.is_file() {
        return Ok(sibling);
    }
    let release = std::env::current_dir()
        .map_err(|error| crate::io_error("locate working directory", error))?
        .join(&name);
    if release.is_file() {
        return Ok(release);
    }
    Err(Error::new(
        ErrorCode::NotFound,
        format!("{name} not found beside the client or in its working directory"),
    ))
}

/// Exchange one JSON frame delimited by stdin EOF with a sibling helper.
pub async fn sibling_helper<Request: serde::Serialize, Reply: serde::de::DeserializeOwned>(
    subcommand: &str,
    request: &Request,
    frame_limit: usize,
    timeout: Duration,
) -> Result<Reply> {
    let executable = sibling_swarm_executable()?;
    let input = serde_json::to_vec(request).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            format!("could not encode {subcommand} request"),
        )
    })?;
    if input.len() > frame_limit {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("{subcommand} request exceeds its byte limit"),
        ));
    }
    let output = bounded_output(
        &executable,
        &[subcommand.into(), "--stdio".into()],
        Some(&input),
        frame_limit,
        timeout,
    )
    .await?;
    if !output.status.success() {
        return Err(Error::new(
            ErrorCode::Unavailable,
            format!("{subcommand} exited unsuccessfully"),
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|_| {
        Error::new(
            ErrorCode::InvalidReply,
            format!("invalid {subcommand} reply"),
        )
    })
}

/// Capture one local command under a single deadline and a byte limit per stream.
/// The child inherits the caller's environment and working directory.
pub async fn bounded_output(
    executable: &Path,
    args: &[OsString],
    input: Option<&[u8]>,
    max_output_bytes: usize,
    timeout: Duration,
) -> Result<Output> {
    bounded_output_with_env(executable, args, input, &[], max_output_bytes, timeout).await
}

/// Capture one local command while applying explicit environment overrides.
#[expect(
    clippy::disallowed_types,
    reason = "This helper owns the bounded local child process."
)]
pub async fn bounded_output_with_env(
    executable: &Path,
    args: &[OsString],
    input: Option<&[u8]>,
    environment: &[(OsString, OsString)],
    max_output_bytes: usize,
    timeout: Duration,
) -> Result<Output> {
    if !executable.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "local executable path must be absolute",
        ));
    }
    let deadline = tokio::time::Instant::now() + timeout;
    #[expect(
        clippy::disallowed_methods,
        reason = "Construct the local child that this helper captures and owns."
    )]
    let mut command = tokio::process::Command::new(executable);
    #[cfg(windows)]
    command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    let mut child = command
        .args(args)
        .envs(environment.iter().map(|(key, value)| (key, value)))
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| crate::io_error("start local child", error))?;
    let stdin = child.stdin.take();
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    tokio::time::timeout_at(deadline, async {
        let send = async move {
            if let Some(mut stdin) = stdin {
                stdin
                    .write_all(input.expect("piped stdin has input"))
                    .await
                    .map_err(|error| crate::io_error("write local child input", error))?;
            }
            Ok(())
        };
        let wait = async {
            child
                .wait()
                .await
                .map_err(|error| crate::io_error("wait for local child", error))
        };
        let ((), status, stdout, stderr) = tokio::try_join!(
            send,
            wait,
            read_child_stream(stdout, max_output_bytes),
            read_child_stream(stderr, max_output_bytes),
        )?;
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Timeout, "local child exceeded its deadline"))?
}

async fn read_child_stream(stream: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    stream
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| crate::io_error("read local child output", error))?;
    if bytes.len() > limit {
        return Err(Error::new(
            ErrorCode::OutputTooLarge,
            "local child exceeded its output limit",
        ));
    }
    Ok(bytes)
}

/// Start a daemon process that is independent of the caller's Unix
/// session, with standard streams disconnected.
#[cfg(not(windows))]
#[allow(
    unsafe_code,
    reason = "The child calls async-signal-safe setsid before exec to leave the caller's session."
)]
pub fn start_detached_daemon(
    executable: &Path,
    data_dir: &Path,
    action: &str,
) -> std::io::Result<()> {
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
        .arg(action)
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
            ErrorCode::PlatformUnsupported,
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
                ErrorCode::DaemonMetadata,
                "daemon process birth identity is invalid",
            )
        })
}

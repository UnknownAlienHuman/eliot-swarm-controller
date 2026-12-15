//! Shared mechanics for bounded one-shot native CLI children and the
//! Agent MCP identity preflight. Pure translation helpers: each harness
//! supplies its exact argv, environment, output cap and static message
//! labels; the spawn/read/wait/kill discipline lives here once.
//!
//! donor: the six former one-shot copies in the OpenCode and Antigravity
//! adapters (`native/models.rs`, `native/usage.rs`, `native/auth.rs`),
//! themselves derived from the installed CLIs' read-only surfaces.

use eliot_core::ErrorCode;
use std::{
    ffi::{OsStr, OsString},
    path::PathBuf,
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use eliot_core::{Error, Result, SecretPolicy, StderrSnapshot};
#[expect(
    clippy::disallowed_types,
    reason = "The bounded native CLI adapter accepts an explicitly owned process command."
)]
use tokio::process::Command;
use tokio::{
    io::AsyncReadExt,
    time::{Instant, timeout},
};

use crate::{harness_diagnostic, spawn_stderr};

#[cfg(windows)]
pub use crate::native_transport::hide_console;

#[cfg(windows)]
pub use oneshot_job::create_kill_on_close_job;

/// Shared Windows Job creation for CLI child guards and daemon process custody.
/// A one-shot read holds its returned guard until completion or cancellation,
/// so closing its last Job handle terminates surviving family members.
#[cfg(windows)]
#[allow(
    unsafe_code,
    reason = "Windows process-family custody requires this isolated Job Object FFI adapter."
)]
mod oneshot_job {
    use std::io;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::Foundation::{ERROR_ALREADY_EXISTS, GetLastError, HANDLE};
    use windows_sys::Win32::System::JobObjects::{AssignProcessToJobObject, CreateJobObjectW};
    use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CREATE_SUSPENDED};

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtResumeProcess(process_handle: HANDLE) -> i32;
    }

    /// Create and configure the shared kill-on-close Job used by Windows
    /// process custody. A named collision remains distinguishable by its OS
    /// error code so the daemon can report a custody conflict.
    pub fn create_kill_on_close_job(
        name: Option<&std::ffi::OsStr>,
        leaf_limit: bool,
    ) -> io::Result<OwnedHandle> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::System::JobObjects::{
            JOB_OBJECT_LIMIT_ACTIVE_PROCESS, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };

        let name = name.map(|name| name.encode_wide().chain(Some(0)).collect::<Vec<_>>());
        // SAFETY: null attributes request default security; a supplied name is
        // NUL-terminated and remains live for this call.
        let raw = unsafe {
            CreateJobObjectW(
                std::ptr::null(),
                name.as_ref().map_or(std::ptr::null(), |name| name.as_ptr()),
            )
        };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // Capture this immediately: CreateJobObjectW returns a handle to the
        // existing object on a name collision.
        let collision = name.is_some() && unsafe { GetLastError() } == ERROR_ALREADY_EXISTS;
        // SAFETY: CreateJobObjectW returned a new owned handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw as _) };
        if collision {
            return Err(io::Error::from_raw_os_error(ERROR_ALREADY_EXISTS as i32));
        }

        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if leaf_limit {
            limits.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
            limits.BasicLimitInformation.ActiveProcessLimit = 1;
        }
        // SAFETY: `limits` has the exact structure and size required by this
        // information class and outlives the call.
        if unsafe {
            SetInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(handle)
    }

    /// Spawn `command` suspended into a fresh kill-on-close Job, then resume
    /// it once Job membership is established, so no grandchild can be born
    /// outside the Job. Fails closed: any Job failure terminates the
    /// suspended child and reports a spawn error instead of running unbounded.
    #[expect(
        clippy::disallowed_types,
        reason = "This helper owns the bounded one-shot child's Job custody."
    )]
    pub(super) fn spawn_local_job_child(
        command: &mut tokio::process::Command,
    ) -> io::Result<(tokio::process::Child, OwnedHandle)> {
        command
            .as_std_mut()
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
        let job = create_kill_on_close_job(None, false)?;
        let mut child = command.spawn()?;
        let Some(process) = child.raw_handle() else {
            let _ = child.start_kill();
            return Err(io::Error::other(
                "one-shot child process handle is unavailable",
            ));
        };
        // SAFETY: both handles are live and owned by this spawn operation.
        if unsafe { AssignProcessToJobObject(job.as_raw_handle() as HANDLE, process) } == 0 {
            let error = io::Error::last_os_error();
            let _ = child.start_kill();
            return Err(error);
        }
        // Tokio exposes the process handle but not the primary thread handle
        // required by ResumeThread. This narrow NT call resumes only after
        // the exact Job membership has been established.
        // SAFETY: process is the live handle of our suspended Job member.
        let status = unsafe { NtResumeProcess(process) };
        if status < 0 {
            let _ = child.start_kill();
            return Err(io::Error::other(format!(
                "NtResumeProcess returned status {status:#x}"
            )));
        }
        Ok((child, job))
    }
}

/// Enable controller-owned HTTP only when the exact Agent credential is
/// already in the native environment and no proxy can carry it elsewhere.
pub fn shared_agent_mcp_url<'a>(
    candidate: Option<&'a str>,
    environment: &[(OsString, OsString)],
) -> Result<Option<&'a str>> {
    let Some(url) = candidate else {
        return Ok(None);
    };
    let port = url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|url| url.strip_suffix("/mcp"))
        .filter(|port| port.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|port| port.parse::<u16>().ok());
    if port.is_none_or(|port| port == 0) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Agent MCP shared endpoint is not an explicit IPv4 loopback MCP URL",
        ));
    }
    if environment.iter().any(|(name, value)| {
        !value.is_empty()
            && ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"]
                .iter()
                .any(|proxy| name.to_string_lossy().eq_ignore_ascii_case(proxy))
    }) {
        return Ok(None);
    }
    Ok(unique_environment_value(environment, "ELIOT_AGENT_TOKEN")
        .filter(|token| !token.is_empty())
        .map(|_| url))
}

/// Static message labels for one bounded one-shot read. Every harness keeps
/// its exact pinned strings; only these labels differ between call sites.
pub struct BoundedReadLabels {
    /// `native_spawn`: spawn failed or the piped stdout was missing.
    pub start: &'static str,
    /// `native_spawn`: the read or the exit wait outlived the deadline.
    pub deadline: &'static str,
    /// `native_readback`: unreadable, over-cap or non-UTF-8 output.
    pub unreadable: &'static str,
    /// `native_readback`: the child exited without success.
    pub status: &'static str,
}

/// Run one pre-configured one-shot child to completion and return its raw
/// stdout bytes. The caller builds the command with its exact argv and
/// environment; this helper forces stdin null, piped stdout, discarded
/// stderr and kill-on-drop, then reads at most `cap + 1` bytes under
/// `deadline`, refuses an over-cap read, waits for the exit under the same
/// deadline and requires a successful status. Every failure after spawn
/// kills and reaps the child; `kill_on_drop` stays the backstop.
#[expect(
    clippy::disallowed_types,
    reason = "This helper bounds output and custody for a native CLI child."
)]
pub async fn run_bounded(
    command: Command,
    cap: usize,
    deadline: Instant,
    labels: &BoundedReadLabels,
) -> Result<Vec<u8>> {
    read_bounded_stdout(command, cap, deadline, false)
        .await
        .map_err(|error| read_error(error, labels))
}

/// Run a bounded one-shot child and attach its redacted stderr tail on failure.
#[expect(
    clippy::disallowed_types,
    reason = "This helper bounds output and custody for a native CLI child."
)]
pub async fn run_bounded_with_stderr(
    command: Command,
    cap: usize,
    deadline: Instant,
    labels: &BoundedReadLabels,
    policy: &SecretPolicy,
) -> Result<Vec<u8>> {
    let (result, stderr) = read_bounded_output(command, cap, deadline, false, Some(policy)).await;
    result
        .map(|(stdout, _)| stdout)
        .map_err(|error| harness_diagnostic(read_error(error, labels), policy, stderr))
}

/// Outcome of one bounded one-shot child whose non-success status the
/// caller interprets itself: idempotent native deletes treat a "not
/// found" status as proven absence. Spawn, deadline and unreadable
/// failures still raise; only the exit status is returned, never raised.
pub struct BoundedChildStatus {
    /// Whether the child exited successfully.
    pub success: bool,
    /// Raw stdout bytes (within cap).
    pub stdout: Vec<u8>,
    /// Redacted stderr tail, present on every settled read.
    pub stderr: String,
}

/// Run a bounded one-shot child like [`run_bounded_with_stderr`], but
/// return the exit status instead of requiring success. Stderr is
/// captured on every path so the caller can classify refusal text.
#[expect(
    clippy::disallowed_types,
    reason = "This helper bounds output and custody for a native CLI child."
)]
pub async fn run_bounded_status(
    command: Command,
    cap: usize,
    deadline: Instant,
    labels: &BoundedReadLabels,
    policy: &SecretPolicy,
) -> Result<BoundedChildStatus> {
    let (result, stderr) = read_bounded_output(command, cap, deadline, true, Some(policy)).await;
    let (stdout, success) = result.map_err(|error| read_error(error, labels))?;
    Ok(BoundedChildStatus {
        success,
        stdout,
        stderr: stderr.map(|snapshot| snapshot.text).unwrap_or_default(),
    })
}

fn read_error(error: BoundedReadError, labels: &BoundedReadLabels) -> Error {
    match error {
        BoundedReadError::Spawn(_) => Error::new(ErrorCode::NativeSpawn, labels.start),
        BoundedReadError::Deadline => Error::new(ErrorCode::NativeSpawn, labels.deadline),
        BoundedReadError::Unreadable => Error::new(ErrorCode::NativeReadback, labels.unreadable),
        BoundedReadError::Status => Error::new(ErrorCode::NativeReadback, labels.status),
    }
}

#[derive(Debug)]
pub enum BoundedReadError {
    Spawn(std::io::Error),
    Deadline,
    Unreadable,
    Status,
}

/// Read one owned CLI's bounded output. Some read-only native queries encode
/// their authoritative status in stdout even when the process exits nonzero.
#[expect(
    clippy::disallowed_types,
    reason = "This helper reads bounded stdout from a native query child."
)]
pub async fn read_bounded_stdout(
    command: Command,
    cap: usize,
    deadline: Instant,
    accept_non_success: bool,
) -> std::result::Result<Vec<u8>, BoundedReadError> {
    read_bounded_output(command, cap, deadline, accept_non_success, None)
        .await
        .0
        .map(|(stdout, _)| stdout)
}

/// Grace for reaping a metadata reader child after the kill signal.
const KILL_GRACE: Duration = Duration::from_secs(2);

/// Best-effort kill plus bounded reap, reporting positive exit proof: true
/// only when the child's exit was actually reaped. `kill_on_drop` remains
/// the backstop if this future is itself cancelled.
///
/// Unix: the child must lead its own process group (one-shot spawns set
/// `process_group(0)`), so the group signal addresses only this family. The
/// group is signalled while the child is still unreaped, which anchors the
/// numeric PGID against reuse. Windows families are contained by the
/// caller's kill-on-close Job instead; this helper only signals the child.
pub async fn kill_and_reap(child: &mut tokio::process::Child) -> bool {
    // `start_kill` signals only; `kill` would already wait unboundedly for
    // exit (tokio `Child::kill` awaits `wait`), so the single bounded wait
    // below is the only blocking call in cleanup.
    kill_child_group(child);
    let _ = child.start_kill();
    let reaped = timeout(KILL_GRACE, child.wait())
        .await
        .is_ok_and(|wait| wait.is_ok());
    if !reaped {
        // The pid is still ours (unreaped), so signalling the group again
        // remains addressed at our family and catches grandchildren born
        // after the first signal.
        kill_child_group(child);
    }
    reaped
}

/// Signal the one-shot child's own process group. Best effort: an
/// already-exited child reports ESRCH, which needs no handling.
#[cfg(unix)]
#[allow(
    unsafe_code,
    reason = "One-shot group kill: pre-exec group leadership plus an unreaped pid anchors the target group."
)]
fn kill_child_group(child: &tokio::process::Child) {
    let Some(pid) = child.id() else {
        return;
    };
    let Ok(pgid) = libc::pid_t::try_from(pid) else {
        return;
    };
    if pgid <= 1 {
        // Never broadcast: a group id of 0 or 1 is not our one-shot family.
        return;
    }
    // SAFETY: kill takes no pointers; the pgid names our unreaped one-shot
    // child, which leads its own group, so no other family is signalled.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

/// Windows one-shot families die with the caller's kill-on-close Job; there
/// is no group signal to send here.
#[cfg(not(unix))]
fn kill_child_group(_child: &tokio::process::Child) {}

#[expect(
    clippy::disallowed_types,
    reason = "This helper owns the bounded native query process and its pipes."
)]
async fn read_bounded_output(
    mut command: Command,
    cap: usize,
    deadline: Instant,
    accept_non_success: bool,
    policy: Option<&SecretPolicy>,
) -> (
    std::result::Result<(Vec<u8>, bool), BoundedReadError>,
    Option<StderrSnapshot>,
) {
    let stderr = if policy.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    };
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        // The one-shot family gets its own group so kill_and_reap signals
        // grandchildren too; the group id equals the child's pid.
        command.process_group(0);
    }
    #[cfg(windows)]
    let (_oneshot_job, launched) = {
        hide_console(&mut command);
        match crate::native_transport::spawn_runtime_child(&mut command) {
            // The Runtime Job owns this child and its family.
            Some(result) => (
                None,
                result.map_err(|error| std::io::Error::other(error.to_string())),
            ),
            // CLI context: a private kill-on-close Job, held until the read
            // returns, so grandchildren die with the one-shot family.
            None => match oneshot_job::spawn_local_job_child(&mut command) {
                Ok((child, job)) => (Some(job), Ok(child)),
                Err(error) => (None, Err(error)),
            },
        }
    };
    #[cfg(not(windows))]
    let launched = command.spawn();
    let mut child = match launched {
        Ok(child) => child,
        Err(error) => return (Err(BoundedReadError::Spawn(error)), None),
    };
    let stderr = policy.and_then(|policy| {
        child
            .stderr
            .take()
            .map(|pipe| spawn_stderr(pipe, Arc::new(policy.clone())))
    });
    let result = read_child_stdout(&mut child, cap, deadline, accept_non_success).await;
    let stderr = match stderr {
        Some(stderr) if result.is_err() || accept_non_success => {
            Some(stderr.finish(deadline).await)
        }
        _ => None,
    };
    (result, stderr)
}

async fn read_child_stdout(
    child: &mut tokio::process::Child,
    cap: usize,
    deadline: Instant,
    accept_non_success: bool,
) -> std::result::Result<(Vec<u8>, bool), BoundedReadError> {
    let Some(mut stdout) = child.stdout.take() else {
        kill_and_reap(child).await;
        return Err(BoundedReadError::Unreadable);
    };
    let mut buffer = Vec::new();
    let read = async {
        let mut limited = (&mut stdout).take((cap + 1) as u64);
        limited.read_to_end(&mut buffer).await
    };
    match tokio::time::timeout_at(deadline, read).await {
        Err(_) => {
            kill_and_reap(child).await;
            return Err(BoundedReadError::Deadline);
        }
        Ok(Err(_)) => {
            kill_and_reap(child).await;
            return Err(BoundedReadError::Unreadable);
        }
        Ok(Ok(_)) => {}
    }
    if buffer.len() > cap {
        kill_and_reap(child).await;
        return Err(BoundedReadError::Unreadable);
    }
    let status = match tokio::time::timeout_at(deadline, child.wait()).await {
        Err(_) => {
            kill_and_reap(child).await;
            return Err(BoundedReadError::Deadline);
        }
        Ok(Err(_)) => {
            kill_and_reap(child).await;
            return Err(BoundedReadError::Unreadable);
        }
        Ok(Ok(status)) => status,
    };
    if !status.success() && !accept_non_success {
        return Err(BoundedReadError::Status);
    }
    Ok((buffer, status.success()))
}

/// Run one bounded one-shot child and decode its stdout as UTF-8, mapping
/// invalid bytes to the same unreadable readback error as an over-cap read.
#[expect(
    clippy::disallowed_types,
    reason = "This helper decodes the bounded output of a one-shot native CLI child."
)]
pub async fn run_bounded_utf8(
    command: Command,
    cap: usize,
    deadline: Instant,
    labels: &BoundedReadLabels,
) -> Result<String> {
    let bytes = run_bounded(command, cap, deadline, labels).await?;
    String::from_utf8(bytes).map_err(|_| Error::new(ErrorCode::NativeReadback, labels.unreadable))
}

/// Validate one model id line from a native catalogue: non-empty, at most
/// [`MAX_MODEL_ID_BYTES`] bytes, no controls and no whitespace. Pure
/// predicate; the caller owns its harness-specific error string.
pub fn valid_model_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_MODEL_ID_BYTES
        && !id.chars().any(char::is_control)
        && !id.chars().any(char::is_whitespace)
}

/// Maximum model id bytes, mirroring `MAX_HARNESS_MODEL_ID_BYTES` in Core.
pub const MAX_MODEL_ID_BYTES: usize = eliot_core::api::harness::MAX_HARNESS_MODEL_ID_BYTES;

/// One environment variable's value only when the name appears exactly
/// once (case-insensitive); duplicated names are ambiguous and read as
/// absent.
pub fn unique_environment_value<'a>(
    environment: &'a [(OsString, OsString)],
    name: &str,
) -> Option<&'a OsStr> {
    let mut matches = environment
        .iter()
        .filter(|(key, _)| key.to_string_lossy().eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_os_str());
    let value = matches.next()?;
    matches.next().is_none().then_some(value)
}

/// Resolve the Agent-bound Eliot data root from the launch environment for
/// one harness's worker MCP server. The MCP server itself still enforces
/// the identity with `--require-agent`; this preflight never falls back to
/// Owner auth. `identity_message` and `data_root_message` are the
/// harness's exact pinned `not_allowed` strings.
pub fn require_agent_mcp_root(
    environment: &[(OsString, OsString)],
    agent_id: &str,
    generation: i64,
    identity_message: &str,
    data_root_message: &str,
) -> Result<PathBuf> {
    let expected_generation = generation.to_string();
    let matches_agent = unique_environment_value(environment, "ELIOT_AGENT_ID")
        .and_then(OsStr::to_str)
        == Some(agent_id);
    let matches_generation = unique_environment_value(environment, "ELIOT_AGENT_GENERATION")
        .and_then(OsStr::to_str)
        == Some(expected_generation.as_str());
    let has_token = matches!(
        unique_environment_value(environment, "ELIOT_AGENT_TOKEN"),
        Some(token) if !token.is_empty()
    );
    if agent_id.trim().is_empty()
        || generation <= 0
        || !matches_agent
        || !matches_generation
        || !has_token
    {
        return Err(Error::new(ErrorCode::NotAllowed, identity_message));
    }
    unique_environment_value(environment, "ELIOT_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, data_root_message))
}

/// Name of the Agent-scoped worker Swarm MCP server: the per-session
/// `swarm mcp --require-agent` entry every harness offers its worker.
/// Distinct from the owner-side reserved names
/// (`eliot_core::SWARM_RESERVED_SERVER_NAMES`): this entry carries the
/// Agent identity, never the owner's.
pub const WORKER_SWARM_MCP_SERVER_NAME: &str = "eliot-swarm";

/// The Agent-scoped worker MCP argv tail after the executable:
/// `--data-dir <root> mcp --require-agent`. `--require-agent` fails closed
/// without the inherited Agent identity and never falls back to Owner auth.
pub fn worker_swarm_mcp_args(data_dir: &str) -> [String; 4] {
    [
        "--data-dir".to_owned(),
        data_dir.to_owned(),
        "mcp".to_owned(),
        "--require-agent".to_owned(),
    ]
}

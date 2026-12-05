//! Shared CLI/desktop startup using the same private daemon and readiness RPC.

use eliot_core::ErrorCode;
use std::path::Path;
use std::time::Duration;

use eliot_core::api::{DaemonStatusRequest, DaemonStatusResponse};
use eliot_core::{Error, FailureOrigin, Result};

use crate::DataDir;
pub use crate::data_dir::{check_acl_repair_target, repairable_data_dir_acl};
pub use crate::platform::daemon_now_ms;

/// Failure location for the daemon's validation of its startup config.
pub const CONFIG_STARTUP_LOCATION: &str = "daemon.start.config";
/// The refusal of a second daemon for a root another daemon already holds.
pub const ALREADY_RUNNING: &str = "daemon_already_running";

/// Codes of a start that may succeed when tried again: nothing answered yet,
/// the platform could not reach or spawn it, or another start holds the root.
/// Configuration, identity and safety refusals are not among them.
pub fn retryable(code: &str) -> bool {
    matches!(
        code,
        "unavailable" | "platform_io" | "data_dir_unavailable" | ALREADY_RUNNING
    )
}

/// Start the supplied Swarm executable only when no daemon is reachable.
/// Returns whether startup observed the daemon restore the root ACL.
pub async fn ensure_running(data_dir: &Path, swarm_executable: &Path) -> Result<bool> {
    // daemon.status is Owner-only. Use the same target-bound identity parser
    // as RPC calls so scoped Agent identities remain Agents and malformed role
    // context fails closed before this preflight.
    if !crate::client_is_owner(data_dir)? {
        return Ok(false);
    }

    let mut acl_problem = if cfg!(windows) {
        DataDir::open_existing(data_dir)
            .err()
            .filter(repairable_data_dir_acl)
    } else {
        None
    };
    match probe(data_dir).await {
        Ok(true) => return Ok(acl_problem.is_some()),
        Ok(false) => {}
        Err(error) if repairable_data_dir_acl(&error) => acl_problem = Some(error),
        Err(error) => return Err(error),
    }
    if crate::data_dir::read_only_stand_exists(data_dir)? {
        return Err(Error::new(
            ErrorCode::ReadOnlyStand,
            "a read-only Store stand cannot start a daemon",
        ));
    }
    let _startup = match startup_guard(data_dir, acl_problem.as_ref()) {
        Ok(guard) => guard,
        Err(error) if error.code == ErrorCode::OperatorBusy => {
            let deadline = tokio::time::Instant::now() + STARTUP_WAIT;
            loop {
                if daemon_ready(data_dir).await {
                    return Ok(acl_problem.is_some());
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(error);
                }
                pause_before_probe(deadline).await;
            }
        }
        Err(error) => return Err(error),
    };
    if acl_problem.is_none() && probe(data_dir).await? {
        return Ok(false);
    }
    let started = start_daemon_process(swarm_executable, data_dir).await?;
    let deadline = tokio::time::Instant::now() + STARTUP_WAIT;
    loop {
        if daemon_ready(data_dir).await {
            return Ok(acl_problem.is_some());
        }
        // Another start won this root (its lock or endpoint refused ours):
        // that daemon is the one to wait for, not a failure.
        if let Some(failure) = crate::daemon_failure_since(data_dir, started)
            .filter(|failure| failure.error_code != ALREADY_RUNNING)
        {
            // A concurrent successful start wins over a failure record read
            // at the same boundary.
            if daemon_ready(data_dir).await {
                return Ok(acl_problem.is_some());
            }
            let failure_code = ErrorCode::decode_wire(&failure.error_code).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidReply,
                    "daemon startup failure has an invalid error code",
                )
            })?;
            if let Some(message) = failure.config_diagnostic {
                return Err(Error::new(failure_code, message)
                    .with_where(CONFIG_STARTUP_LOCATION)
                    .with_origin(
                        FailureOrigin::Swarm,
                        "daemon configuration validation failed",
                    ));
            }
            return Err(Error::new(
                failure_code,
                "daemon startup failed; read private daemon diagnostics",
            ));
        }

        if tokio::time::Instant::now() >= deadline {
            if daemon_ready(data_dir).await {
                return Ok(acl_problem.is_some());
            }
            if acl_problem.is_some()
                && let Err(current) = DataDir::open_existing(data_dir)
            {
                return Err(current);
            }
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon did not become ready within 30 seconds",
            ));
        }
        pause_before_probe(deadline).await;
    }
}

/// Wait only when the root is owned by this user and has a repairable ACL
/// deviation. No credential, endpoint, or request is opened during the wait.
pub(crate) async fn open_client_data_dir(data_dir: &Path) -> Result<DataDir> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        match DataDir::open_existing(data_dir) {
            Err(mut error) if repairable_data_dir_acl(&error) => {
                if tokio::time::Instant::now() >= deadline {
                    // Windows startup hints use PowerShell single-quoted paths.
                    let command_path = data_dir.to_string_lossy().replace('\'', "''");
                    error.message.push_str(&format!(
                        ". The Owner can run `swarm --data-dir '{command_path}' daemon` to retry startup ACL repair"
                    ));
                    return Err(error);
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "Local IPC waits up to two seconds for the daemon to repair a checked root before opening credentials or the endpoint."
                )]
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

/// Warm-path liveness probe: confirm the recorded endpoint accepts a
/// connection without issuing an RPC. The dispatch that follows still
/// performs full authentication and peer verification, so skipping the
/// `daemon.status` preflight RPC here cannot weaken any security check;
/// this only decides whether a (re)start is needed.
async fn probe(data_dir: &Path) -> Result<bool> {
    let data_dir = match open_client_data_dir(data_dir).await {
        Ok(data_dir) => data_dir,
        Err(error) if error.code == ErrorCode::DataDirUnavailable => return Ok(false),
        Err(error) => return Err(error),
    };
    let Some(info) = data_dir.read_daemon_info()? else {
        return Ok(false);
    };
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    match tokio::time::timeout_at(until, crate::ipc::connect(&info.endpoint, until)).await {
        Ok(Ok(_)) => Ok(true),
        Ok(Err(error))
            if matches!(
                error.code.as_str(),
                "unavailable" | "platform_io" | "data_dir_unavailable"
            ) =>
        {
            Ok(false)
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Ok(false),
    }
}

/// Whether this data directory's daemon answers the Owner-only
/// `daemon.status`. `Ok(false)` means no daemon is reachable there (nothing
/// listens, or the root has no daemon yet): the case [`ensure_running`]
/// starts one for. Any other failure, such as a refused identity, is
/// returned as it is.
pub async fn reachable(data_dir: &Path) -> Result<bool> {
    match crate::client_call_typed::<_, DaemonStatusResponse>(
        data_dir,
        "daemon.status",
        &DaemonStatusRequest::default(),
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.code.as_str(),
                "unavailable" | "platform_io" | "data_dir_unavailable"
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

async fn daemon_ready(data_dir: &Path) -> bool {
    matches!(probe_status(data_dir).await, Ok(Ok(_)))
}

pub const STARTUP_WAIT: Duration = Duration::from_secs(30);
const STARTUP_POLL: Duration = Duration::from_millis(200);
pub const STARTUP_RPC_TIMEOUT: Duration = Duration::from_secs(2);

pub async fn probe_status(
    data_dir: &Path,
) -> std::result::Result<Result<DaemonStatusResponse>, tokio::time::error::Elapsed> {
    tokio::time::timeout(
        STARTUP_RPC_TIMEOUT,
        crate::client_call_typed(data_dir, "daemon.status", &DaemonStatusRequest::default()),
    )
    .await
}

pub async fn pause_before_probe(deadline: tokio::time::Instant) {
    #[expect(
        clippy::disallowed_methods,
        reason = "Owner startup polls daemon readiness within the caller's deadline."
    )]
    tokio::time::sleep(
        STARTUP_POLL.min(deadline.saturating_duration_since(tokio::time::Instant::now())),
    )
    .await;
}

/// Start the supplied Swarm executable and return the start time for diagnostics.
pub async fn start_daemon_process(executable: &Path, data_dir: &Path) -> Result<u128> {
    // Owner stop is acknowledged before the daemon releases its lock. Read the
    // recorded identity before the marker, which the next daemon clears before
    // publishing its own identity.
    if let Ok(Some(previous)) = crate::daemon_info(data_dir)
        && crate::owner_stopped(data_dir)
        && crate::daemon_alive(&previous)?
    {
        tokio::time::timeout(
            STARTUP_WAIT,
            crate::process::wait_for_daemon_exit(&previous),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Timeout,
                format!("daemon PID {} did not exit after Owner stop", previous.pid),
            )
        })?;
    }

    let started = daemon_now_ms();
    #[cfg(windows)]
    crate::platform::windows::start_background_daemon_executable(executable, data_dir)?;
    #[cfg(not(windows))]
    crate::start_detached_daemon(executable, data_dir)
        .map_err(|error| crate::io_error("start background daemon", error))?;
    Ok(started)
}

/// The separate operator transition fence coordinates with update and cleanup.
/// A missing root is left to the child's own startup/daemon lock.
#[cfg(windows)]
fn startup_guard(
    data_dir: &Path,
    acl_problem: Option<&Error>,
) -> Result<Option<std::os::windows::io::OwnedHandle>> {
    if let Some(problem) = acl_problem {
        check_acl_repair_target(data_dir, problem.clone())?;
    } else if let Err(error) = DataDir::open_existing(data_dir) {
        if error.code == ErrorCode::DataDirUnavailable {
            return Ok(None);
        }
        return Err(error);
    }
    crate::platform::windows::acquire_operator_event(data_dir).map(Some)
}

#[cfg(not(windows))]
fn startup_guard(data_dir: &Path, _: Option<&Error>) -> Result<Option<std::fs::File>> {
    match DataDir::open_existing(data_dir) {
        Ok(root) => crate::data_dir::lock_unix_operator(root.path(), false).map(Some),
        Err(error) if error.code == ErrorCode::DataDirUnavailable => Ok(None),
        Err(error) => Err(error),
    }
}

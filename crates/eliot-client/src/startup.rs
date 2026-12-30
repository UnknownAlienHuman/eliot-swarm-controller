//! Shared CLI/desktop startup using the same private daemon and readiness RPC.

use eliot_core::ErrorCode;
#[cfg(windows)]
use eliot_core::api::{WindowRequest, WindowResponse};
use std::path::Path;
use std::time::Duration;

use eliot_core::api::{Checked, DaemonStatusRequest, DaemonStatusResponse};
use eliot_core::{Error, FailureOrigin, Result};

pub use crate::data_dir::{check_acl_repair_target, repairable_data_dir_acl};
pub use crate::platform::daemon_now_ms;
use crate::{DaemonInfo, DataDir};

/// Failure location for the daemon's validation of its startup config.
pub const CONFIG_STARTUP_LOCATION: &str = "daemon.start.config";
/// The refusal of a second daemon for a root another daemon already holds.
pub const ALREADY_RUNNING: &str = "daemon_already_running";

/// Codes of a start that may succeed when tried again: nothing answered yet,
/// the platform could not reach or spawn it, or another start holds the root.
/// Configuration, identity and safety refusals are not among them.
pub fn retryable(code: &str) -> bool {
    unreachable_before_admission(code) || code == ALREADY_RUNNING
}

/// Whether the call never reached the daemon: nothing answered yet, or the
/// platform could not reach the endpoint or root.
pub(crate) fn unreachable_before_admission(code: &str) -> bool {
    matches!(code, "unavailable" | "platform_io" | "data_dir_unavailable")
}

#[cfg(windows)]
pub async fn window(data_dir: &Path, request: WindowRequest) -> Result<WindowResponse> {
    crate::client_call_typed(data_dir, "daemon.window", &request).await
}

#[cfg(windows)]
pub async fn open_window(data_dir: &Path, executable: &Path) -> Result<bool> {
    if !crate::client_is_owner(data_dir)? {
        return Err(Error::new(ErrorCode::NotAllowed, "Owner required"));
    }
    let mut repaired = false;
    loop {
        repaired |= start(data_dir, executable, true).await?;
        let Some(info) = crate::daemon_info(data_dir)? else {
            continue;
        };
        match window(data_dir, WindowRequest::Open).await {
            Ok(reply) if !reply.draining => return Ok(repaired),
            Ok(_) => {}
            Err(error) if error.code == ErrorCode::Unsupported => return Ok(repaired),
            Err(error) if !crate::owner_stopped(data_dir) && crate::daemon_alive(&info)? => {
                return Err(error);
            }
            Err(_) => {}
        }
        crate::process::wait_for_daemon_exit(&info).await;
    }
}

/// Start the supplied Swarm executable only when no daemon is reachable.
/// Returns whether startup observed the daemon restore the root ACL.
pub async fn ensure_running(data_dir: &Path, swarm_executable: &Path) -> Result<bool> {
    start(data_dir, swarm_executable, false).await
}

async fn start(data_dir: &Path, swarm_executable: &Path, desktop: bool) -> Result<bool> {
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
    let startup = match startup_guard(data_dir, acl_problem.as_ref()) {
        Ok(guard) => guard,
        Err(error) if error.code == ErrorCode::OperatorBusy => {
            let deadline = tokio::time::Instant::now() + startup_wait(data_dir)?;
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
    let (started, supervised) = start_daemon_process(swarm_executable, data_dir, desktop).await?;
    if supervised {
        // The supervisor needs the operator lock to start its selected image.
        drop(startup);
    }
    let deadline = tokio::time::Instant::now() + startup_wait(data_dir)?;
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
                if supervised {
                    "the installed daemon supervisor did not start the daemon within 30 seconds; run `swarm status` for the pending reason"
                } else {
                    "daemon did not become ready within 30 seconds"
                },
            ));
        }
        pause_before_probe(deadline).await;
    }
}

/// Wait only when the root is owned by this user, has a repairable ACL
/// deviation, and its own daemon still runs. No credential, endpoint, or
/// request is opened during the wait.
///
/// Bound: one full 1 s daemon check interval (acl_tick in
/// crates/eliot-daemon/src/daemon.rs) for a change that lands just after a
/// check, plus the repair (measured 1.4-2.1 s from change to record on
/// release 6e326cde), plus margin for a busy machine. A healthy root returns
/// on the first
/// check; a foreign root, a missing token, or a stopped daemon is refused
/// without waiting.
pub async fn open_client_data_dir(data_dir: &Path) -> Result<DataDir> {
    let problem = match DataDir::open_existing(data_dir) {
        Ok(root) => return Ok(root),
        Err(error) if repairable_data_dir_acl(&error) => error,
        Err(error) => return Err(error),
    };
    // Only this root's own daemon repairs its ACL, and only an initialized
    // root is ever repaired: refuse anything else at once, as fast as today.
    if check_acl_repair_target(data_dir, problem.clone()).is_err()
        || !client_daemon_running(data_dir)
    {
        return Err(problem);
    }
    let deadline = tokio::time::Instant::now()
        + crate::settings::load_client_settings(data_dir)?.acl_repair_wait();
    loop {
        match DataDir::open_existing(data_dir) {
            Err(error) if repairable_data_dir_acl(&error) => {
                // The daemon may stop mid-wait; a dead root is refused at
                // once instead of waiting out the clock.
                if !client_daemon_running(data_dir) {
                    return Err(error);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(error);
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "Local IPC waits up to six seconds for the daemon to repair a checked root before opening credentials or the endpoint."
                )]
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

/// Whether the recorded daemon process of this directory still runs. Reads
/// only the daemon metadata file: the root itself stays unopened, so an
/// unrepaired root is never trusted here. Unreadable metadata, or a process
/// the OS no longer knows, means no proven daemon, and the caller refuses
/// without waiting. This gates waiting only and grants nothing.
fn client_daemon_running(data_dir: &Path) -> bool {
    let bytes = match std::fs::read(data_dir.join(crate::data_dir::DAEMON_INFO_FILE)) {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };
    let info: DaemonInfo = match serde_json::from_slice(&bytes) {
        Ok(info) => info,
        Err(_) => return false,
    };
    crate::daemon_alive(&info).unwrap_or(false)
}

/// Warm-path liveness probe: confirm the recorded endpoint accepts a
/// connection without issuing an RPC. The dispatch that follows still
/// performs full authentication and peer verification, so skipping the
/// `daemon.status` preflight RPC here cannot weaken any security check;
/// this only decides whether a (re)start is needed.
async fn probe(data_dir: &Path) -> Result<bool> {
    // The startup path waits here for the live daemon first: a second
    // process must not repair the root and drop the grant list while the
    // live daemon still holds it. The caller records a surviving ACL error
    // as `acl_problem`.
    let data_dir = match open_client_data_dir(data_dir).await {
        Ok(data_dir) => data_dir,
        Err(error) if error.code == ErrorCode::DataDirUnavailable => return Ok(false),
        Err(error) => return Err(error),
    };
    let Some(info) = data_dir.read_daemon_info()? else {
        return Ok(false);
    };
    let until = tokio::time::Instant::now()
        + crate::settings::load_client_settings(data_dir.path())?.ipc_probe();
    match tokio::time::timeout_at(until, crate::ipc::connect(&info.endpoint, until)).await {
        Ok(Ok(_)) => Ok(true),
        Ok(Err(error)) if unreachable_before_admission(error.code.as_str()) => Ok(false),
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
    match status(data_dir).await {
        Ok(_) => Ok(true),
        Err(error) if unreachable_before_admission(error.code.as_str()) => Ok(false),
        Err(error) => Err(error),
    }
}

async fn daemon_ready(data_dir: &Path) -> bool {
    matches!(probe_status(data_dir).await, Ok(Ok(_)))
}

/// The original startup wait; the owner's current value is
/// `[client] startup_wait_secs`, read by [`startup_wait`].
pub const STARTUP_WAIT: Duration = Duration::from_secs(30);
const STARTUP_POLL: Duration = Duration::from_millis(200);
/// The original startup probe timeout; the owner's current value is
/// `[client] startup_rpc_timeout_secs`, read by [`startup_rpc_timeout`].
pub const STARTUP_RPC_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a client waits for a daemon it started to become ready:
/// the `[client] startup_wait_secs` value for this data directory.
pub fn startup_wait(data_dir: &Path) -> Result<Duration> {
    Ok(crate::settings::load_client_settings(data_dir)?.startup_wait())
}

/// How long one startup status probe may take:
/// the `[client] startup_rpc_timeout_secs` value for this data directory.
pub fn startup_rpc_timeout(data_dir: &Path) -> Result<Duration> {
    Ok(crate::settings::load_client_settings(data_dir)?.startup_rpc_timeout())
}

async fn status(data_dir: &Path) -> Result<DaemonStatusResponse> {
    crate::client_call_typed(
        data_dir,
        DaemonStatusRequest::METHOD,
        &DaemonStatusRequest::default(),
    )
    .await
}

pub async fn probe_status(
    data_dir: &Path,
) -> std::result::Result<Result<DaemonStatusResponse>, tokio::time::error::Elapsed> {
    // A starting daemon repairs the root before it publishes daemon.json, so a
    // repairable ACL error here means "not ready yet". Only the timeout ends
    // this wait: the caller owns the startup limit.
    let timeout = match startup_rpc_timeout(data_dir) {
        Ok(timeout) => timeout,
        Err(error) => return Ok(Err(error)),
    };
    tokio::time::timeout(timeout, async {
        loop {
            match status(data_dir).await {
                Err(error) if repairable_data_dir_acl(&error) => {
                    pause_before_probe(tokio::time::Instant::now() + STARTUP_POLL).await;
                }
                result => return result,
            }
        }
    })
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

fn supervisor_running(root: &Path) -> Result<bool> {
    let path = root.join(crate::data_dir::SUPERVISOR_LOCK);
    if crate::symlink_probe(&path, "inspect daemon supervisor lock")?.is_none() {
        return Ok(false);
    }
    crate::data_dir::validate_private_file(&path)?;
    let file = std::fs::File::open(path)
        .map_err(|error| crate::io_error("open daemon supervisor lock", error))?;
    match file.try_lock_shared() {
        Ok(()) => Ok(false),
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(std::fs::TryLockError::Error(error)) => {
            Err(crate::io_error("probe daemon supervisor lock", error))
        }
    }
}

/// Return the diagnostic start time and whether the supervisor owns startup.
pub async fn start_daemon_process(
    exe: &Path,
    data_dir: &Path,
    _desktop: bool,
) -> Result<(u128, bool)> {
    // Owner stop is acknowledged before the daemon releases its lock. Read the
    // recorded identity before the marker, which the next daemon clears before
    // publishing its own identity.
    if let Ok(Some(previous)) = crate::daemon_info(data_dir)
        && crate::owner_stopped(data_dir)
        && crate::daemon_alive(&previous)?
    {
        tokio::time::timeout(
            startup_wait(data_dir)?,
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
    let supervised = crate::symlink_probe(
        &data_dir.join(crate::data_dir::SUPERVISOR_IMAGE),
        "inspect installed daemon supervisor",
    )?
    .is_some();
    let action = if supervised {
        // After Owner stop the supervisor can still be reaping its child.
        let deadline = tokio::time::Instant::now() + startup_rpc_timeout(data_dir)?;
        while supervisor_running(data_dir)? {
            if !crate::owner_stopped(data_dir) || tokio::time::Instant::now() >= deadline {
                return Ok((started, true));
            }
            pause_before_probe(deadline).await;
        }
        // Concurrent starts still contend for the exclusive lock in the child.
        "run-scheduled-daemon"
    } else {
        "--foreground"
    };
    #[cfg(windows)]
    crate::platform::windows::start_background_daemon_executable(exe, data_dir, action, _desktop)?;
    #[cfg(not(windows))]
    crate::start_detached_daemon(exe, data_dir, action)
        .map_err(|error| crate::io_error("start background daemon", error))?;
    Ok((started, supervised))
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

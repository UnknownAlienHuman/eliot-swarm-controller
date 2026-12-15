//! Linux container supervisor for daemon and detached Runtime lifetimes.

#![allow(
    unsafe_code,
    reason = "Signals are restricted to the supervisor's own child."
)]

use super::super::data_dir::{
    DaemonRestartBudget, RestartManager, record_restart_failure, restart_failures,
};
use super::super::runtime_protocol::{Bootstrap, read_record, write_record};
use eliot_client::data_dir::{DaemonInfo, OWNER_STOP_FILE, read_existing_owner_token};
use eliot_core::{Error, ErrorCode, ProcessIdentity, Result, task_revision_digest};
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::fs;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Child;
#[expect(
    clippy::disallowed_types,
    reason = "The supervisor owns the daemon and detached Runtime subprocesses."
)]
use tokio::process::Command;

const MAX_ENVIRONMENT: usize = 256;
const MAX_RESTART_DELAY: Duration = Duration::from_secs(30);
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(20);
const SIGNAL_GRACE: Duration = Duration::from_secs(10);
const RUNTIME_CLEANUP_BOUND: Duration = Duration::from_secs(2);

struct RuntimeChild {
    child: Child,
    group: Option<super::ProcessGroupIdentity>,
    cleanup: Option<tokio::task::JoinHandle<()>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LaunchRequest {
    harness: String,
    workspace: Vec<u8>,
    environment: Vec<(Vec<u8>, Vec<u8>)>,
}

/// The updater's verified candidate, staged before the old daemon commits.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainerUpdate {
    pub attempt: String,
    pub binary: PathBuf,
    pub cwd: PathBuf,
    pub sha256: String,
    pub protocol: u8,
    pub store_schema: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Request {
    Launch(LaunchRequest),
    Commit {
        attempt: String,
    },
    Owner {
        credential: String,
        action: UpdateAction,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum UpdateAction {
    Stage {
        daemon: u32,
        update: ContainerUpdate,
    },
    Observe {
        attempt: String,
    },
    Accept {
        attempt: String,
    },
    VerifyRollback {
        attempt: String,
        previous_sha256: String,
    },
    Rollback {
        attempt: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous_sha256: Option<String>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UpdatePhase {
    Staged,
    Committed,
    Candidate(u32),
    Held,
}

struct Handoff {
    update: ContainerUpdate,
    phase: UpdatePhase,
}

/// Keep the container daemon replaceable while detached Runtime roots remain
/// direct children of this process.
pub async fn run(root: PathBuf, mcp_url: String) -> Result<()> {
    if effective_uid() == 0 {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "container supervisor refuses to run as root",
        ));
    }
    verify_pid1_parent()?;
    let root = fs::canonicalize(root)
        .map_err(|error| io_error("canonicalize supervisor data root", error))?;
    let address = socket_address(&root)?;
    let listener = std::os::unix::net::UnixListener::bind_addr(&address)
        .map_err(|error| io_error("bind Runtime launch socket", error))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| io_error("configure supervisor socket", error))?;
    let listener = UnixListener::from_std(listener)
        .map_err(|error| io_error("open supervisor socket", error))?;
    let self_birth =
        eliot_client::platform::linux_process::read_linux_process_stat(std::process::id())
            .map_err(|error| io_error("read supervisor birth identity", error))?
            .start_ticks;
    let mut executable =
        std::env::current_exe().map_err(|error| io_error("locate supervisor executable", error))?;
    let mut cwd = std::env::current_dir()
        .map_err(|error| io_error("locate supervisor working directory", error))?;
    let mut handoff: Option<Handoff> = None;
    let mut restart_budget = DaemonRestartBudget::default();
    let mut daemon: Option<Child> = None;
    let mut runtimes: Vec<RuntimeChild> = Vec::new();
    let mut retry_at = tokio::time::Instant::now();
    let mut restart_delay = Duration::from_millis(250);
    let mut stopping = false;
    let mut owner_stop_pending = false;
    let prior_owner_stop = owner_stop_marker(&root);
    let mut signal_stop_at = None;
    let mut poll = tokio::time::interval(Duration::from_millis(250));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|error| io_error("listen for supervisor termination", error))?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|error| io_error("listen for supervisor interrupt", error))?;

    loop {
        if daemon.is_none()
            && !stopping
            && !owner_stop_pending
            && signal_stop_at.is_none()
            && tokio::time::Instant::now() >= retry_at
            && handoff
                .as_ref()
                .is_none_or(|plan| plan.phase != UpdatePhase::Held)
        {
            let candidate = handoff
                .as_ref()
                .filter(|plan| plan.phase == UpdatePhase::Committed);
            let candidate_start = candidate.is_some();
            if !candidate_start {
                restart_budget.record_start();
            }
            let result = if let Some(plan) = candidate {
                let update = &plan.update;
                verify_candidate(update).and_then(|()| {
                    spawn_daemon(
                        &update.binary,
                        &update.cwd,
                        &root,
                        &mcp_url,
                        self_birth,
                        Some(&update.attempt),
                    )
                })
            } else {
                spawn_daemon(&executable, &cwd, &root, &mcp_url, self_birth, None)
            };
            match result {
                Ok(child) => {
                    if let Some(plan) = handoff
                        .as_mut()
                        .filter(|plan| plan.phase == UpdatePhase::Committed)
                    {
                        plan.phase = UpdatePhase::Candidate(child.id().ok_or_else(|| {
                            Error::new(
                                ErrorCode::ProcessIdentity,
                                "supervised update child has no PID",
                            )
                        })?);
                    }
                    daemon = Some(child);
                }
                Err(error) => {
                    if let Some(plan) = handoff
                        .as_mut()
                        .filter(|plan| plan.phase == UpdatePhase::Committed)
                    {
                        plan.phase = UpdatePhase::Held;
                    }
                    if !candidate_start
                        && !owner_stop_pending
                        && signal_stop_at.is_none()
                        && restart_budget.exhausted()
                    {
                        return daemon_restart_exhausted(&root);
                    }
                    eprintln!("Swarm supervisor could not start daemon: {error}");
                    retry_at = tokio::time::Instant::now() + restart_delay;
                    restart_delay = (restart_delay * 2).min(MAX_RESTART_DELAY);
                }
            }
        }

        tokio::select! {
            _ = sigterm.recv() => {
                signal_stop_at = Some(tokio::time::Instant::now());
                signal_daemon(&mut daemon, libc::SIGINT);
                if daemon.is_none() { stopping = true; }
            }
            _ = sigint.recv() => {
                signal_stop_at = Some(tokio::time::Instant::now());
                signal_daemon(&mut daemon, libc::SIGINT);
                if daemon.is_none() { stopping = true; }
            }
            _ = poll.tick() => {
                owner_stop_pending |= owner_stop_marker(&root)
                    .is_some_and(|marker| Some(marker) != prior_owner_stop);
                reap(&mut runtimes).await;
                if daemon.is_none() && owner_stop_pending {
                    stopping = true;
                }
                if let Some(child) = daemon.as_mut() {
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            daemon = None;
                            if !status.success() && !owner_stop_pending && signal_stop_at.is_none() {
                                let _ = record_restart_failure(&root, ulid::Ulid::generate(), RestartManager::UnexpectedExit);
                            }
                            let candidate_exit = matches!(
                                handoff.as_ref().map(|plan| plan.phase),
                                Some(UpdatePhase::Candidate(_))
                            );
                            match handoff.as_ref().map(|plan| plan.phase) {
                                Some(UpdatePhase::Staged) => handoff = None,
                                Some(UpdatePhase::Candidate(_)) => {
                                    if let Some(plan) = handoff.as_mut() {
                                        plan.phase = UpdatePhase::Held;
                                    }
                                }
                                _ => {}
                            }
                            if owner_stop_pending || signal_stop_at.is_some() {
                                stopping = true;
                            } else if !candidate_exit && restart_budget.exhausted() {
                                return daemon_restart_exhausted(&root);
                            } else {
                                retry_at = tokio::time::Instant::now() + restart_delay;
                                restart_delay = (restart_delay * 2).min(MAX_RESTART_DELAY);
                            }
                        }
                        Ok(None) => {}
                        Err(error) => return Err(io_error("observe supervised daemon", error)),
                    }
                }
                if let (Some(since), Some(child)) = (signal_stop_at, daemon.as_mut())
                    && tokio::time::Instant::now().duration_since(since) >= SIGNAL_GRACE
                {
                    let _ = child.start_kill();
                }
            }
            accepted = listener.accept(), if !stopping => {
                let (mut stream, _) = accepted.map_err(|error| io_error("accept supervisor request", error))?;
                if owner_stop_pending || signal_stop_at.is_some() {
                    continue;
                }
                let Ok(peer) = stream.peer_cred() else { continue; };
                if peer.uid() != effective_uid() { continue; }
                let daemon_pid = daemon.as_ref().and_then(Child::id);
                let peer_pid = peer.pid().and_then(|pid| u32::try_from(pid).ok());
                let from_daemon = daemon_pid.is_some() && daemon_pid == peer_pid;
                let Ok(Ok(request)) = tokio::time::timeout(Duration::from_secs(2), read_record(&mut stream)).await else { continue; };
                match request {
                    Request::Launch(request) if from_daemon => {
                        let active_binary = handoff.as_ref().filter(|plan| matches!(plan.phase, UpdatePhase::Candidate(_)))
                            .map_or(executable.as_path(), |plan| plan.update.binary.as_path());
                        if let Ok(Some(child)) =
                            launch_runtime(stream, request, std::process::id(), self_birth, &root, active_binary).await
                        {
                            runtimes.push(child);
                        }
                    }
                    Request::Commit { attempt } if from_daemon => {
                        if let Some(plan) = &mut handoff
                            && plan.phase == UpdatePhase::Staged
                            && plan.update.attempt == attempt
                        {
                            plan.phase = UpdatePhase::Committed;
                        }
                        let _ = write_record(&mut stream, &true).await;
                    }
                    Request::Owner { credential, action } if read_existing_owner_token(&root).is_ok_and(|token| token == credential) => {
                        let reply = match action {
                            UpdateAction::Stage { daemon: old, update } if daemon_pid == Some(old)
                                && handoff.as_ref().is_none_or(|plan| plan.phase == UpdatePhase::Staged) =>
                            {
                                verify_candidate(&update).map(|()| {
                                    handoff = Some(Handoff { update, phase: UpdatePhase::Staged });
                                    None
                                })
                            }
                            UpdateAction::Observe { attempt } => match handoff.as_ref().filter(|plan| plan.update.attempt == attempt).map(|plan| plan.phase) {
                                Some(UpdatePhase::Candidate(pid)) => Ok(Some(pid)),
                                Some(UpdatePhase::Committed | UpdatePhase::Staged) => Ok(None),
                                _ => Err(update_unconfirmed()),
                            },
                            UpdateAction::Accept { attempt } if handoff.as_ref().is_some_and(|plan|
                                plan.update.attempt == attempt && matches!(plan.phase, UpdatePhase::Candidate(pid) if daemon_pid == Some(pid))) =>
                            {
                                let update = handoff.take().expect("candidate was matched").update;
                                executable = update.binary;
                                cwd = update.cwd;
                                restart_delay = Duration::from_millis(250);
                                restart_budget = DaemonRestartBudget::default();
                                Ok(daemon_pid)
                            }
                            UpdateAction::VerifyRollback { attempt, previous_sha256 }
                                if daemon.is_none() && handoff.as_ref().is_some_and(|plan|
                                    plan.update.attempt == attempt && plan.phase == UpdatePhase::Held) =>
                            {
                                verify_rollback_executable(&executable, &previous_sha256).map(|()| None)
                            }
                            UpdateAction::Rollback { attempt, previous_sha256 } if daemon.is_none() && handoff.as_ref().is_some_and(|plan|
                                plan.update.attempt == attempt && plan.phase == UpdatePhase::Held) =>
                            {
                                let verified = previous_sha256.as_deref().map_or(Ok(()), |hash| {
                                    verify_rollback_executable(&executable, hash)
                                });
                                match verified.and_then(|()| spawn_daemon(&executable, &cwd, &root, &mcp_url, self_birth, None)) {
                                    Ok(child) => {
                                        let pid = child.id();
                                        daemon = Some(child);
                                        handoff = None;
                                        restart_delay = Duration::from_millis(250);
                                        restart_budget = DaemonRestartBudget::default();
                                        restart_budget.record_start();
                                        Ok(pid)
                                    }
                                    Err(error) => Err(error),
                                }
                            }
                            _ => Err(update_unconfirmed()),
                        };
                        let _ = write_record(&mut stream, &reply).await;
                    }
                    _ => {}
                }
            }
            _ = tokio::time::sleep_until(retry_at), if daemon.is_none() && !stopping && !owner_stop_pending && signal_stop_at.is_none() && handoff.as_ref().is_none_or(|plan| plan.phase != UpdatePhase::Held) => {}
        }

        if stopping {
            if let Some(mut child) = daemon.take() {
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
            // The durable owner-stop path is an explicit all-runtime stop.
            // Container shutdown itself also ends the PID namespace.
            for runtime in &mut runtimes {
                if let Some(group) = &runtime.group {
                    let _ = super::terminate_process_group(group);
                }
                let _ = runtime.child.start_kill();
            }
            // Namespace shutdown owns any group still unproven here.
            return Ok(());
        }
    }
}

/// Connect to the supervisor and return a verified Runtime root identity.
pub(crate) async fn start_runtime(
    root: &Path,
    workspace: &Path,
    env: Vec<(Vec<u8>, Vec<u8>)>,
    harness: &str,
) -> Result<(ProcessIdentity, UnixStream)> {
    let root = fs::canonicalize(root)
        .map_err(|error| io_error("canonicalize Runtime data root", error))?;
    let (supervisor_pid, supervisor_birth) = supervisor_identity_from_env()?;
    if !process_birth_matches(supervisor_pid, supervisor_birth)? {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "container supervisor identity changed",
        ));
    }
    let mut stream = UnixStream::connect_addr(&socket_address(&root)?.into())
        .await
        .map_err(|error| io_error("connect to container supervisor", error))?;
    let peer_pid = stream
        .peer_cred()
        .map_err(|error| io_error("read supervisor socket peer", error))?
        .pid()
        .and_then(|pid| u32::try_from(pid).ok());
    if peer_pid != Some(supervisor_pid) {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Runtime launch socket peer is not the authenticated supervisor",
        ));
    }
    if !process_birth_matches(supervisor_pid, supervisor_birth)? {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "container supervisor exited during Runtime launch",
        ));
    }
    let request = LaunchRequest {
        harness: harness.to_owned(),
        workspace: workspace.as_os_str().as_bytes().to_vec(),
        environment: env,
    };
    let identity: ProcessIdentity = tokio::time::timeout(LAUNCH_TIMEOUT, async {
        write_record(&mut stream, &Request::Launch(request)).await?;
        read_record(&mut stream).await
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Timeout, "container Runtime launch timed out"))??;
    if identity.pid == 0 || super::runtime::identity(identity.pid)? != identity {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "supervisor returned an invalid Runtime identity",
        ));
    }
    let stat = eliot_client::platform::linux_process::read_linux_process_stat(identity.pid)
        .map_err(|error| io_error("verify Runtime root identity", error))?;
    if stat.start_ticks != identity.start_time {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Runtime root birth time changed during launch",
        ));
    }
    Ok((identity, stream))
}

/// Release a Runtime after its start identity is durably committed by daemon.
pub(crate) async fn activate_runtime(
    stream: &mut UnixStream,
    nonce: &str,
    bootstrap: &Bootstrap,
) -> Result<()> {
    write_record(stream, &nonce).await?;
    bootstrap.send(stream).await?;
    Ok(())
}

/// Stage a compatible candidate only when the current daemon belongs to this supervisor.
pub async fn stage_container_update(
    root: &Path,
    old: &DaemonInfo,
    update: ContainerUpdate,
) -> Result<bool> {
    let Some(stream) = connect(root).await? else {
        return Ok(false);
    };
    let (peer, birth) = supervisor_peer(&stream)?;
    let daemon = eliot_client::platform::linux_process::read_linux_process_stat(old.pid)
        .map_err(|error| io_error("check current daemon's supervisor", error))?;
    if daemon.parent != peer
        || daemon.start_ticks != eliot_client::process::birth_time(old, "linux-start-ticks:")?
        || !eliot_client::process::daemon_alive(old)?
        || !process_birth_matches(peer, birth)?
    {
        return Err(update_unconfirmed());
    }
    owner_request(
        stream,
        root,
        UpdateAction::Stage {
            daemon: old.pid,
            update,
        },
    )
    .await?;
    Ok(true)
}

pub(crate) async fn commit_update(root: &Path, attempt: &str) -> Result<()> {
    let mut stream = connect(root).await?.ok_or_else(update_unconfirmed)?;
    let recorded = supervisor_identity_from_env()?;
    if supervisor_peer(&stream)? != recorded {
        return Err(update_unconfirmed());
    }
    tokio::time::timeout(LAUNCH_TIMEOUT, async {
        write_record(
            &mut stream,
            &Request::Commit {
                attempt: attempt.to_owned(),
            },
        )
        .await?;
        let _: bool = read_record(&mut stream).await?;
        Ok(())
    })
    .await
    .map_err(|_| update_unconfirmed())?
}

/// Wait for the committed candidate's PID before the usual daemon readiness check.
pub async fn supervised_update_pid(root: &Path, attempt: &str) -> Result<u32> {
    tokio::time::timeout(LAUNCH_TIMEOUT, async {
        loop {
            let action = UpdateAction::Observe {
                attempt: attempt.to_owned(),
            };
            if let Some(pid) = send_owner_request(root, action).await? {
                return Ok(pid);
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "The updater observes the original handoff until the readiness deadline."
            )]
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| update_unconfirmed())?
}

/// Make the ready candidate the supervisor's current executable.
pub async fn accept_container_update(root: &Path, attempt: &str) -> Result<()> {
    send_owner_request(
        root,
        UpdateAction::Accept {
            attempt: attempt.to_owned(),
        },
    )
    .await?
    .ok_or_else(update_unconfirmed)?;
    Ok(())
}

/// Attest the retained executable while the updater holds the offline Store lock.
pub async fn verify_container_rollback_release(
    root: &Path,
    attempt: &str,
    previous_sha256: &str,
) -> Result<()> {
    match send_owner_request(
        root,
        UpdateAction::VerifyRollback {
            attempt: attempt.to_owned(),
            previous_sha256: previous_sha256.to_owned(),
        },
    )
    .await?
    {
        None => Ok(()),
        Some(_) => Err(update_unconfirmed()),
    }
}

/// Restart the previous executable after the updater releases the restored Store.
pub async fn rollback_container_update(
    root: &Path,
    attempt: &str,
    previous_sha256: Option<&str>,
) -> Result<u32> {
    send_owner_request(
        root,
        UpdateAction::Rollback {
            attempt: attempt.to_owned(),
            previous_sha256: previous_sha256.map(str::to_owned),
        },
    )
    .await?
    .ok_or_else(update_unconfirmed)
}

fn verify_rollback_executable(executable: &Path, expected_sha256: &str) -> Result<()> {
    if !eliot_core::is_lowercase_hex(expected_sha256, 64)
        || crate::platform::binary_sha256(executable)? != expected_sha256
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "The retained container executable differs from the verified rollback release",
        ));
    }
    Ok(())
}

async fn send_owner_request(root: &Path, action: UpdateAction) -> Result<Option<u32>> {
    let stream = connect(root).await?.ok_or_else(update_unconfirmed)?;
    supervisor_peer(&stream)?;
    owner_request(stream, root, action).await
}

async fn owner_request(
    mut stream: UnixStream,
    root: &Path,
    action: UpdateAction,
) -> Result<Option<u32>> {
    let credential = read_existing_owner_token(root)?;
    tokio::time::timeout(LAUNCH_TIMEOUT, async {
        write_record(&mut stream, &Request::Owner { credential, action }).await?;
        read_record::<Result<Option<u32>>>(&mut stream).await?
    })
    .await
    .map_err(|_| update_unconfirmed())?
}

async fn connect(root: &Path) -> Result<Option<UnixStream>> {
    let root = fs::canonicalize(root)
        .map_err(|error| io_error("canonicalize supervisor socket data root", error))?;
    match UnixStream::connect_addr(&socket_address(&root)?.into()).await {
        Ok(stream) => Ok(Some(stream)),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(io_error("connect to container supervisor", error)),
    }
}

fn supervisor_peer(stream: &UnixStream) -> Result<(u32, u64)> {
    let peer = stream
        .peer_cred()
        .map_err(|error| io_error("read container supervisor peer", error))?;
    let pid = peer
        .pid()
        .and_then(|pid| u32::try_from(pid).ok())
        .filter(|pid| *pid > 0 && peer.uid() == effective_uid())
        .ok_or_else(update_unconfirmed)?;
    let stat = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("read supervisor identity", error))?;
    if (pid != 1 && stat.parent != 1) || stat.state == eliot_core::ProcessState::Exited {
        return Err(update_unconfirmed());
    }
    Ok((pid, stat.start_ticks))
}

fn verify_candidate(update: &ContainerUpdate) -> Result<()> {
    eliot_core::validate_command_id(&update.attempt)?;
    if update.protocol != 1 {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "candidate does not support the running container Runtime protocol",
        ));
    }
    if update.store_schema != eliot_store::Store::SCHEMA_VERSION {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "replace the container image to update its Store schema",
        ));
    }
    if !update.binary.is_absolute()
        || !update.cwd.is_absolute()
        || !update.cwd.is_dir()
        || crate::platform::binary_sha256(&update.binary)? != update.sha256
    {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "container update candidate identity changed",
        ));
    }
    Ok(())
}

fn daemon_restart_exhausted(root: &Path) -> Result<()> {
    let manager = RestartManager::ContainerSupervisor;
    // Retain one unresolved exhaustion identity across automatic restarts:
    // a persistent failure must not mint a new marker per container cycle.
    // Only a recovered daemon run imports (and clears) the record.
    let retained = restart_failures(root)
        .map(|records| records.iter().any(|record| record.manager == manager))
        .unwrap_or(false);
    if !retained {
        record_restart_failure(root, ulid::Ulid::generate(), manager)?;
    }
    Err(Error::new(ErrorCode::Internal, manager.reason()))
}

fn update_unconfirmed() -> Error {
    Error::new(
        ErrorCode::ProcessCustodyUnknown,
        "container supervisor could not confirm the update handoff; verify the supervised daemon before retrying",
    )
}

/// Return a child for the existing reaper when bootstrap succeeds or when
/// cleanup could not reap a failed launch. This is not a launch receipt.
async fn launch_runtime(
    mut stream: UnixStream,
    request: LaunchRequest,
    supervisor_pid: u32,
    supervisor_birth: u64,
    root: &Path,
    executable: &Path,
) -> Result<Option<RuntimeChild>> {
    let deadline = tokio::time::Instant::now() + LAUNCH_TIMEOUT;
    if request.environment.len() > MAX_ENVIRONMENT
        || request.workspace.is_empty()
        || !valid_harness(&request.harness)
    {
        return Ok(None);
    }
    let workspace = PathBuf::from(OsString::from_vec(request.workspace));
    if !workspace.is_absolute() || !workspace.is_dir() || !valid_environment(&request.environment) {
        return Ok(None);
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "The container supervisor owns the Runtime child."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "The container supervisor owns this Runtime child command."
    )]
    let mut command = Command::new(executable);
    command
        .arg("--data-dir")
        .arg(root)
        .arg("plugin")
        .arg("--crash-nonce-stdin")
        .arg("--detached-runtime")
        .arg(&request.harness)
        .current_dir(workspace)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (key, value) in request.environment {
        command.env(OsString::from_vec(key), OsString::from_vec(value));
    }
    command.env(
        "ELIOT_CONTAINER_SUPERVISOR",
        format!("{supervisor_pid}:{supervisor_birth}"),
    );
    command.process_group(0);
    command.kill_on_drop(true);
    if tokio::time::Instant::now() >= deadline {
        return Ok(None);
    }
    let mut child = command
        .spawn()
        .map_err(|error| io_error("spawn detached Runtime", error))?;
    let group = child
        .id()
        .and_then(|pid| super::capture_process_group_identity(pid).ok());
    let Some(pid) = child.id().filter(|_| group.is_some()) else {
        let _ = child.start_kill();
        return Ok(Some(RuntimeChild {
            child,
            group,
            cleanup: None,
        }));
    };
    let bootstrapped = tokio::time::timeout_at(
        deadline,
        forward_runtime_bootstrap(
            &mut stream,
            &mut child,
            pid,
            supervisor_pid,
            supervisor_birth,
        ),
    )
    .await;
    if !matches!(bootstrapped, Ok(Ok(true))) {
        if let Some(identity) = &group {
            let _ = super::terminate_process_group(identity);
        }
        let _ = child.start_kill();
    }
    // The supervisor's existing reaper owns the exact direct child, even on
    // failure. Leave its listener and restart polling free to run; this does
    // not report family closure or a successful launch to the daemon.
    Ok(Some(RuntimeChild {
        child,
        group,
        cleanup: None,
    }))
}

async fn forward_runtime_bootstrap(
    stream: &mut UnixStream,
    child: &mut Child,
    pid: u32,
    supervisor_pid: u32,
    supervisor_birth: u64,
) -> Result<bool> {
    let identity =
        super::runtime::supervised_child_identity(pid, supervisor_pid, supervisor_birth)?;
    write_record(stream, &identity).await?;
    let nonce = match read_record::<String>(stream).await {
        Ok(nonce) if !nonce.is_empty() && nonce.len() <= 256 => nonce,
        _ => return Ok(false),
    };
    let bootstrap: Bootstrap = match read_record(stream).await {
        Ok(bootstrap) => bootstrap,
        Err(_) => return Ok(false),
    };
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::new(ErrorCode::ProcessPipes, "Runtime stdin is unavailable"))?;
    let mut stdin = tokio::io::BufWriter::new(stdin);
    use tokio::io::AsyncWriteExt;
    stdin
        .write_all(nonce.as_bytes())
        .await
        .map_err(|error| io_error("forward Runtime crash nonce", error))?;
    stdin
        .write_all(b"\n")
        .await
        .map_err(|error| io_error("finish Runtime crash nonce", error))?;
    bootstrap.send(&mut stdin).await?;
    stdin
        .flush()
        .await
        .map_err(|error| io_error("flush Runtime bootstrap", error))?;
    Ok(true)
}

fn socket_address(root: &Path) -> Result<SocketAddr> {
    let digest = task_revision_digest(root.as_os_str().as_bytes());
    let name = format!("eliot-supervisor-launch-{}", &digest[..32]);
    SocketAddr::from_abstract_name(name.as_bytes())
        .map_err(|error| io_error("create Runtime abstract socket address", error))
}

fn supervisor_identity_from_env() -> Result<(u32, u64)> {
    let value = std::env::var("ELIOT_CONTAINER_SUPERVISOR").map_err(|_| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "container supervisor identity is unavailable",
        )
    })?;
    let (pid, birth) = value.split_once(':').ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "malformed container supervisor identity",
        )
    })?;
    let pid = pid.parse().ok().filter(|pid| *pid > 0).ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "invalid container supervisor PID",
        )
    })?;
    let birth = birth.parse().map_err(|_| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "invalid container supervisor birth time",
        )
    })?;
    Ok((pid, birth))
}

fn process_birth_matches(pid: u32, birth: u64) -> Result<bool> {
    match eliot_client::platform::linux_process::read_linux_process_stat(pid) {
        Ok(stat) => Ok(stat.start_ticks == birth && stat.state != eliot_core::ProcessState::Exited),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error("verify container supervisor identity", error)),
    }
}

fn verify_pid1_parent() -> Result<()> {
    let stat = eliot_client::platform::linux_process::read_linux_process_stat(std::process::id())
        .map_err(|error| io_error("read supervisor process ancestry", error))?;
    if stat.parent != 1 && std::process::id() != 1 {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "container supervisor must be PID 1 or a direct child of PID 1",
        ));
    }
    Ok(())
}

fn valid_environment(environment: &[(Vec<u8>, Vec<u8>)]) -> bool {
    let mut keys = std::collections::HashSet::new();
    environment.iter().all(|(key, value)| {
        !key.is_empty()
            && !key.contains(&b'=')
            && !key.contains(&0)
            && !value.contains(&0)
            && keys.insert(key)
    })
}

fn effective_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and returns the effective UID.
    unsafe { libc::geteuid() }
}

fn valid_harness(harness: &str) -> bool {
    !harness.is_empty()
        && harness.len() <= 32
        && harness
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

async fn reap(children: &mut Vec<RuntimeChild>) {
    let mut index = 0;
    while index < children.len() {
        let runtime = &mut children[index];
        if runtime
            .cleanup
            .as_ref()
            .is_some_and(|job| job.is_finished())
        {
            let cleanup = runtime.cleanup.take().expect("completed cleanup");
            if cleanup.await.is_ok() && matches!(runtime.child.try_wait(), Ok(Some(_))) {
                children.swap_remove(index);
                continue;
            }
        }
        if runtime.group.is_none() {
            runtime.group = runtime
                .child
                .id()
                .and_then(|pid| super::capture_process_group_identity(pid).ok());
        }
        if runtime.cleanup.is_none()
            && let Some(group) = runtime.group
            && matches!(
                super::process_group_leader_exited_unreaped(&group),
                Ok(true)
            )
        {
            // The Child pins the group through every scan. After the cleanup
            // window switch to observation only, keeping custody on error.
            runtime.cleanup = Some(tokio::spawn(async move {
                let until = tokio::time::Instant::now() + RUNTIME_CLEANUP_BOUND;
                let _ = super::terminate_process_group(&group);
                loop {
                    if matches!(
                        tokio::task::spawn_blocking(move || {
                            super::process_group_empty_except_leader(&group)
                        })
                        .await,
                        Ok(Ok(true))
                    ) {
                        return;
                    }
                    let delay = if tokio::time::Instant::now() < until {
                        Duration::from_millis(50)
                    } else {
                        RUNTIME_CLEANUP_BOUND
                    };
                    tokio::time::sleep_until(tokio::time::Instant::now() + delay).await;
                }
            }));
        }
        index += 1;
    }
}

fn spawn_daemon(
    executable: &Path,
    cwd: &Path,
    root: &Path,
    mcp_url: &str,
    identity_birth: u64,
    update_attempt: Option<&str>,
) -> Result<Child> {
    #[expect(
        clippy::disallowed_methods,
        reason = "The container supervisor owns the daemon child."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "The container supervisor owns this daemon child command."
    )]
    let mut command = Command::new(executable);
    command
        .arg("--data-dir")
        .arg(root)
        .arg("daemon")
        .arg("--foreground")
        .current_dir(cwd)
        .env(
            "ELIOT_CONTAINER_SUPERVISOR",
            format!("{}:{identity_birth}", std::process::id()),
        )
        .env("ELIOT_CONTAINER_MCP_URL", mcp_url)
        .stdin(Stdio::null());
    if let Some(attempt) = update_attempt {
        command.args(["--upgrade-attempt", attempt]);
    }
    command.process_group(0);
    command.kill_on_drop(true);
    command
        .spawn()
        .map_err(|error| io_error("spawn supervised daemon", error))
}

fn signal_daemon(daemon: &mut Option<Child>, signal: i32) {
    if let Some(pid) = daemon.as_ref().and_then(Child::id) {
        // SAFETY: signal only the PID returned by the owned direct Child.
        unsafe {
            libc::kill(pid as libc::pid_t, signal);
        }
    }
}

fn owner_stop_marker(root: &Path) -> Option<(u64, i64, i64)> {
    let marker = fs::metadata(root.join(OWNER_STOP_FILE)).ok()?;
    Some((marker.ino(), marker.mtime(), marker.mtime_nsec()))
}

fn io_error(action: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

pub(crate) mod retained;

#[cfg(any(windows, target_os = "linux"))]
use crate::daemon_process::wait_family_empty;
use crate::daemon_process::{ProgressReader, capture_bounded, watch_progress};
use crate::platform::{CustodyGuarantee, CustodyObserver, OwnedChild, custody::AgentSpawnError};
use eliot_core::ErrorCode;
use eliot_core::{Error, SecretPolicy, StderrSnapshot, limits::MAX_FRAME_BYTES};
use eliot_plugin::spawn_stderr;
use eliot_store::IntegrationCustody;
use std::{
    ffi::OsStr,
    io,
    process::ExitStatus,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Script process supervision transfers native commands through owned custody."
)]
use tokio::process::Command;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, ChildStdout},
    sync::watch,
    time::{Instant, timeout_at},
};

const CLEANUP_GRACE: Duration = Duration::from_secs(5);
pub(crate) const TASK_BASE_ENV: &str = "ELIOT_TASK_BASE";

#[cfg(windows)]
const LOCAL_BASE_ENVIRONMENT: &[&str] = &[
    "PATH",
    "PATHEXT",
    "SystemRoot",
    "SystemDrive",
    "WINDIR",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "HOME",
    "APPDATA",
    "LOCALAPPDATA",
    "COMSPEC",
];

#[cfg(unix)]
const LOCAL_BASE_ENVIRONMENT: &[&str] = &[
    "PATH", "HOME", "TMPDIR", "TMP", "TEMP", "USER", "LOGNAME", "LANG", "LC_ALL", "LC_CTYPE",
];

#[cfg(not(any(windows, unix)))]
const LOCAL_BASE_ENVIRONMENT: &[&str] = &[];

/// Only installed tools and the owner's platform paths, not daemon credentials.
#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "Constructs commands for the owned process runner."
)]
pub(crate) fn local_process_command(program: impl AsRef<OsStr>) -> eliot_core::Result<Command> {
    let mut command = Command::new(program);
    command.env_clear();
    for &name in LOCAL_BASE_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        } else if matches!(name, "SystemRoot" | "PATHEXT") {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Windows {name} is unavailable"),
            ));
        }
    }
    Ok(command)
}

#[derive(Debug)]
pub(crate) struct ProcessCapture {
    pub(crate) stdout: Vec<u8>,
    pub(crate) stdout_complete: bool,
    pub(crate) stderr: StderrSnapshot,
    pub(crate) status: ExitStatus,
    pub(crate) custody: CustodyGuarantee,
    pub(crate) check_stderr: Option<Vec<u8>>,
    pub(crate) check_executable: Option<String>,
}

impl ProcessCapture {
    pub(crate) fn custody_proven(&self) -> bool {
        #[cfg(windows)]
        return self.custody == CustodyGuarantee::Exact;
        #[cfg(not(windows))]
        return self.custody != CustodyGuarantee::Unknown;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessFailure {
    InputLimit,
    InvalidTimeout,
    Exit,
    Timeout,
    Cancelled,
    OutputLimit,
}

#[derive(Debug)]
pub(crate) enum ProcessOutcome {
    Completed(ProcessCapture),
    NotSpawned(Error),
    ProgramUnrunnable(Error),
    Failed {
        reason: ProcessFailure,
        capture: Option<ProcessCapture>,
    },
    Unknown {
        reason: &'static str,
        quiescent: bool,
    },
}

#[derive(Clone)]
enum IntegrationOwner {
    Command,
    Task,
    Resource,
    CheckpointSend { boot: String },
}

#[derive(Clone)]
pub(crate) struct IntegrationLease {
    store: crate::store_lock::StoreHandle,
    command_id: String,
    owner: IntegrationOwner,
    #[cfg(windows)]
    scratch_id: String,
}

impl IntegrationLease {
    pub(crate) fn for_record(
        store: &crate::store_lock::StoreHandle,
        record: &IntegrationCustody,
    ) -> Self {
        Self {
            store: Arc::clone(store),
            command_id: record.command_id.clone(),
            owner: IntegrationOwner::Command,
            #[cfg(windows)]
            scratch_id: record.scratch_id.clone(),
        }
    }

    pub(crate) fn for_task_step(store: &crate::store_lock::StoreHandle, id: &str) -> Self {
        Self {
            store: Arc::clone(store),
            command_id: id.to_owned(),
            owner: IntegrationOwner::Task,
            #[cfg(windows)]
            scratch_id: id.to_owned(),
        }
    }

    pub(crate) fn for_checkpoint_send(
        store: &crate::store_lock::StoreHandle,
        id: &str,
        boot: String,
    ) -> Self {
        Self {
            owner: IntegrationOwner::CheckpointSend { boot },
            ..Self::for_task_step(store, id)
        }
    }

    pub(crate) fn for_resource(store: &crate::store_lock::StoreHandle, id: &str) -> Self {
        Self {
            owner: IntegrationOwner::Resource,
            ..Self::for_task_step(store, id)
        }
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Integration custody receives a configured command from the owned process runner"
    )]
    pub(crate) async fn spawn(
        &self,
        command: tokio::process::Command,
    ) -> std::result::Result<OwnedChild, AgentSpawnError> {
        // An existing arm marker may describe an earlier, unproven spawn.
        let id = &self.command_id;
        let armed = self.store.write(|s, now| match &self.owner {
            IntegrationOwner::Task => s.arm_task_integration_sender(id),
            IntegrationOwner::Command => s.arm_integration_process(id),
            IntegrationOwner::CheckpointSend { boot } => s
                .arm_task_checkpoint_send(id, boot, now)?
                .then_some(())
                .ok_or_else(|| {
                    Error::new(ErrorCode::StaleSubject, "Checkpoint send lease changed")
                }),
            IntegrationOwner::Resource => s.bind_git_sender(id, true, None),
        });
        armed.map_err(AgentSpawnError::Uncertain)?;
        #[cfg(windows)]
        let spawn = OwnedChild::spawn_integration(command, &self.scratch_id, async |identity| {
            self.record_process(identity).await
        })
        .await;
        #[cfg(not(windows))]
        let spawn = spawn_process(command);
        if let IntegrationOwner::CheckpointSend { boot, .. } = &self.owner
            && matches!(
                &spawn,
                Err(AgentSpawnError::NotSpawned(_) | AgentSpawnError::ProgramUnrunnable(_))
            )
        {
            let reset = self
                .store
                .write(|s, now| s.reset_unspawned_task_checkpoint_send(&self.command_id, boot, now))
                .map_err(AgentSpawnError::Uncertain)?;
            if !reset {
                return Err(AgentSpawnError::Uncertain(Error::new(
                    ErrorCode::StaleSubject,
                    "Checkpoint no-spawn receipt changed",
                )));
            }
        }
        spawn
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn record_process(
        &self,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        let id = &self.command_id;
        self.store.write(|s, now| match &self.owner {
            IntegrationOwner::Task => s.record_task_integration_sender(id, process),
            IntegrationOwner::CheckpointSend { boot } => s
                .record_task_checkpoint_send_process(id, boot, process, now)?
                .then_some(())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleSubject,
                        "Checkpoint process receipt changed",
                    )
                }),
            IntegrationOwner::Command => s.record_integration_process(id, process),
            IntegrationOwner::Resource => s.bind_git_sender(id, true, Some(process)),
        })
    }

    pub(crate) async fn process_closed(&self) -> eliot_core::Result<()> {
        let id = &self.command_id;
        self.store.write(|s, _| match &self.owner {
            IntegrationOwner::Task => s.close_task_integration_sender(id),
            // Preserve sender birth until exact remote readback reconciles it.
            IntegrationOwner::CheckpointSend { .. } => Ok(()),
            IntegrationOwner::Command => s.clear_integration_process(id),
            IntegrationOwner::Resource => s.bind_git_sender(id, false, None),
        })
    }
}

#[derive(Clone)]
pub(crate) enum ProcessLease {
    Integration(IntegrationLease),
    Check {
        store: crate::store_lock::StoreHandle,
        run: Box<eliot_store::TaskCheckRun>,
    },
}

#[cfg(target_os = "linux")]
impl ProcessLease {
    async fn record_process(
        &self,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        match self {
            Self::Integration(lease) => lease.record_process(process).await,
            Self::Check { store, run } => store
                .admission()
                .await
                .write(|s, _| s.record_check_process(run, process)),
        }
    }
}

/// Long-lived services and native readers take over the live pipes themselves.
#[expect(
    clippy::disallowed_types,
    reason = "Transfer a prepared command into process custody."
)]
pub(crate) fn spawn_process(mut command: Command) -> Result<OwnedChild, AgentSpawnError> {
    command.kill_on_drop(true);
    OwnedChild::spawn_report(command)
}

pub(crate) type GitStdout = ProgressReader<ChildStdout>;

pub(crate) struct GitProcess<'a> {
    child: OwnedChild,
    input: Option<&'a [u8]>,
    pub(crate) observer: Option<CustodyObserver>,
}

pub(crate) struct GitCapture<T> {
    pub(crate) result: eliot_core::Result<(ExitStatus, T, Vec<u8>)>,
    // Absence proves that cleanup settled, including on cancellation or an I/O error.
    pub(crate) quiescence_class: Option<&'static str>,
}

pub(crate) async fn git_output(
    reader: impl AsyncRead + Unpin,
    cap: usize,
    stream: &'static str,
) -> eliot_core::Result<Vec<u8>> {
    let capture = capture_bounded(reader, cap, 8192)
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Git output capture failed"))?;
    if capture.exceeded {
        return Err(Error::new(
            ErrorCode::OutputTooLarge,
            "Git output exceeded the process capture bound",
        )
        .with_where(stream));
    }
    Ok(capture.bytes)
}

#[cfg(any(windows, target_os = "linux"))]
#[derive(Clone, Copy)]
pub(crate) enum CheckpointRefEffect {
    Pin,
    Release,
}

impl GitProcess<'static> {
    /// The checkpoint uses the existing named Git Job/process group, but
    /// records its exact pin phase before the child may consume input.
    #[cfg(any(windows, target_os = "linux"))]
    #[expect(
        clippy::disallowed_types,
        reason = "The admitted Git pin enters existing integration custody."
    )]
    pub(crate) async fn start_checkpoint_ref(
        mut command: Command,
        store: &crate::store_lock::StoreHandle,
        id: &str,
        boot: &str,
        effect: CheckpointRefEffect,
    ) -> eliot_core::Result<(Self, eliot_core::ProcessIdentity)> {
        let rejected = || Error::new(ErrorCode::StaleSubject, "Checkpoint pin lease changed");
        let armed = match effect {
            CheckpointRefEffect::Pin => {
                store.write(|s, now| s.arm_checkpoint_pin(id, boot, now))?
            }
            CheckpointRefEffect::Release => {
                store.write(|s, now| s.arm_task_checkpoint_release(id, boot, now))?
            }
        };
        if !armed {
            return Err(rejected());
        }
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let record = async |identity: &eliot_core::ProcessIdentity| {
            let recorded = match effect {
                CheckpointRefEffect::Pin => store
                    .write(|s, now| s.record_checkpoint_pin_process(id, boot, identity, now))?,
                CheckpointRefEffect::Release => store.write(|s, now| {
                    s.record_task_checkpoint_release_process(id, boot, identity, now)
                })?,
            };
            recorded.then_some(()).ok_or_else(rejected)
        };
        #[cfg(windows)]
        let spawn = OwnedChild::spawn_integration(command, id, record).await;
        #[cfg(target_os = "linux")]
        let spawn = spawn_process(command);
        let mut child = match spawn {
            Ok(child) => child,
            Err(AgentSpawnError::NotSpawned(error) | AgentSpawnError::ProgramUnrunnable(error)) => {
                let settled = match effect {
                    CheckpointRefEffect::Pin => {
                        store.write(|s, now| s.refuse_checkpoint_pin(id, boot, None, now))?
                    }
                    CheckpointRefEffect::Release => store
                        .write(|s, now| s.reset_unspawned_task_checkpoint_release(id, boot, now))?,
                };
                if !settled {
                    return Err(rejected());
                }
                return Err(error);
            }
            Err(AgentSpawnError::Uncertain(error)) => return Err(error),
        };
        let observer = child.observer().ok();
        let identity = match child.root_process_identity() {
            Ok(identity) => identity,
            Err(error) => {
                terminate_and_wait(&mut child).await;
                return Err(error);
            }
        };
        #[cfg(target_os = "linux")]
        if let Err(error) = record(&identity).await {
            terminate_and_wait(&mut child).await;
            return Err(error);
        }
        Ok((
            Self {
                child,
                input: None,
                observer,
            },
            identity,
        ))
    }
}

impl<'a> GitProcess<'a> {
    #[expect(
        clippy::disallowed_types,
        reason = "Git probes require a fenced leaf unless helpers were admitted."
    )]
    pub(crate) fn start(
        mut command: Command,
        allow_helpers: bool,
        input: Option<&'a [u8]>,
    ) -> eliot_core::Result<Self> {
        command
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let child = if allow_helpers {
            OwnedChild::spawn(command)?
        } else {
            OwnedChild::spawn_leaf(command).map_err(|error| {
                if error.code == ErrorCode::Unavailable {
                    Error::new(ErrorCode::GitLeafFenceUnavailable, *error.message)
                } else {
                    error
                }
            })?
        };
        let observer = child.observer().ok();
        Ok(Self {
            child,
            observer,
            input,
        })
    }

    pub(crate) async fn workspace(
        &mut self,
        deadline: Instant,
        cancellation: Option<&mut watch::Receiver<bool>>,
    ) -> GitCapture<Vec<u8>> {
        const LIMIT: usize = 128 * 1024;
        self.capture(
            Some(deadline),
            cancellation,
            LIMIT,
            CLEANUP_GRACE,
            |stdout| git_output(stdout, LIMIT, "git.stdout"),
        )
        .await
    }

    pub(crate) async fn capture<T, F: Future<Output = eliot_core::Result<T>>>(
        &mut self,
        deadline: Option<Instant>,
        cancellation: Option<&mut watch::Receiver<bool>>,
        stderr_limit: usize,
        grace: Duration,
        read: impl FnOnce(GitStdout) -> F,
    ) -> GitCapture<T> {
        let input = self.input;
        self.capture_protocol(
            deadline,
            cancellation,
            stderr_limit,
            grace,
            |stdin, stdout| async move {
                let write = async move {
                    if let Some(bytes) = input {
                        let mut pipe = stdin.ok_or_else(|| {
                            Error::new(ErrorCode::ProcessPipes, "Git stdin is unavailable")
                        })?;
                        pipe.write_all(bytes)
                            .await
                            .map_err(|_| Error::new(ErrorCode::Unavailable, "Git stdin failed"))?;
                        pipe.shutdown().await.map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "Git stdin close failed")
                        })?;
                    }
                    Ok(())
                };
                let (out, ()) = tokio::try_join!(read(stdout), write)?;
                Ok(out)
            },
        )
        .await
    }

    /// Use the same leaf supervision for protocols that need to read an
    /// acknowledgement before supplying the rest of their bounded input.
    pub(crate) async fn capture_protocol<T, F: Future<Output = eliot_core::Result<T>>>(
        &mut self,
        deadline: Option<Instant>,
        cancellation: Option<&mut watch::Receiver<bool>>,
        stderr_limit: usize,
        grace: Duration,
        exchange: impl FnOnce(Option<ChildStdin>, GitStdout) -> F,
    ) -> GitCapture<T> {
        let counter = deadline.is_none().then(|| Arc::new(AtomicU64::new(0)));
        let progress = watch_progress(
            self.observer.clone(),
            self.child.pid(),
            counter.clone(),
            None,
        );
        let stdin = self.child.take_stdin();
        let stdout = self.child.take_stdout();
        let stderr = self.child.take_stderr();
        let pipes = async move {
            let missing = || Error::new(ErrorCode::ProcessPipes, "Git pipes are unavailable");
            tokio::try_join!(
                exchange(
                    stdin,
                    ProgressReader(stdout.ok_or_else(missing)?, counter.clone())
                ),
                git_output(
                    ProgressReader(stderr.ok_or_else(missing)?, counter),
                    stderr_limit,
                    "git.stderr"
                )
            )
        };
        match supervise(
            &mut self.child,
            pipes,
            deadline,
            cancellation,
            progress,
            Some(grace),
            false,
        )
        .await
        {
            Ok((status, (out, err))) => GitCapture {
                result: Ok((status, out, err)),
                quiescence_class: None,
            },
            Err(error) => GitCapture {
                quiescence_class: (error.code == ErrorCode::ProcessCustodyUnknown)
                    .then_some("timeout"),
                result: Err(error),
            },
        }
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "Record workspace custody before allowing the Task Git mutator to proceed."
)]
pub(crate) async fn run_workspace_mutator(
    mut command: Command,
    #[cfg(windows)] start: &str,
    #[cfg(any(windows, target_os = "linux"))] record: impl AsyncFnOnce(
        &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()>,
    timeout: Duration,
) -> eliot_core::Result<()> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    let spawn = OwnedChild::spawn_integration(command, start, record).await;
    #[cfg(not(windows))]
    let spawn = spawn_process(command);
    let mut child = spawn.map_err(AgentSpawnError::into_error)?;
    #[cfg(target_os = "linux")]
    {
        let identity = child.linux_root_identity().ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "git worktree add process is unavailable",
            )
        })?;
        if let Err(error) = record(&identity).await {
            terminate_and_wait(&mut child).await;
            return Err(error);
        }
    }
    let (status, ()) = supervise(
        &mut child,
        std::future::ready(Ok(())),
        Some(Instant::now() + timeout),
        None,
        std::future::pending(),
        Some(CLEANUP_GRACE),
        false,
    )
    .await?;
    if status.success() {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Failed,
            format!("git worktree add failed ({status})"),
        ))
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "The integration runner transfers commands and exact ref transactions to durable custody."
)]
pub(crate) async fn run_integration_process_with_input(
    command: Command,
    stdin: Vec<u8>,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> ProcessOutcome {
    run_check_process(
        command,
        stdin,
        policy,
        cancellation,
        Some(ProcessLease::Integration(lease)),
        None,
    )
    .await
}

#[expect(
    clippy::disallowed_types,
    reason = "Local checks run in the same owned process supervisor."
)]
pub(crate) async fn run_check_process(
    command: Command,
    stdin: Vec<u8>,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
    timeout: Option<Duration>,
) -> ProcessOutcome {
    let failed = |reason| ProcessOutcome::Failed {
        reason,
        capture: None,
    };
    if stdin.len() > MAX_FRAME_BYTES {
        return failed(ProcessFailure::InputLimit);
    }
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    if timeout.is_some_and(|d| d.is_zero() || deadline.is_none()) {
        return failed(ProcessFailure::InvalidTimeout);
    }
    if *cancellation.borrow() || cancellation.has_changed().is_err() {
        return failed(ProcessFailure::Cancelled);
    }

    let integration = match &lease {
        Some(ProcessLease::Integration(lease)) => Some(lease.clone()),
        _ => None,
    };
    // Keep process ownership alive if the caller drops this future.
    // Git and checks only report lost progress, without imposing a deadline.
    let outcome = match tokio::spawn(run_owned_process_inner(
        command,
        stdin,
        deadline,
        policy,
        cancellation,
        lease,
    ))
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => ProcessOutcome::Unknown {
            reason: "Process supervisor stopped",
            quiescent: false,
        },
    };
    if let Some(lease) = integration
        && crate::git_integration::process_quiescent(&outcome)
        && lease.process_closed().await.is_err()
    {
        return ProcessOutcome::Unknown {
            reason: "Process supervisor stopped",
            quiescent: false,
        };
    }
    outcome
}

#[expect(
    clippy::disallowed_types,
    reason = "Runs the configured command in the owned Job or process group."
)]
async fn run_owned_process_inner(
    mut command: Command,
    input: Vec<u8>,
    deadline: Option<Instant>,
    policy: Arc<SecretPolicy>,
    mut cancel: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
) -> ProcessOutcome {
    use ProcessOutcome::*;
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let spawn = match &lease {
        Some(ProcessLease::Integration(lease)) => lease.spawn(command).await,
        _ => spawn_process(command),
    };
    let mut child = match spawn {
        Ok(child) => child,
        Err(AgentSpawnError::NotSpawned(e)) => return NotSpawned(e),
        Err(AgentSpawnError::ProgramUnrunnable(e)) => return ProgramUnrunnable(e),
        Err(AgentSpawnError::Uncertain(_)) => {
            return Unknown {
                reason: "Process start could not be confirmed",
                quiescent: false,
            };
        }
    };
    #[cfg(target_os = "linux")]
    if let Some(lease) = &lease
        && let Some(identity) = child.linux_root_identity()
        && lease.record_process(&identity).await.is_err()
    {
        return Unknown {
            reason: "Could not record process group",
            quiescent: terminate_and_wait(&mut child).await,
        };
    }
    let check = match &lease {
        Some(ProcessLease::Check { store, run }) => Some((store, run.as_ref())),
        _ => None,
    };
    let limit = check.map(|(_, run)| run.output_limit);
    #[cfg(windows)]
    let check_executable = limit.and_then(|_| child.resolved_executable_path());
    #[cfg(not(windows))]
    let check_executable = None;
    let custody = child.guarantee();
    let counter = deadline.is_none().then(|| Arc::new(AtomicU64::new(0)));
    let progress = watch_progress(child.observer().ok(), child.pid(), counter.clone(), check);
    let monitor = async {
        let Some((store, run)) = check else {
            return progress.await;
        };
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tokio::pin!(progress);
        loop {
            tokio::select! {
                _ = &mut progress => return,
                _ = tick.tick() => {
                    if !matches!(store.read(|s| s.task_check_is_current(run)), Ok(true)) {
                        return;
                    }
                }
            }
        }
    };
    let mut stdin = child.take_stdin().expect("piped stdin");
    let stdout = ProgressReader(child.take_stdout().expect("piped stdout"), counter.clone());
    let stderr = ProgressReader(child.take_stderr().expect("piped stderr"), counter);
    let mut diagnostics = None;
    let mut out = Vec::new();
    let mut err = None;
    let pipes = async {
        let write = async move {
            stdin
                .write_all(&input)
                .await
                .map_err(|_| Error::new(ErrorCode::ProcessPipes, "Process stdin failed"))
        };
        let read = async {
            if let Some(limit) = limit {
                let remaining = AtomicU64::new(limit);
                let (stdout, stderr) = tokio::try_join!(
                    capture_check_pipe(stdout, &remaining),
                    capture_check_pipe(stderr, &remaining)
                )
                .map_err(|e| {
                    if e.kind() == io::ErrorKind::FileTooLarge {
                        Error::new(ErrorCode::OutputTooLarge, "Check output limit exceeded")
                    } else {
                        Error::new(ErrorCode::ProcessPipes, "Check output failed")
                    }
                })?;
                out = stdout;
                err = Some(stderr);
            } else {
                diagnostics = Some(spawn_stderr(stderr, policy));
                let capture = capture_bounded(stdout, MAX_FRAME_BYTES, 8192)
                    .await
                    .map_err(|_| Error::new(ErrorCode::ProcessPipes, "Process stdout failed"))?;
                out = capture.bytes;
                if capture.exceeded {
                    return Err(Error::new(
                        ErrorCode::OutputTooLarge,
                        "Process output limit exceeded",
                    ));
                }
            }
            Ok(())
        };
        tokio::try_join!(write, read)?;
        Ok(())
    };
    let result = supervise(
        &mut child,
        pipes,
        deadline,
        Some(&mut cancel),
        monitor,
        limit.map(|_| CLEANUP_GRACE),
        limit.is_some(),
    )
    .await;
    let stderr = match diagnostics {
        Some(capture) => capture.finish(Instant::now() + CLEANUP_GRACE).await,
        None => StderrSnapshot::default(),
    };
    let capture = |status, stdout_complete| ProcessCapture {
        status,
        stdout: out,
        stderr,
        stdout_complete,
        custody,
        check_stderr: err,
        check_executable,
    };
    match result {
        Ok((status, ())) if status.success() => Completed(capture(status, true)),
        Ok((status, ())) => Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture(status, true)),
        },
        Err(error) if error.code == ErrorCode::ProcessCustodyUnknown => Unknown {
            reason: "Process family did not exit",
            quiescent: false,
        },
        Err(error) => {
            let reason = match error.code {
                ErrorCode::OutputTooLarge => ProcessFailure::OutputLimit,
                ErrorCode::Cancelled => ProcessFailure::Cancelled,
                ErrorCode::Timeout => ProcessFailure::Timeout,
                _ => {
                    return Unknown {
                        reason: "Process I/O or exit failed",
                        quiescent: true,
                    };
                }
            };
            let capture = if reason == ProcessFailure::OutputLimit && limit.is_none() {
                child.wait().await.ok().map(|status| capture(status, false))
            } else {
                None
            };
            Failed { reason, capture }
        }
    }
}

async fn capture_check_pipe(
    mut input: impl AsyncRead + Unpin,
    remaining: &AtomicU64,
) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let len = input.read(&mut chunk).await?;
        if len == 0 {
            return Ok(bytes);
        }
        remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(len as u64)
            })
            .map_err(|_| io::Error::from(io::ErrorKind::FileTooLarge))?;
        bytes.try_reserve(len).map_err(io::Error::other)?;
        bytes.extend_from_slice(&chunk[..len]);
    }
}

/// Read the pipes while the command and its descendants run. On Linux the
/// unreaped leader pins the group until the last signal.
async fn supervise<T>(
    child: &mut OwnedChild,
    pipes: impl Future<Output = eliot_core::Result<T>>,
    deadline: Option<Instant>,
    cancellation: Option<&mut watch::Receiver<bool>>,
    progress: impl Future<Output = ()>,
    grace: Option<Duration>,
    check: bool,
) -> eliot_core::Result<(ExitStatus, T)> {
    let run = async {
        #[cfg(not(windows))]
        if child.guarantee() == CustodyGuarantee::Unknown {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "Process family unavailable",
            ));
        }
        let root = async {
            #[cfg(target_os = "linux")]
            child.wait_exit_unreaped().await?;
            #[cfg(not(target_os = "linux"))]
            child.wait().await?;
            // A helper can hold a pipe open after the check exits.
            if check && !wait_empty(child, Some(CLEANUP_GRACE)).await? {
                child.terminate()?;
            }
            Ok(())
        };
        let ((), output) = tokio::try_join!(root, pipes)?;
        if !wait_empty(child, grace).await? {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "Process family did not exit",
            ));
        }
        let status = child.wait().await?;
        Ok((status, output))
    };
    let result = tokio::select! {
        biased;
        _ = async { let _ = cancellation.unwrap().wait_for(|stop| *stop).await; }, if cancellation.is_some() =>
            Err(Error::new(ErrorCode::Cancelled, "Process cancelled")),
        _ = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() =>
            Err(Error::new(ErrorCode::Timeout, "Process timed out")),
        _ = progress, if deadline.is_none() => Err(Error::new(ErrorCode::Cancelled, "Check stopped")),
        result = run => result,
    };
    if result.is_err() && !terminate_and_wait(child).await {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "Could not stop process family",
        ));
    }
    result
}

async fn wait_empty(child: &mut OwnedChild, grace: Option<Duration>) -> eliot_core::Result<bool> {
    #[cfg(any(windows, target_os = "linux"))]
    loop {
        let empty = wait_family_empty(child, grace.unwrap_or(CLEANUP_GRACE)).await?;
        if empty || grace.is_some() {
            return Ok(empty);
        }
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (child, grace);
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "Process supervision is unsupported",
        ))
    }
}

async fn terminate_and_wait(child: &mut OwnedChild) -> bool {
    let _ = child.terminate();
    let settle = async {
        #[cfg(target_os = "linux")]
        child.wait_exit_unreaped().await?;
        let empty = wait_empty(child, Some(CLEANUP_GRACE)).await?;
        child.wait().await?;
        Ok::<_, Error>(empty)
    };
    matches!(
        timeout_at(Instant::now() + CLEANUP_GRACE, settle).await,
        Ok(Ok(true))
    )
}

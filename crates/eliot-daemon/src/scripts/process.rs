pub(crate) mod retained;

#[cfg(any(windows, target_os = "linux"))]
use crate::daemon_process::wait_family_empty;
use crate::daemon_process::{
    BoundedCapture, CheckStallEvidence, ProgressReader, capture_bounded, watch_progress,
};
use crate::platform::{CustodyGuarantee, CustodyObserver, OwnedChild, custody::AgentSpawnError};
use eliot_core::ErrorCode;
use eliot_core::{Error, SecretPolicy, StderrSnapshot, limits::MAX_FRAME_BYTES};
use eliot_plugin::{StderrCapture, spawn_stderr};
use eliot_store::IntegrationCustody;
use std::{
    ffi::{OsStr, OsString},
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
    task::JoinHandle,
    time::{Instant, sleep_until, timeout_at},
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

/// A captured, explicit environment for daemon-local child processes.
#[derive(Clone, Debug, Default)]
pub(crate) struct LocalProcessEnvironment {
    entries: Vec<(OsString, OsString)>,
}

impl LocalProcessEnvironment {
    pub(crate) fn capture() -> eliot_core::Result<Self> {
        #[cfg(windows)]
        for (name, message) in [
            ("SystemRoot", "Windows SystemRoot is unavailable"),
            ("PATHEXT", "Windows PATHEXT is unavailable"),
        ] {
            if std::env::var_os(name).is_none() {
                return Err(Error::new(ErrorCode::Unavailable, message));
            }
        }

        let mut environment = Self::default();
        for &name in LOCAL_BASE_ENVIRONMENT {
            if let Some(value) = std::env::var_os(name) {
                environment.set(name, value);
            }
        }
        Ok(environment)
    }

    pub(crate) fn set(&mut self, name: &str, value: impl AsRef<OsStr>) {
        let name = OsString::from(name);
        let value = value.as_ref().to_os_string();
        if let Some((_, existing)) = self
            .entries
            .iter_mut()
            .find(|(key, _)| env_key_eq(key, &name))
        {
            *existing = value;
        } else {
            self.entries.push((name, value));
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<&OsStr> {
        self.entries
            .iter()
            .find(|(key, _)| env_key_eq(key, OsStr::new(name)))
            .map(|(_, value)| value.as_os_str())
    }

    pub(crate) fn digest(&self) -> String {
        let mut entries: Vec<_> = self.entries.iter().collect();
        entries.sort_by_cached_key(|(name, _)| os_bytes(name));
        let mut bytes = Vec::new();
        for (name, value) in entries {
            let name = os_bytes(name);
            let value = os_bytes(value);
            bytes.extend_from_slice(&(name.len() as u64).to_le_bytes());
            bytes.extend_from_slice(&name);
            bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
            bytes.extend_from_slice(&value);
        }
        eliot_core::api::inference::sha256_hex(&bytes)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builder creates commands for daemon scripts and Goal checks."
    )]
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    pub(crate) fn command(&self, program: impl AsRef<OsStr>) -> Command {
        let mut command = Command::new(program);
        command.env_clear();
        for (name, value) in &self.entries {
            command.env(name, value);
        }
        command
    }
}

#[cfg(windows)]
fn env_key_eq(left: &OsStr, right: &OsStr) -> bool {
    left.to_string_lossy()
        .eq_ignore_ascii_case(&right.to_string_lossy())
}

#[cfg(not(windows))]
fn env_key_eq(left: &OsStr, right: &OsStr) -> bool {
    left == right
}

#[cfg(unix)]
fn os_bytes(value: &OsStr) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    value.as_bytes().to_vec()
}

#[cfg(windows)]
fn os_bytes(value: &OsStr) -> Vec<u8> {
    use std::os::windows::ffi::OsStrExt;
    value.encode_wide().flat_map(u16::to_le_bytes).collect()
}

#[cfg(not(any(unix, windows)))]
fn os_bytes(value: &OsStr) -> Vec<u8> {
    value.to_string_lossy().as_bytes().to_vec()
}

/// Build a local child command with the shared, explicit platform environment.
///
/// These checks and scripts need installed developer tools from PATH, while
/// ambient credentials and unrelated daemon variables must stay out.
#[expect(
    clippy::disallowed_types,
    reason = "Existing script callers consume the owned command built from the environment snapshot."
)]
pub(crate) fn local_process_command(program: impl AsRef<OsStr>) -> eliot_core::Result<Command> {
    Ok(LocalProcessEnvironment::capture()?.command(program))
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessUncertainty {
    Spawn,
    Custody,
    PipeSetup,
    Stdin,
    Stdout,
    Exit,
    Quiescence,
    InterruptedSuccess,
    Supervisor,
}

impl ProcessUncertainty {
    pub(crate) const fn stable_code(self) -> &'static str {
        match self {
            Self::Spawn => "script_spawn_unknown",
            Self::Custody => "script_custody_unknown",
            Self::PipeSetup => "script_pipe_setup_unknown",
            Self::Stdin => "script_stdin_unknown",
            Self::Stdout => "script_stdout_unknown",
            Self::Exit => "script_exit_unknown",
            Self::Quiescence => "script_quiescence_unknown",
            Self::InterruptedSuccess => "script_interrupted_success",
            Self::Supervisor => "script_supervisor_unknown",
        }
    }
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
        reason: ProcessUncertainty,
        quiescent: bool,
    },
}

struct ProcessIo {
    stdin_task: JoinHandle<io::Result<()>>,
    stdin_result: Option<Result<io::Result<()>, tokio::task::JoinError>>,
    stdout_task: JoinHandle<io::Result<CapturedOutput>>,
    stdout_result: Option<Result<io::Result<CapturedOutput>, tokio::task::JoinError>>,
    stderr_task: Option<StderrCapture>,
}

struct CapturedOutput {
    stdout: BoundedCapture,
    check_stderr: Option<Vec<u8>>,
}

#[derive(Clone)]
enum IntegrationOwner {
    Command,
    Task,
    Resource,
    CheckpointSend {
        boot: String,
        installed_scan: Box<eliot_core::api::SecretScanKey>,
    },
}

#[derive(Clone)]
pub(crate) struct IntegrationLease {
    store: crate::rpc_latency::StoreHandle,
    command_id: String,
    owner: IntegrationOwner,
    #[cfg(windows)]
    scratch_id: String,
}

impl IntegrationLease {
    pub(crate) fn for_record(
        store: &crate::rpc_latency::StoreHandle,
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

    pub(crate) fn for_task_step(store: &crate::rpc_latency::StoreHandle, id: &str) -> Self {
        Self {
            store: Arc::clone(store),
            command_id: id.to_owned(),
            owner: IntegrationOwner::Task,
            #[cfg(windows)]
            scratch_id: id.to_owned(),
        }
    }

    pub(crate) fn for_checkpoint_send(
        store: &crate::rpc_latency::StoreHandle,
        id: &str,
        boot: String,
        installed_scan: eliot_core::api::SecretScanKey,
    ) -> Self {
        Self {
            owner: IntegrationOwner::CheckpointSend {
                boot,
                installed_scan: Box::new(installed_scan),
            },
            ..Self::for_task_step(store, id)
        }
    }

    pub(crate) fn for_resource(store: &crate::rpc_latency::StoreHandle, id: &str) -> Self {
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
        let armed = match &self.owner {
            IntegrationOwner::Task => {
                self.store
                    .arm_task_integration_sender(&self.command_id)
                    .await
            }
            IntegrationOwner::Command => self.store.arm_integration_process(&self.command_id).await,
            IntegrationOwner::CheckpointSend {
                boot,
                installed_scan,
            } => self
                .store
                .arm_task_checkpoint_send(&self.command_id, boot, installed_scan)
                .await
                .and_then(|armed| {
                    armed.then_some(()).ok_or_else(|| {
                        Error::new(ErrorCode::StaleSubject, "Checkpoint send lease changed")
                    })
                }),

            IntegrationOwner::Resource => {
                self.store
                    .bind_git_sender(&self.command_id, true, None)
                    .await
            }
        };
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
                .reset_unspawned_task_checkpoint_send(&self.command_id, boot)
                .await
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
        match &self.owner {
            IntegrationOwner::Task => {
                self.store
                    .record_task_integration_sender(&self.command_id, process)
                    .await
            }
            IntegrationOwner::CheckpointSend { boot, .. } => self
                .store
                .record_task_checkpoint_send_process(&self.command_id, boot, process)
                .await?
                .then_some(())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleSubject,
                        "Checkpoint process receipt changed",
                    )
                }),
            IntegrationOwner::Command => {
                self.store
                    .record_integration_process(&self.command_id, process)
                    .await
            }
            IntegrationOwner::Resource => {
                self.store
                    .bind_git_sender(&self.command_id, true, Some(process))
                    .await
            }
        }
    }

    pub(crate) async fn process_closed(&self) -> eliot_core::Result<()> {
        match &self.owner {
            IntegrationOwner::Task => {
                self.store
                    .close_task_integration_sender(&self.command_id)
                    .await
            }
            // Preserve sender birth until exact remote readback reconciles it.
            IntegrationOwner::CheckpointSend { .. } => Ok(()),
            IntegrationOwner::Command => {
                self.store.clear_integration_process(&self.command_id).await
            }
            IntegrationOwner::Resource => {
                self.store
                    .bind_git_sender(&self.command_id, false, None)
                    .await
            }
        }
    }

    pub(crate) async fn ref_pending(&self, pending: bool) -> eliot_core::Result<()> {
        self.store
            .mark_integration_ref_pending(&self.command_id, pending)
            .await
    }
}

#[derive(Clone)]
pub(crate) enum ProcessLease {
    Integration(IntegrationLease),
    Check(CheckProcessLease),
    #[cfg(any(windows, target_os = "linux"))]
    DetachedCheck {
        output_limit: u64,
        deadline_at: i64,
    },
}

#[derive(Clone)]
pub(crate) struct CheckProcessLease {
    pub(crate) store: crate::rpc_latency::StoreHandle,
    pub(crate) data_root: std::path::PathBuf,
    pub(crate) secrets: crate::redaction::SecretSet,
    pub(crate) owner: CheckProcessOwner,
}

#[derive(Clone)]
pub(crate) struct CheckProcessOwner {
    pub(crate) launch: Arc<eliot_store::ScanLaunch>,
    pub(crate) key: Arc<eliot_core::api::SecretScanKey>,
    pub(crate) receipt: Arc<eliot_store::TaskCheckReceipt>,
    pub(crate) publication: bool,
}

impl CheckProcessOwner {
    fn arm(&self, store: &mut crate::rpc_latency::StoreAdmission<'_>) -> eliot_core::Result<()> {
        store.arm_local_secret_scan(
            &self.launch,
            &self.key,
            self.publication.then_some(self.receipt.as_ref()),
        )
    }

    #[cfg(any(windows, target_os = "linux"))]
    async fn record_process(
        &self,
        store: &crate::rpc_latency::StoreHandle,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        store
            .record_local_secret_scan_process(&self.launch, &self.key, process)
            .await
    }
}

impl ProcessLease {
    fn policy_output_limit(&self) -> Option<u64> {
        match self {
            #[cfg(any(windows, target_os = "linux"))]
            Self::DetachedCheck { output_limit, .. } => Some(*output_limit),
            Self::Integration(_) | Self::Check(_) => None,
        }
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Each durable lease transfers a configured child to native custody."
    )]
    async fn spawn(&self, command: Command) -> Result<OwnedChild, AgentSpawnError> {
        match self {
            Self::Integration(lease) => lease.spawn(command).await,
            #[cfg(any(windows, target_os = "linux"))]
            Self::DetachedCheck { .. } => spawn_process(command),
            Self::Check(lease) => {
                // Checkout preparation can outlive the previous control fence.
                // Drain intervening journal writes before rechecking authority.
                let _admission = {
                    let (mut store, admission) = lease
                        .store
                        .lock_after_task_controls(&lease.data_root, &lease.secrets, false)
                        .await
                        .map_err(AgentSpawnError::NotSpawned)?;
                    lease
                        .owner
                        .arm(&mut store)
                        .map_err(AgentSpawnError::NotSpawned)?;
                    // Only control admission survives through launch.
                    admission
                };
                #[cfg(windows)]
                return OwnedChild::spawn_integration(
                    command,
                    &lease.owner.receipt.job_id,
                    async |identity| lease.owner.record_process(&lease.store, identity).await,
                )
                .await;
                #[cfg(not(windows))]
                spawn_process(command)
            }
        }
    }

    #[cfg(target_os = "linux")]
    async fn record_process(
        &self,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        match self {
            Self::Integration(lease) => lease.record_process(process).await,
            Self::Check(lease) => lease.owner.record_process(&lease.store, process).await,
            // The worker's process group was committed before bootstrap.
            Self::DetachedCheck { .. } => Ok(()),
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
        store: &crate::rpc_latency::StoreHandle,
        id: &str,
        boot: &str,
        effect: CheckpointRefEffect,
    ) -> eliot_core::Result<(Self, eliot_core::ProcessIdentity)> {
        let rejected = || Error::new(ErrorCode::StaleSubject, "Checkpoint pin lease changed");
        let armed = match effect {
            CheckpointRefEffect::Pin => store.arm_checkpoint_pin(id, boot).await?,
            CheckpointRefEffect::Release => store.arm_task_checkpoint_release(id, boot).await?,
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
                CheckpointRefEffect::Pin => {
                    store
                        .record_checkpoint_pin_process(id, boot, identity)
                        .await?
                }
                CheckpointRefEffect::Release => {
                    store
                        .record_task_checkpoint_release_process(id, boot, identity)
                        .await?
                }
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
                    CheckpointRefEffect::Pin => store.refuse_checkpoint_pin(id, boot, None).await?,
                    CheckpointRefEffect::Release => {
                        store
                            .reset_unspawned_task_checkpoint_release(id, boot)
                            .await?
                    }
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
                terminate_and_wait(&mut child, observer.as_ref()).await;
                return Err(error);
            }
        };
        #[cfg(target_os = "linux")]
        if let Err(error) = record(&identity).await {
            terminate_and_wait(&mut child, observer.as_ref()).await;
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
        let mut running = RunningProcess::new(&mut self.child, self.observer.as_ref());
        match running
            .supervise(
                pipes,
                deadline,
                cancellation,
                progress,
                FamilyGrace::AfterDrain(grace),
            )
            .await
        {
            Ok((status, (out, err))) => GitCapture {
                result: Ok((status, out, err)),
                quiescence_class: None,
            },
            Err(halt) => {
                let (status, _, settled) = stop_and_wait(
                    running.child,
                    running.observer,
                    running.root_exit_observed,
                    running.status,
                )
                .await;
                let class = match &halt {
                    Halt::Family(None) => Some("timeout"),
                    Halt::Family(Some(error)) => Some(match error.code {
                        ErrorCode::PlatformIo => "platform_io",
                        ErrorCode::ProcessCustodyUnknown => "process_custody_unknown",
                        _ => "other",
                    }),
                    _ if !settled || status.is_none() => Some("timeout"),
                    _ => None,
                };
                let error = match halt {
                    Halt::Io(error) => error,
                    Halt::Stop(StopReason::Failure(ProcessFailure::Cancelled)) => {
                        Error::new(ErrorCode::Cancelled, "Git process cancelled")
                    }
                    Halt::Stop(StopReason::Failure(ProcessFailure::Timeout)) => {
                        Error::new(ErrorCode::Timeout, "Git process timed out")
                    }
                    _ => Error::new(
                        ErrorCode::Unavailable,
                        "Git process exit or family cleanup is unconfirmed",
                    ),
                };
                GitCapture {
                    result: Err(error),
                    quiescence_class: class,
                }
            }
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
    let observer = child.observer().ok();
    let unknown = || {
        Error::new(
            ErrorCode::Unknown,
            "Task workspace Git creation needs readback",
        )
    };
    #[cfg(target_os = "linux")]
    {
        let identity = child.linux_root_identity().ok_or_else(unknown)?;
        if let Err(error) = record(&identity).await {
            terminate_and_wait(&mut child, observer.as_ref()).await;
            return Err(error);
        }
    }
    let mut running = RunningProcess::new(&mut child, observer.as_ref());
    match running
        .supervise(
            std::future::ready(Ok::<_, ()>(())),
            Some(Instant::now() + timeout),
            None,
            std::future::pending(),
            FamilyGrace::AfterDrain(CLEANUP_GRACE),
        )
        .await
    {
        Ok((status, ())) if status.success() => Ok(()),
        Ok(_) => Err(unknown()),
        Err(_) => {
            stop_and_wait(
                running.child,
                running.observer,
                running.root_exit_observed,
                running.status,
            )
            .await;
            Err(unknown())
        }
    }
}

struct RunningProcess<'a> {
    child: &'a mut OwnedChild,
    observer: Option<&'a CustodyObserver>,
    custody: CustodyGuarantee,
    status: Option<ExitStatus>,
    root_exit_observed: bool,
    check_executable: Option<String>,
}

/// Run one already-resolved command. Output is exposed only after the direct
/// exit, all required pipe drainage and owned-custody quiescence are known.
#[expect(
    clippy::disallowed_types,
    reason = "This runner settles the command's owned process family."
)]
pub(crate) async fn run_owned_process(
    command: Command,
    stdin: Vec<u8>,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> ProcessOutcome {
    run_supervised_process(
        command,
        stdin,
        Some(timeout),
        policy,
        cancellation,
        None,
        None,
    )
    .await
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
    run_supervised_process(
        command,
        stdin,
        None,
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
    stall_tx: Option<tokio::sync::mpsc::Sender<CheckStallEvidence>>,
) -> ProcessOutcome {
    // Never invent a TTL or restart a timeout at daemon handoff. Only a
    // finite deadline already bound to the detached run can expire.
    let timeout = match &lease {
        #[cfg(any(windows, target_os = "linux"))]
        Some(ProcessLease::DetachedCheck { deadline_at, .. }) if *deadline_at != i64::MAX => {
            let remaining = deadline_at.saturating_sub(crate::common::now_ms());
            Some(Duration::from_millis(remaining.max(0) as u64))
        }
        _ => None,
    };
    run_supervised_process(
        command,
        stdin,
        timeout,
        policy,
        cancellation,
        lease,
        stall_tx,
    )
    .await
}

#[expect(
    clippy::disallowed_types,
    reason = "This supervisor owns the process command until drainage and custody settle."
)]
async fn run_supervised_process(
    command: Command,
    stdin: Vec<u8>,
    timeout: Option<Duration>,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
    stall_tx: Option<tokio::sync::mpsc::Sender<CheckStallEvidence>>,
) -> ProcessOutcome {
    if stdin.len() > MAX_FRAME_BYTES {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::InputLimit,
            capture: None,
        };
    }
    if timeout.is_some_and(|limit| limit.is_zero() || Instant::now().checked_add(limit).is_none()) {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::InvalidTimeout,
            capture: None,
        };
    }
    if cancellation_requested(&cancellation) {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::Cancelled,
            capture: None,
        };
    }

    // Keep process ownership alive if the caller drops this future.
    // Git and checks only report lost progress, without imposing a deadline.
    let outcome = match tokio::spawn(run_owned_process_inner(
        command,
        stdin,
        timeout,
        policy,
        cancellation,
        lease.clone(),
        stall_tx,
    ))
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Supervisor,
            quiescent: false,
        },
    };
    if let Some(ProcessLease::Integration(lease)) = lease
        && matches!(
            &outcome,
            ProcessOutcome::NotSpawned(_)
                | ProcessOutcome::ProgramUnrunnable(_)
                | ProcessOutcome::Completed(_)
                | ProcessOutcome::Failed {
                    reason: ProcessFailure::Exit,
                    capture: Some(_)
                }
                | ProcessOutcome::Unknown {
                    quiescent: true,
                    ..
                }
        )
        && lease.process_closed().await.is_err()
    {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Supervisor,
            quiescent: false,
        };
    }
    outcome
}

/// The caller owns the pipe policy (streaming parser, redacted diagnostics or
/// check evidence). Only this supervisor waits for the leader and its family.
/// Keep exit evidence in the caller's frame even if a select branch interrupts I/O.
enum Halt<E> {
    Io(E),
    Stop(StopReason),
    Family(Option<Error>),
}

enum FamilyGrace {
    CommandDeadline,
    AfterDrain(Duration),
    CheckExit,
}

impl<'a> RunningProcess<'a> {
    fn new(child: &'a mut OwnedChild, observer: Option<&'a CustodyObserver>) -> Self {
        Self {
            custody: child.guarantee(),
            child,
            observer,
            status: None,
            root_exit_observed: false,
            check_executable: None,
        }
    }

    async fn supervise<T, E>(
        &mut self,
        pipes: impl Future<Output = Result<T, E>>,
        deadline: Option<Instant>,
        cancellation: Option<&mut watch::Receiver<bool>>,
        progress: impl Future<Output = ()>,
        family_grace: FamilyGrace,
    ) -> Result<(ExitStatus, T), Halt<E>> {
        #[cfg(windows)]
        let custody_proven = self.custody == CustodyGuarantee::Exact;
        #[cfg(not(windows))]
        let custody_proven = self.custody != CustodyGuarantee::Unknown && self.observer.is_some();
        if !custody_proven {
            return Err(Halt::Stop(StopReason::Unknown(ProcessUncertainty::Custody)));
        }
        let run = async {
            let root = async {
                match wait_root_exit(self.child).await {
                    #[cfg(not(target_os = "linux"))]
                    Ok(RootExitWait::Reaped(exit)) => self.status = Some(exit),
                    #[cfg(target_os = "linux")]
                    Ok(RootExitWait::Unreaped) => {}
                    Err(_) => {
                        return Err(Halt::Stop(StopReason::Unknown(ProcessUncertainty::Exit)));
                    }
                }
                self.root_exit_observed = true;
                Ok(match family_grace {
                    FamilyGrace::CheckExit => Some(Instant::now() + CLEANUP_GRACE),
                    _ => None,
                })
            };
            // A descendant can retain either pipe. Drain and family exit share
            // one grace period, starting only when the root has exited.
            let (output, cleanup_at) = {
                tokio::pin!(root, pipes);
                tokio::select! {
                    result = &mut pipes => (result.map_err(Halt::Io)?, root.await?),
                    result = &mut root => {
                        let cleanup_at = result?;
                        let output = match cleanup_at {
                            Some(at) => timeout_at(at, pipes)
                                .await
                                .map_err(|_| Halt::Stop(StopReason::FamilyGraceElapsed))?,
                            None => pipes.await,
                        };
                        (output.map_err(Halt::Io)?, cleanup_at)
                    }
                }
            };
            let until = match family_grace {
                FamilyGrace::CheckExit => cleanup_at,
                FamilyGrace::AfterDrain(grace) => Some(Instant::now() + grace),
                FamilyGrace::CommandDeadline => deadline,
            };
            match wait_for_quiescence(self.child, self.observer, until).await {
                Ok(true) => {}
                Ok(false) => {
                    return Err(match family_grace {
                        FamilyGrace::CheckExit => Halt::Stop(StopReason::FamilyGraceElapsed),
                        FamilyGrace::CommandDeadline if deadline.is_some() => {
                            Halt::Stop(StopReason::Failure(ProcessFailure::Timeout))
                        }
                        _ => Halt::Family(None),
                    });
                }
                Err(error) => return Err(Halt::Family(Some(error))),
            }
            Ok(output)
        };
        let output = tokio::select! {
            biased;
            _ = async {
                if let Some(rx) = cancellation {
                    wait_for_cancellation(rx).await;
                } else {
                    std::future::pending().await
                }
            } => return Err(Halt::Stop(StopReason::Failure(ProcessFailure::Cancelled))),
            _ = async {
                if let Some(at) = deadline { sleep_until(at).await }
                else { std::future::pending().await }
            } => return Err(Halt::Stop(StopReason::Failure(ProcessFailure::Timeout))),
            _ = progress, if deadline.is_none() => unreachable!(),
            result = run => result?,
        };
        #[cfg(target_os = "linux")]
        {
            // Retain the birth-checked leader until the last group signal and
            // scan. Never signal a saved PGID after reaping its leader.
            let _ = self.child.terminate();
            if !matches!(
                self.child
                    .wait_group_empty_except_leader(CLEANUP_GRACE)
                    .await,
                Ok(true)
            ) {
                return Err(Halt::Family(None));
            }
            self.status = match timeout_at(Instant::now() + CLEANUP_GRACE, self.child.wait()).await
            {
                Ok(Ok(status)) => Some(status),
                _ => return Err(Halt::Stop(StopReason::Unknown(ProcessUncertainty::Exit))),
            };
            if !matches!(
                self.observer
                    .and_then(|o| o.known_process_group_empty().ok()),
                Some(true)
            ) {
                return Err(Halt::Family(None));
            }
        }
        Ok((self.status.expect("supervised root was reaped"), output))
    }
}

impl ProcessIo {
    async fn complete(&mut self) -> Result<(), StopReason> {
        let input = async {
            let result = (&mut self.stdin_task).await;
            let ok = matches!(result, Ok(Ok(())));
            self.stdin_result = Some(result);
            ok.then_some(())
                .ok_or(StopReason::Unknown(ProcessUncertainty::Stdin))
        };
        let output = async {
            let result = (&mut self.stdout_task).await;
            let outcome = match &result {
                Ok(Ok(capture)) if capture.stdout.exceeded => {
                    Err(StopReason::Failure(ProcessFailure::OutputLimit))
                }
                Ok(Ok(_)) => Ok(()),
                _ => Err(StopReason::Unknown(ProcessUncertainty::Stdout)),
            };
            self.stdout_result = Some(result);
            outcome
        };
        tokio::try_join!(input, output)?;
        Ok(())
    }
}

enum RootExitWait {
    #[cfg(not(target_os = "linux"))]
    Reaped(ExitStatus),
    #[cfg(target_os = "linux")]
    Unreaped,
}

async fn wait_root_exit(child: &mut OwnedChild) -> eliot_core::Result<RootExitWait> {
    #[cfg(target_os = "linux")]
    {
        child.wait_exit_unreaped().await?;
        Ok(RootExitWait::Unreaped)
    }
    #[cfg(not(target_os = "linux"))]
    {
        child.wait().await.map(RootExitWait::Reaped)
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "This inner runner spawns the resolved command under owned custody."
)]
async fn run_owned_process_inner(
    mut command: Command,
    stdin: Vec<u8>,
    timeout: Option<Duration>,
    policy: Arc<SecretPolicy>,
    mut cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
    stall_tx: Option<tokio::sync::mpsc::Sender<CheckStallEvidence>>,
) -> ProcessOutcome {
    let deadline = match timeout {
        Some(timeout) => {
            let Some(deadline) = Instant::now().checked_add(timeout) else {
                return ProcessOutcome::Failed {
                    reason: ProcessFailure::InvalidTimeout,
                    capture: None,
                };
            };
            Some(deadline)
        }
        None => None,
    };
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let spawn = if let Some(lease) = &lease {
        lease.spawn(command).await
    } else {
        spawn_process(command)
    };
    let mut child = match spawn {
        Ok(child) => child,
        Err(AgentSpawnError::NotSpawned(error)) => return ProcessOutcome::NotSpawned(error),
        Err(AgentSpawnError::ProgramUnrunnable(error)) => {
            return ProcessOutcome::ProgramUnrunnable(error);
        }
        Err(AgentSpawnError::Uncertain(_)) => {
            return ProcessOutcome::Unknown {
                reason: ProcessUncertainty::Spawn,
                quiescent: false,
            };
        }
    };
    // Read the spawned image while its process handle is still owned and unreaped.
    #[cfg(windows)]
    let check_executable = lease
        .as_ref()
        .and_then(ProcessLease::policy_output_limit)
        .is_some()
        .then(|| child.resolved_executable_path())
        .flatten();
    #[cfg(not(windows))]
    let check_executable: Option<String> = None;
    let custody = child.guarantee();
    #[cfg(any(unix, windows))]
    let observer = child.observer().ok();
    #[cfg(not(any(unix, windows)))]
    let observer: Option<CustodyObserver> = None;
    #[cfg(target_os = "linux")]
    if let Some(lease) = &lease
        && let Some(identity) = child.linux_root_identity()
        && lease.record_process(&identity).await.is_err()
    {
        let quiescent = terminate_and_wait(&mut child, observer.as_ref()).await;
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Supervisor,
            quiescent,
        };
    }

    let (stdin_pipe, stdout_pipe, stderr_pipe) =
        (child.take_stdin(), child.take_stdout(), child.take_stderr());
    let (Some(stdin_pipe), Some(stdout_pipe), Some(stderr_pipe)) =
        (stdin_pipe, stdout_pipe, stderr_pipe)
    else {
        let quiescent = terminate_and_wait(&mut child, observer.as_ref()).await;
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::PipeSetup,
            quiescent,
        };
    };

    let stall_output = deadline.is_none().then(|| Arc::new(AtomicU64::new(0)));
    let stdout_pipe = ProgressReader(stdout_pipe, stall_output.clone());
    let stderr_pipe = ProgressReader(stderr_pipe, stall_output.clone());
    let progress = watch_progress(observer.clone(), child.pid(), stall_output, stall_tx);

    let (stdout_task, stderr_task) =
        match lease.as_ref().and_then(ProcessLease::policy_output_limit) {
            Some(limit) => (
                tokio::spawn(capture_check_output(stdout_pipe, stderr_pipe, limit)),
                None,
            ),
            None => (
                tokio::spawn(async move {
                    let stdout = capture_bounded(stdout_pipe, MAX_FRAME_BYTES, 8192).await?;
                    Ok(CapturedOutput {
                        stdout,
                        check_stderr: None,
                    })
                }),
                Some(spawn_stderr(stderr_pipe, policy)),
            ),
        };
    let mut io = ProcessIo {
        stdin_task: tokio::spawn(write_stdin(stdin_pipe, stdin)),
        stdin_result: None,
        stdout_task,
        stdout_result: None,
        stderr_task,
    };
    let mut running = RunningProcess::new(&mut child, observer.as_ref());
    running.check_executable = check_executable.clone();

    let family_grace = match lease {
        #[cfg(any(windows, target_os = "linux"))]
        Some(ProcessLease::DetachedCheck { .. }) => FamilyGrace::CheckExit,
        _ => FamilyGrace::CommandDeadline,
    };
    let status = match running
        .supervise(
            io.complete(),
            deadline,
            Some(&mut cancellation),
            progress,
            family_grace,
        )
        .await
    {
        Ok((status, ())) => status,
        Err(halt) => {
            let stop = match halt {
                Halt::Io(stop) | Halt::Stop(stop) => stop,
                Halt::Family(_) => StopReason::Unknown(ProcessUncertainty::Quiescence),
            };
            return settle_interrupted(running, stop, io).await;
        }
    };
    let Some(Ok(Ok(stdout))) = io.stdout_result.take() else {
        unreachable!("stdout errors exit through the cleanup path")
    };

    let stderr = finish_stderr(io.stderr_task, Instant::now() + CLEANUP_GRACE).await;
    #[cfg(target_os = "linux")]
    if let Some(stop) = pending_interruption_opt(deadline, &cancellation) {
        return classify_settled_process(SettledProcess {
            status,
            exit_was_known_before_cleanup: true,
            stop,
            quiescent: true,
            stdin_finished: true,
            stdout: Some(stdout),
            stderr,
            custody,
            check_executable: check_executable.clone(),
        });
    }
    classify_quiescent_capture(ProcessCapture {
        stdout: stdout.stdout.bytes,
        stdout_complete: true,
        stderr,
        status,
        custody,
        check_stderr: stdout.check_stderr,
        check_executable,
    })
}

async fn finish_stderr(capture: Option<StderrCapture>, deadline: Instant) -> StderrSnapshot {
    match capture {
        Some(capture) => capture.finish(deadline).await,
        None => StderrSnapshot::default(),
    }
}

async fn capture_check_output(
    stdout: impl AsyncRead + Unpin,
    stderr: impl AsyncRead + Unpin,
    limit: u64,
) -> io::Result<CapturedOutput> {
    let remaining = AtomicU64::new(limit);
    let output = tokio::try_join!(
        capture_check_pipe(stdout, &remaining),
        capture_check_pipe(stderr, &remaining)
    );
    match output {
        Ok((bytes, stderr)) => Ok(CapturedOutput {
            stdout: BoundedCapture {
                bytes,
                exceeded: false,
            },
            check_stderr: Some(stderr),
        }),
        Err(error) if error.kind() == io::ErrorKind::FileTooLarge => Ok(CapturedOutput {
            stdout: BoundedCapture {
                bytes: Vec::new(),
                exceeded: true,
            },
            check_stderr: None,
        }),
        Err(error) => Err(error),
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

#[derive(Clone, Copy)]
enum StopReason {
    FamilyGraceElapsed,
    Failure(ProcessFailure),
    Unknown(ProcessUncertainty),
}

#[cfg(target_os = "linux")]
fn pending_interruption_opt(
    deadline: Option<Instant>,
    cancellation: &watch::Receiver<bool>,
) -> Option<StopReason> {
    if cancellation_requested(cancellation) {
        Some(StopReason::Failure(ProcessFailure::Cancelled))
    } else if deadline.is_some_and(|at| Instant::now() >= at) {
        Some(StopReason::Failure(ProcessFailure::Timeout))
    } else {
        None
    }
}

struct SettledProcess {
    status: ExitStatus,
    exit_was_known_before_cleanup: bool,
    stop: StopReason,
    quiescent: bool,
    stdin_finished: bool,
    stdout: Option<CapturedOutput>,
    stderr: StderrSnapshot,
    custody: CustodyGuarantee,
    check_executable: Option<String>,
}

/// Classify after stdin/stdout completion and custody quiescence are known.
/// Stderr is diagnostic-only and never changes the primary process outcome.
fn classify_quiescent_capture(capture: ProcessCapture) -> ProcessOutcome {
    if !capture.stdout_complete {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    }
    if !capture.status.success() {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        };
    }
    ProcessOutcome::Completed(capture)
}

async fn write_stdin(mut stdin: ChildStdin, bytes: Vec<u8>) -> io::Result<()> {
    stdin.write_all(&bytes).await?;
    drop(stdin);
    Ok(())
}

async fn stop_and_wait(
    child: &mut OwnedChild,
    observer: Option<&CustodyObserver>,
    root_exit_observed: bool,
    mut status: Option<ExitStatus>,
) -> (Option<ExitStatus>, bool, bool) {
    #[cfg(target_os = "linux")]
    let root_exit_observed = root_exit_observed || child.try_wait_exit_unreaped().unwrap_or(false);
    let exit_was_known_before_cleanup = root_exit_observed;
    // Signal before wait() reaps a Unix group leader and drops its signal identity.
    let _ = child.terminate();
    #[cfg(target_os = "linux")]
    let quiescent = {
        let mut root_exit_observed = root_exit_observed;
        status.is_none()
            && settle_linux_custody(child, observer, &mut root_exit_observed, &mut status).await
    };
    #[cfg(not(target_os = "linux"))]
    let quiescent = {
        let cleanup_deadline = Instant::now() + CLEANUP_GRACE;
        if status.is_none() {
            status = match timeout_at(cleanup_deadline, child.wait()).await {
                Ok(Ok(exit)) => Some(exit),
                _ => None,
            };
        }

        let quiescent = if status.is_some() {
            matches!(
                wait_for_quiescence(child, observer, Some(cleanup_deadline)).await,
                Ok(true)
            )
        } else {
            false
        };
        #[cfg(windows)]
        let quiescent = if quiescent {
            true
        } else {
            // The Job remains a safe family handle after the direct process exits.
            let _ = child.terminate();
            matches!(
                wait_for_quiescence(child, observer, Some(Instant::now() + CLEANUP_GRACE)).await,
                Ok(true)
            )
        };
        quiescent
    };

    (status, exit_was_known_before_cleanup, quiescent)
}

async fn settle_interrupted(
    interrupted: RunningProcess<'_>,
    stop: StopReason,
    io: ProcessIo,
) -> ProcessOutcome {
    let RunningProcess {
        child,
        observer,
        custody,
        status,
        root_exit_observed,
        check_executable,
    } = interrupted;
    let ProcessIo {
        mut stdin_task,
        stdin_result,
        mut stdout_task,
        mut stdout_result,
        stderr_task,
    } = io;
    let (status, exit_was_known_before_cleanup, quiescent) =
        stop_and_wait(child, observer, root_exit_observed, status).await;

    let capture_deadline = Instant::now() + CLEANUP_GRACE;
    let stdin_result = match stdin_result {
        Some(result) => Some(result),
        None => join_bounded(&mut stdin_task, capture_deadline).await,
    };
    let stdin_finished = matches!(stdin_result.as_ref(), Some(Ok(_)));
    if stdout_result.is_none() {
        stdout_result = join_bounded(&mut stdout_task, capture_deadline).await;
    }
    let stderr = finish_stderr(stderr_task, capture_deadline).await;

    let clean_stdout = match stdout_result {
        Some(Ok(Ok(capture))) => Some(capture),
        _ => None,
    };
    let Some(status) = status else {
        return ProcessOutcome::Unknown {
            reason: stop.unknown_reason().unwrap_or(ProcessUncertainty::Exit),
            quiescent,
        };
    };
    classify_settled_process(SettledProcess {
        status,
        exit_was_known_before_cleanup,
        stop,
        quiescent,
        stdin_finished,
        stdout: clean_stdout,
        stderr,
        custody,
        check_executable,
    })
}

fn classify_settled_process(settled: SettledProcess) -> ProcessOutcome {
    let SettledProcess {
        status,
        exit_was_known_before_cleanup,
        stop,
        quiescent,
        stdin_finished,
        stdout,
        stderr,
        custody,
        check_executable,
    } = settled;
    if !quiescent {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Quiescence,
            quiescent: false,
        };
    }
    let capture = stdout.map(|stdout| ProcessCapture {
        stdout: stdout.stdout.bytes,
        stdout_complete: !stdout.stdout.exceeded,
        stderr,
        status,
        custody,
        check_stderr: stdout.check_stderr,
        check_executable,
    });
    if exit_was_known_before_cleanup && !status.success() {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture,
        };
    }
    if let Some(reason) = stop.unknown_reason() {
        return ProcessOutcome::Unknown {
            reason,
            quiescent: true,
        };
    }
    if !stdin_finished {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdin,
            quiescent: true,
        };
    }
    let Some(capture) = capture else {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    };
    let reason = match stop {
        StopReason::FamilyGraceElapsed if capture.stdout_complete => {
            return classify_quiescent_capture(capture);
        }
        StopReason::FamilyGraceElapsed => ProcessFailure::OutputLimit,
        StopReason::Failure(reason) => reason,
        StopReason::Unknown(_) => unreachable!("unknown stop reasons returned above"),
    };
    let output_limit = reason == ProcessFailure::OutputLimit;
    if output_limit == capture.stdout_complete {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    }
    if !output_limit && status.success() {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::InterruptedSuccess,
            quiescent: true,
        };
    }
    ProcessOutcome::Failed {
        reason,
        capture: Some(capture),
    }
}

#[cfg(target_os = "linux")]
async fn settle_linux_custody(
    child: &mut OwnedChild,
    observer: Option<&CustodyObserver>,
    root_exit_observed: &mut bool,
    status: &mut Option<ExitStatus>,
) -> bool {
    let first_deadline = Instant::now() + CLEANUP_GRACE;
    if !*root_exit_observed {
        *root_exit_observed = matches!(
            timeout_at(first_deadline, child.wait_exit_unreaped()).await,
            Ok(Ok(()))
        );
    }
    let mut group_empty = *root_exit_observed
        && matches!(
            child
                .wait_group_empty_except_leader(
                    first_deadline.saturating_duration_since(Instant::now(),)
                )
                .await,
            Ok(true)
        );

    if !group_empty {
        // Revalidate and signal while the exact exited leader is still waitable.
        let _ = child.terminate();
        let retry_deadline = Instant::now() + CLEANUP_GRACE;
        if !*root_exit_observed {
            *root_exit_observed = matches!(
                timeout_at(retry_deadline, child.wait_exit_unreaped()).await,
                Ok(Ok(()))
            );
        }
        if *root_exit_observed {
            group_empty = matches!(
                child
                    .wait_group_empty_except_leader(
                        retry_deadline.saturating_duration_since(Instant::now(),)
                    )
                    .await,
                Ok(true)
            );
        }
    }

    if group_empty {
        // An empty observation grants no signal authority by itself. Reuse the
        // retained leader's birth check, then observe the group again pre-reap.
        let _ = child.terminate();
        group_empty = matches!(
            child.wait_group_empty_except_leader(Duration::ZERO).await,
            Ok(true)
        );
    }
    if !group_empty {
        let _ = child.terminate();
        group_empty = matches!(
            child.wait_group_empty_except_leader(CLEANUP_GRACE).await,
            Ok(true)
        );
    }

    // Reap the direct child only after the final birth-checked group signal and
    // pre-reap group observation have completed.
    if status.is_none() {
        *status = match timeout_at(Instant::now() + CLEANUP_GRACE, child.wait()).await {
            Ok(Ok(exit)) => Some(exit),
            _ => None,
        };
    }
    let group_empty_after_reap = status.is_some()
        && matches!(
            observer.and_then(|observer| observer.known_process_group_empty().ok()),
            Some(true)
        );
    group_empty && group_empty_after_reap
}

impl StopReason {
    fn unknown_reason(self) -> Option<ProcessUncertainty> {
        match self {
            Self::Unknown(reason) => Some(reason),
            Self::FamilyGraceElapsed | Self::Failure(_) => None,
        }
    }
}

async fn terminate_and_wait(child: &mut OwnedChild, observer: Option<&CustodyObserver>) -> bool {
    stop_and_wait(child, observer, false, None).await.2
}

async fn wait_for_quiescence(
    child: &mut OwnedChild,
    observer: Option<&CustodyObserver>,
    deadline: Option<Instant>,
) -> eliot_core::Result<bool> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        let _ = observer;
        loop {
            let remaining = deadline.map_or(CLEANUP_GRACE, |at| {
                at.saturating_duration_since(Instant::now())
            });
            let empty = wait_family_empty(child, remaining).await?;
            if empty || deadline.is_some() {
                return Ok(empty);
            }
        }
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let _ = child;
        let Some(observer) = observer else {
            return Ok(false);
        };
        loop {
            if observer.known_process_group_empty()? {
                return Ok(true);
            }
            let now = Instant::now();
            if deadline.is_some_and(|at| now >= at) {
                return Ok(false);
            }
            let next = now + Duration::from_millis(50);
            sleep_until(deadline.map_or(next, |at| at.min(next))).await;
        }
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (child, observer, deadline);
        Ok(false)
    }
}

pub(crate) async fn wait_for_cancellation(cancellation: &mut watch::Receiver<bool>) {
    loop {
        if *cancellation.borrow_and_update() {
            return;
        }
        if cancellation.changed().await.is_err() {
            return;
        }
    }
}

fn cancellation_requested(cancellation: &watch::Receiver<bool>) -> bool {
    *cancellation.borrow() || cancellation.has_changed().is_err()
}

async fn join_bounded<T>(
    task: &mut JoinHandle<T>,
    deadline: Instant,
) -> Option<Result<T, tokio::task::JoinError>> {
    match timeout_at(deadline, &mut *task).await {
        Ok(result) => Some(result),
        Err(_) => {
            task.abort();
            let _ = task.await;
            None
        }
    }
}

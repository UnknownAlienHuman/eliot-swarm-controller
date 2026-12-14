pub(crate) mod retained;

#[cfg(any(windows, target_os = "linux"))]
use crate::daemon_process::wait_family_empty;
use crate::daemon_process::{BoundedCapture, capture_bounded};
use crate::platform::{CustodyGuarantee, CustodyObserver, OwnedChild, custody::AgentSpawnError};
#[cfg(windows)]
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
    process::ChildStdin,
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

#[derive(Clone, Copy)]
enum IntegrationOwner {
    Command,
    Task,
    Resource,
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
        let armed = match self.owner {
            IntegrationOwner::Task => {
                self.store
                    .arm_task_integration_sender(&self.command_id)
                    .await
            }
            IntegrationOwner::Command => self.store.arm_integration_process(&self.command_id).await,
            IntegrationOwner::Resource => {
                self.store
                    .bind_git_sender(&self.command_id, true, None)
                    .await
            }
        };
        armed.map_err(AgentSpawnError::Uncertain)?;
        #[cfg(windows)]
        {
            OwnedChild::spawn_integration(command, &self.scratch_id, async |identity| {
                self.record_process(identity).await
            })
            .await
        }
        #[cfg(not(windows))]
        {
            OwnedChild::spawn_report(command)
        }
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn record_process(
        &self,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        match self.owner {
            IntegrationOwner::Task => {
                self.store
                    .record_task_integration_sender(&self.command_id, process)
                    .await
            }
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
        match self.owner {
            IntegrationOwner::Task => {
                self.store
                    .close_task_integration_sender(&self.command_id)
                    .await
            }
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
}

#[derive(Clone)]
pub(crate) struct CheckProcessLease {
    pub(crate) store: crate::rpc_latency::StoreHandle,
    pub(crate) data_root: std::path::PathBuf,
    pub(crate) secrets: crate::redaction::SecretSet,
    pub(crate) owner: CheckProcessOwner,
}

#[derive(Clone)]
pub(crate) enum CheckProcessOwner {
    Policy(Arc<eliot_store::TaskCheckRun>),
    LocalScan {
        launch: Arc<eliot_store::ScanLaunch>,
        key: Arc<eliot_core::api::SecretScanKey>,
        receipt: Arc<eliot_store::TaskCheckReceipt>,
        publication: bool,
    },
}

impl CheckProcessOwner {
    fn policy_output_limit(&self) -> Option<u64> {
        match self {
            Self::Policy(run) => Some(run.output_limit),
            Self::LocalScan { .. } => None,
        }
    }

    #[cfg(windows)]
    fn job_id(&self) -> &str {
        match self {
            Self::Policy(run) => {
                &run.local_receipt
                    .as_ref()
                    .expect("the runner has committed its CheckRun receipt")
                    .job_id
            }
            Self::LocalScan { receipt, .. } => &receipt.job_id,
        }
    }

    fn arm(&self, store: &mut crate::rpc_latency::StoreAdmission<'_>) -> eliot_core::Result<()> {
        match self {
            Self::Policy(run) => store.arm_task_check(run),
            Self::LocalScan {
                launch,
                key,
                receipt,
                publication,
            } => store.arm_local_secret_scan(launch, key, publication.then_some(receipt.as_ref())),
        }
    }

    #[cfg(any(windows, target_os = "linux"))]
    async fn record_process(
        &self,
        store: &crate::rpc_latency::StoreHandle,
        process: &eliot_core::ProcessIdentity,
    ) -> eliot_core::Result<()> {
        match self {
            Self::Policy(run) => store.record_task_check_process(run, process).await,
            Self::LocalScan { launch, key, .. } => {
                store
                    .record_local_secret_scan_process(launch, key, process)
                    .await
            }
        }
    }
}

impl ProcessLease {
    fn policy_output_limit(&self) -> Option<u64> {
        match self {
            Self::Check(check) => check.owner.policy_output_limit(),
            Self::Integration(_) => None,
        }
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Each durable lease transfers a configured child to native custody."
    )]
    async fn spawn(&self, command: Command) -> Result<OwnedChild, AgentSpawnError> {
        match self {
            Self::Integration(lease) => lease.spawn(command).await,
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
                    lease.owner.job_id(),
                    async |identity| lease.owner.record_process(&lease.store, identity).await,
                )
                .await;
                #[cfg(not(windows))]
                OwnedChild::spawn_report(command)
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
        }
    }
}

struct InterruptedProcess<'a> {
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
    run_supervised_process(command, stdin, timeout, policy, cancellation, None).await
}

#[expect(
    clippy::disallowed_types,
    reason = "This runner binds an integration child to its durable Git lease."
)]
pub(crate) async fn run_integration_process(
    command: Command,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> ProcessOutcome {
    run_integration_process_with_input(command, Vec::new(), timeout, policy, cancellation, lease)
        .await
}

#[expect(
    clippy::disallowed_types,
    reason = "The integration runner transfers commands and exact ref transactions to durable custody."
)]
pub(crate) async fn run_integration_process_with_input(
    command: Command,
    stdin: Vec<u8>,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> ProcessOutcome {
    run_supervised_process(
        command,
        stdin,
        timeout,
        policy,
        cancellation,
        Some(ProcessLease::Integration(lease)),
    )
    .await
}

/// One stall report for a check process: quiet time with no CPU/IO or
/// output growth. The process keeps running; the caller reports once.
#[derive(Clone, Debug)]
pub(crate) struct CheckStallEvidence {
    pub(crate) quiet_ms: u64,
    pub(crate) cpu_time_ns: u64,
    pub(crate) read_bytes: u64,
    pub(crate) written_bytes: u64,
    pub(crate) output_bytes: u64,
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
    run_supervised_check_process(command, stdin, policy, cancellation, lease, stall_tx).await
}

#[expect(
    clippy::disallowed_types,
    reason = "Check supervision owns the process command until exit or lost progress."
)]
async fn run_supervised_check_process(
    command: Command,
    stdin: Vec<u8>,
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
    if cancellation_requested(&cancellation) {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::Cancelled,
            capture: None,
        };
    }
    // No wall-clock deadline: a check ends on exit, cancellation or lost
    // authority. Progress loss is reported through stall_tx, never kills.
    match tokio::spawn(run_check_process_inner(
        command,
        stdin,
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
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "This supervisor owns the process command until drainage and custody settle."
)]
async fn run_supervised_process(
    command: Command,
    stdin: Vec<u8>,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
) -> ProcessOutcome {
    if stdin.len() > MAX_FRAME_BYTES {
        return ProcessOutcome::Failed {
            reason: ProcessFailure::InputLimit,
            capture: None,
        };
    }
    if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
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

    // Keep process ownership alive if the caller drops this future. The
    // cancellation receiver and timeout remain the supervisor's stop paths.
    let outcome = match tokio::spawn(run_owned_process_inner(
        command,
        stdin,
        timeout,
        policy,
        cancellation,
        lease.clone(),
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

struct CheckStallWatch {
    tx: tokio::sync::mpsc::Sender<CheckStallEvidence>,
    output_bytes: Arc<AtomicU64>,
    detector: eliot_plugin::process_activity::StallDetector,
    reported: bool,
}

#[expect(
    clippy::disallowed_types,
    reason = "This inner runner spawns the resolved command under owned custody."
)]
async fn run_owned_process_inner(
    command: Command,
    stdin: Vec<u8>,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
) -> ProcessOutcome {
    run_owned_process_with_deadline(
        command,
        stdin,
        Some(timeout),
        policy,
        cancellation,
        lease,
        None,
    )
    .await
}

#[expect(
    clippy::disallowed_types,
    reason = "Check runner spawns without a wall-clock deadline, reporting stalls."
)]
async fn run_check_process_inner(
    command: Command,
    stdin: Vec<u8>,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
    stall_tx: Option<tokio::sync::mpsc::Sender<CheckStallEvidence>>,
) -> ProcessOutcome {
    let stall = stall_tx.map(|tx| CheckStallWatch {
        tx,
        output_bytes: Arc::new(AtomicU64::new(0)),
        detector: eliot_plugin::process_activity::StallDetector::new(Duration::from_secs(15)),
        reported: false,
    });
    run_owned_process_with_deadline(command, stdin, None, policy, cancellation, lease, stall).await
}

#[expect(
    clippy::disallowed_types,
    reason = "This inner runner spawns the resolved command under owned custody."
)]
async fn run_owned_process_with_deadline(
    mut command: Command,
    stdin: Vec<u8>,
    timeout: Option<Duration>,
    policy: Arc<SecretPolicy>,
    mut cancellation: watch::Receiver<bool>,
    lease: Option<ProcessLease>,
    mut stall: Option<CheckStallWatch>,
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
        OwnedChild::spawn_report(command)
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

    let stall_output = stall.as_ref().map(|watch| watch.output_bytes.clone());
    let (stdout_task, stderr_task) =
        match lease.as_ref().and_then(ProcessLease::policy_output_limit) {
            Some(limit) => (
                tokio::spawn(capture_check_output(
                    stdout_pipe,
                    stderr_pipe,
                    limit,
                    stall_output.clone(),
                )),
                None,
            ),
            None => (
                tokio::spawn(async move {
                    let stdout = capture_bounded(stdout_pipe, MAX_FRAME_BYTES, 8192).await?;
                    if let Some(counter) = stall_output {
                        counter.fetch_add(stdout.bytes.len() as u64, Ordering::Relaxed);
                    }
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
    #[cfg(target_os = "linux")]
    let status = None;
    #[cfg(not(target_os = "linux"))]
    let mut status = None;
    let mut root_exit_observed = false;
    let custody_unavailable = {
        #[cfg(windows)]
        {
            false
        }
        #[cfg(unix)]
        {
            custody == CustodyGuarantee::Unknown || observer.is_none()
        }
        #[cfg(not(any(windows, unix)))]
        {
            true
        }
    };
    let mut stop = custody_unavailable.then_some(StopReason::Unknown(ProcessUncertainty::Custody));
    let mut stall_tick = stall.is_some().then(|| {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick
    });

    while stop.is_none() {
        if io.stdin_result.is_some() && io.stdout_result.is_some() && root_exit_observed {
            break;
        }

        tokio::select! {
            biased;
            _ = wait_for_cancellation(&mut cancellation) => {
                stop = Some(StopReason::Failure(ProcessFailure::Cancelled));
            }
            _ = async {
                match deadline {
                    Some(at) => sleep_until(at).await,
                    None => std::future::pending().await,
                }
            }, if deadline.is_some() => {
                stop = Some(StopReason::Failure(ProcessFailure::Timeout));
            }
            _ = async {
                match stall_tick.as_mut() {
                    Some(tick) => tick.tick().await,
                    None => std::future::pending().await,
                }
            }, if stall.is_some() => {
                observe_check_stall(&mut stall, observer.as_ref());
            }
            result = &mut io.stdin_task, if io.stdin_result.is_none() => {
                let complete = matches!(&result, Ok(Ok(())));
                io.stdin_result = Some(result);
                if !complete {
                    stop = Some(StopReason::Unknown(ProcessUncertainty::Stdin));
                }
            }
            result = &mut io.stdout_task, if io.stdout_result.is_none() => {
                let output_limit = matches!(&result, Ok(Ok(capture)) if capture.stdout.exceeded);
                let complete = matches!(&result, Ok(Ok(_)));
                io.stdout_result = Some(result);
                if output_limit {
                    stop = Some(StopReason::Failure(ProcessFailure::OutputLimit));
                } else if !complete {
                    stop = Some(StopReason::Unknown(ProcessUncertainty::Stdout));
                }
            }
            result = wait_root_exit(&mut child), if !root_exit_observed => {
                match result {
                    #[cfg(not(target_os = "linux"))]
                    Ok(RootExitWait::Reaped(exit)) => {
                        status = Some(exit);
                        root_exit_observed = true;
                    }
                    #[cfg(target_os = "linux")]
                    Ok(RootExitWait::Unreaped) => root_exit_observed = true,
                    Err(_) => stop = Some(StopReason::Unknown(ProcessUncertainty::Exit)),
                }
            }
        }
    }

    let interrupted = InterruptedProcess {
        child: &mut child,
        observer: observer.as_ref(),
        custody,
        status,
        root_exit_observed,
        check_executable: check_executable.clone(),
    };
    if let Some(stop) = stop {
        return settle_interrupted(interrupted, stop, io).await;
    }

    if !root_exit_observed {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Exit,
            quiescent: false,
        };
    }
    let stdout = match io.stdout_result.take() {
        Some(Ok(Ok(stdout))) => stdout,
        _ => unreachable!("stdout errors exit through the cleanup path"),
    };
    if !matches!(io.stdin_result.as_ref(), Some(Ok(Ok(())))) || stdout.stdout.exceeded {
        io.stdout_result = Some(Ok(Ok(stdout)));
        return settle_interrupted(
            interrupted,
            StopReason::Unknown(ProcessUncertainty::Stdin),
            io,
        )
        .await;
    }

    let quiescence = match deadline {
        Some(at) => tokio::select! {
            biased;
            _ = wait_for_cancellation(&mut cancellation) => {
                Err(StopReason::Failure(ProcessFailure::Cancelled))
            }
            _ = sleep_until(at) => {
                Err(StopReason::Failure(ProcessFailure::Timeout))
            }
            result = wait_for_quiescence(interrupted.child, interrupted.observer, at) => {
                result.map_err(|_| StopReason::Unknown(ProcessUncertainty::Quiescence))
            }
        },
        None => tokio::select! {
            biased;
            _ = wait_for_cancellation(&mut cancellation) => {
                Err(StopReason::Failure(ProcessFailure::Cancelled))
            }
            result = wait_for_quiescence_unbounded(interrupted.child, interrupted.observer) => {
                result.map_err(|_| StopReason::Unknown(ProcessUncertainty::Quiescence))
            }
        },
    };
    match quiescence {
        Ok(true) => {}
        Ok(false) => {
            io.stdout_result = Some(Ok(Ok(stdout)));
            let stop = match deadline {
                Some(_) => StopReason::Failure(ProcessFailure::Timeout),
                None => StopReason::Unknown(ProcessUncertainty::Quiescence),
            };
            return settle_interrupted(interrupted, stop, io).await;
        }
        Err(stop) => {
            io.stdout_result = Some(Ok(Ok(stdout)));
            return settle_interrupted(interrupted, stop, io).await;
        }
    }

    #[cfg(target_os = "linux")]
    {
        if let Some(stop) = pending_interruption_opt(deadline, &cancellation) {
            io.stdout_result = Some(Ok(Ok(stdout)));
            return settle_interrupted(interrupted, stop, io).await;
        }

        // The pre-reap observation is read-only. Reuse the validated owner
        // signal, then rescan while the exact leader still anchors the PGID.
        let _ = interrupted.child.terminate();
        let final_quiescent = matches!(
            interrupted
                .child
                .wait_group_empty_except_leader(CLEANUP_GRACE)
                .await,
            Ok(true)
        );
        if !final_quiescent {
            io.stdout_result = Some(Ok(Ok(stdout)));
            return settle_interrupted(
                interrupted,
                StopReason::Unknown(ProcessUncertainty::Quiescence),
                io,
            )
            .await;
        }
        if let Some(stop) = pending_interruption_opt(deadline, &cancellation) {
            io.stdout_result = Some(Ok(Ok(stdout)));
            return settle_interrupted(interrupted, stop, io).await;
        }
    }

    #[cfg(target_os = "linux")]
    let status = match timeout_at(Instant::now() + CLEANUP_GRACE, child.wait()).await {
        Ok(Ok(status)) => status,
        _ => {
            return ProcessOutcome::Unknown {
                reason: ProcessUncertainty::Exit,
                quiescent: false,
            };
        }
    };
    #[cfg(target_os = "linux")]
    if !matches!(
        observer
            .as_ref()
            .and_then(|observer| observer.known_process_group_empty().ok()),
        Some(true)
    ) {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Quiescence,
            quiescent: false,
        };
    }
    #[cfg(not(target_os = "linux"))]
    let Some(status) = status else {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Exit,
            quiescent: false,
        };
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
    progress: Option<Arc<AtomicU64>>,
) -> io::Result<CapturedOutput> {
    let remaining = AtomicU64::new(limit);
    let output = tokio::try_join!(
        capture_check_pipe(stdout, &remaining, progress.as_ref()),
        capture_check_pipe(stderr, &remaining, progress.as_ref())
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
    progress: Option<&Arc<AtomicU64>>,
) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let len = input.read(&mut chunk).await?;
        if len == 0 {
            return Ok(bytes);
        }
        if let Some(counter) = progress {
            counter.fetch_add(len as u64, Ordering::Relaxed);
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

async fn settle_interrupted(
    interrupted: InterruptedProcess<'_>,
    stop: StopReason,
    io: ProcessIo,
) -> ProcessOutcome {
    let InterruptedProcess {
        child,
        observer,
        custody,
        mut status,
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
    #[cfg(target_os = "linux")]
    let root_exit_observed = root_exit_observed || child.try_wait_exit_unreaped().unwrap_or(false);
    let exit_was_known_before_cleanup = root_exit_observed;
    // Signal before wait() reaps a Unix group leader and drops its signal identity.
    let _ = child.terminate();
    #[cfg(target_os = "linux")]
    let quiescent = {
        let mut root_exit_observed = root_exit_observed;
        settle_linux_custody(child, observer, &mut root_exit_observed, &mut status).await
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
                wait_for_quiescence(child, observer, cleanup_deadline).await,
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
                wait_for_quiescence(child, observer, Instant::now() + CLEANUP_GRACE).await,
                Ok(true)
            )
        };
        quiescent
    };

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
    if exit_was_known_before_cleanup && !status.success() {
        let capture = stdout.map(|stdout| ProcessCapture {
            stdout: stdout.stdout.bytes,
            stdout_complete: !stdout.stdout.exceeded,
            stderr,
            status,
            custody,
            check_stderr: stdout.check_stderr,
            check_executable,
        });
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

    let StopReason::Failure(reason) = stop else {
        unreachable!("unknown stop reasons returned above");
    };
    let output_limit = reason == ProcessFailure::OutputLimit;
    let Some(stdout) = stdout else {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    };
    if output_limit && !stdout.stdout.exceeded {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    }
    if !output_limit && stdout.stdout.exceeded {
        return ProcessOutcome::Unknown {
            reason: ProcessUncertainty::Stdout,
            quiescent: true,
        };
    }
    if !output_limit && !status.success() {
        return ProcessOutcome::Failed {
            reason,
            capture: Some(ProcessCapture {
                stdout: stdout.stdout.bytes,
                stdout_complete: true,
                stderr,
                status,
                custody,
                check_stderr: stdout.check_stderr,
                check_executable,
            }),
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
        capture: Some(ProcessCapture {
            stdout: stdout.stdout.bytes,
            stdout_complete: !stdout.stdout.exceeded,
            stderr,
            status,
            custody,
            check_stderr: stdout.check_stderr,
            check_executable,
        }),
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
            Self::Failure(_) => None,
        }
    }
}

async fn terminate_and_wait(child: &mut OwnedChild, observer: Option<&CustodyObserver>) -> bool {
    let _ = child.terminate();
    #[cfg(target_os = "linux")]
    {
        let mut root_exit_observed = false;
        let mut status = None;
        return settle_linux_custody(child, observer, &mut root_exit_observed, &mut status).await;
    }
    #[cfg(not(target_os = "linux"))]
    {
        let deadline = Instant::now() + CLEANUP_GRACE;
        let status = matches!(timeout_at(deadline, child.wait()).await, Ok(Ok(_)));
        status
            && matches!(
                wait_for_quiescence(child, observer, deadline).await,
                Ok(true)
            )
    }
}

async fn wait_for_quiescence(
    child: &mut OwnedChild,
    observer: Option<&CustodyObserver>,
    deadline: Instant,
) -> Result<bool, ()> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        let _ = observer;
        let remaining = deadline.saturating_duration_since(Instant::now());
        wait_family_empty(child, remaining).await.map_err(|_| ())
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let _ = child;
        let Some(observer) = observer else {
            return Ok(false);
        };
        loop {
            match observer.known_process_group_empty().map_err(|_| ())? {
                true => return Ok(true),
                false if Instant::now() >= deadline => return Ok(false),
                false => {
                    sleep_until((Instant::now() + Duration::from_millis(50)).min(deadline)).await;
                }
            }
        }
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (child, observer, deadline);
        Ok(false)
    }
}

async fn wait_for_quiescence_unbounded(
    child: &mut OwnedChild,
    observer: Option<&CustodyObserver>,
) -> Result<bool, ()> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        let _ = observer;
        loop {
            match wait_family_empty(child, Duration::from_secs(5)).await {
                Ok(true) => return Ok(true),
                Ok(false) => continue,
                Err(_) => return Err(()),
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
            match observer.known_process_group_empty().map_err(|_| ())? {
                true => return Ok(true),
                false => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (child, observer);
        Ok(false)
    }
}

fn observe_check_stall(stall: &mut Option<CheckStallWatch>, observer: Option<&CustodyObserver>) {
    use eliot_plugin::process_activity::StallObservation;

    let Some(watch) = stall.as_mut() else {
        return;
    };
    if watch.reported {
        return;
    }
    let Some(observer) = observer else {
        return;
    };
    let activity = observer.activity_snapshot();
    let output = watch.output_bytes.load(Ordering::Relaxed);
    let observation = watch.detector.observe(
        std::time::Instant::now(),
        output,
        activity,
        eliot_core::limits::NATIVE_PROGRESS_WINDOW,
    );
    if observation != StallObservation::Stalled {
        return;
    }
    let (Some(cpu_time_ns), Some(read_bytes), Some(written_bytes)) = (
        activity.cpu_time_ns,
        activity.read_bytes,
        activity.written_bytes,
    ) else {
        return;
    };
    let quiet_ms = watch
        .detector
        .observed_quiet_duration(std::time::Instant::now())
        .as_millis() as u64;
    watch.reported = true;
    let _ = watch.tx.try_send(CheckStallEvidence {
        quiet_ms,
        cpu_time_ns,
        read_bytes,
        written_bytes,
        output_bytes: output,
    });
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

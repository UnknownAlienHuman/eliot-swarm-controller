use std::io;
use std::os::windows::io::AsRawHandle;
use std::os::windows::process::ExitStatusExt;
use std::process::ExitStatus;
use std::sync::OnceLock;
use std::time::Duration;

use eliot_client::platform::windows::ProcessHandle;
use eliot_core::{Error, ErrorCode, ProcessIdentity, ProcessState, Result};
use tokio::process::{Child, Command};
use windows_sys::Wdk::System::SystemInformation::{
    SYSTEM_INFORMATION_CLASS, SystemTimeOfDayInformation,
};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_PIPE_BUSY, HANDLE, NTSTATUS, WAIT_OBJECT_0,
    WAIT_TIMEOUT,
};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::LibraryLoader::{
    GET_MODULE_HANDLE_EX_FLAG_PIN, GetModuleHandleExW, GetProcAddress,
};
use windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId;
use windows_sys::Win32::System::Threading::{
    CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW, GetExitCodeProcess, PROCESS_TERMINATE,
    TerminateProcess, WaitForSingleObject,
};

const POLL: Duration = Duration::from_millis(50);

fn io_error(action: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

fn custody_error(code: ErrorCode, message: impl Into<String>) -> Error {
    Error::new(code, message.into())
}

/// A detached process pinned by an exact PID/start-time identity and a live
/// query/synchronize handle. The caller owns the child pipes separately.
pub(crate) struct DetachedProcess {
    identity: ProcessIdentity,
    handle: ProcessHandle,
}

impl DetachedProcess {
    pub(crate) fn open(identity: ProcessIdentity) -> Result<Self> {
        let handle = eliot_client::platform::windows::verified_process(
            identity.pid,
            identity.start_time,
            PROCESS_TERMINATE,
        )?;
        Ok(Self { identity, handle })
    }

    pub(crate) fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    pub(crate) fn try_wait(&self) -> Result<Option<ExitStatus>> {
        // SAFETY: the owned handle is live for the duration of this query.
        let state = unsafe { WaitForSingleObject(self.handle.raw(), 0) };
        if state == WAIT_TIMEOUT {
            return Ok(None);
        }
        if state != WAIT_OBJECT_0 {
            return Err(io_error(
                "wait for detached process",
                io::Error::last_os_error(),
            ));
        }
        let mut code = 0u32;
        // SAFETY: the process handle and output pointer are valid.
        if unsafe { GetExitCodeProcess(self.handle.raw(), &mut code) } == 0 {
            return Err(io_error(
                "read detached process exit code",
                io::Error::last_os_error(),
            ));
        }
        Ok(Some(ExitStatus::from_raw(code)))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Poll only this retained exact process handle until its caller's wait deadline."
    )]
    pub(crate) async fn wait(&mut self) -> Result<ExitStatus> {
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            tokio::time::sleep(POLL).await;
        }
    }

    pub(crate) fn terminate(&self) -> Result<()> {
        // SAFETY: the exact identity was verified when this handle was opened;
        // TerminateProcess acts only on this owned kernel handle.
        if unsafe { TerminateProcess(self.handle.raw(), 1) } == 0 {
            return Err(io_error(
                "terminate detached process",
                io::Error::last_os_error(),
            ));
        }
        Ok(())
    }
}

/// Start a child outside the caller's Job. Breakaway failure is refusal: the
/// child is never accepted under inherited custody.
#[expect(
    clippy::disallowed_types,
    reason = "The Runtime launcher owns this Windows process command."
)]
pub(crate) fn spawn_detached(
    mut command: Command,
    boot_id: &str,
) -> std::result::Result<(Child, ProcessIdentity), crate::platform::custody::AgentSpawnError> {
    use std::os::windows::process::CommandExt;

    command
        .as_std_mut()
        .creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB);
    command.kill_on_drop(false);
    let child = command.spawn().map_err(|error| {
        let code = error.raw_os_error();
        let kind = if code == Some(ERROR_ACCESS_DENIED as i32) {
            ErrorCode::ProcessCustodyUnproven
        } else {
            ErrorCode::NativeNotDispatched
        };
        crate::platform::custody::AgentSpawnError::NotSpawned(Error::new(
            kind,
            format!("spawn detached Windows Runtime: {error}"),
        ))
    })?;
    let pid = child.id().ok_or_else(|| {
        crate::platform::custody::AgentSpawnError::Uncertain(custody_error(
            ErrorCode::ProcessIdentity,
            "detached Runtime has no process ID",
        ))
    })?;
    let process = child.raw_handle().ok_or_else(|| {
        crate::platform::custody::AgentSpawnError::Uncertain(custody_error(
            ErrorCode::ProcessHandleUnavailable,
            "Tokio did not expose the detached Runtime process handle",
        ))
    })?;
    let mut in_job = 0;
    // A null Job handle asks Windows whether the process belongs to any Job.
    // SAFETY: process is the live child handle and the output pointer is valid.
    if unsafe { IsProcessInJob(process, std::ptr::null_mut(), &mut in_job) } == 0 {
        let error = io::Error::last_os_error();
        // SAFETY: the handle is for the exact child awaiting bootstrap.
        let _ = unsafe { TerminateProcess(process, 1) };
        return Err(crate::platform::custody::AgentSpawnError::Uncertain(
            io_error("verify detached Runtime Job membership", error),
        ));
    }
    if in_job != 0 {
        // SAFETY: the handle is for the exact child awaiting bootstrap.
        let _ = unsafe { TerminateProcess(process, 1) };
        return Err(crate::platform::custody::AgentSpawnError::Uncertain(
            custody_error(
                ErrorCode::ProcessCustodyUnproven,
                "detached Runtime remained in an enclosing Windows Job",
            ),
        ));
    }
    let start_time = match super::process_start_time(pid) {
        Ok(value) => value,
        Err(error) => {
            let _ = unsafe { TerminateProcess(process, 1) };
            return Err(crate::platform::custody::AgentSpawnError::Uncertain(error));
        }
    };
    let identity = ProcessIdentity {
        pid,
        host_boot_id: boot_id.to_owned(),
        start_time,
    };
    if let Err(error) = DetachedProcess::open(identity.clone()) {
        let _ = unsafe { TerminateProcess(process, 1) };
        return Err(crate::platform::custody::AgentSpawnError::Uncertain(error));
    }
    Ok((child, identity))
}

use eliot_plugin::{Peer, PeerClient, RpcRequest, peer::journal::Binding};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout_at};

const ATTACH_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BOOTSTRAP_BYTES: usize = 16 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bootstrap {
    pub binding: Binding,
    pub job_name: String,
    pub boot_id: String,
    data_scope: String,
    proof_key: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    binding: Binding,
    process: ProcessIdentity,
}

impl Bootstrap {
    pub(crate) fn new(
        binding: Binding,
        job_name: String,
        data_scope: String,
        owner_token: &str,
    ) -> Result<Self> {
        let material = serde_json::to_vec(&(
            "runtime attach v1",
            &binding,
            &job_name,
            &data_scope,
            owner_token,
        ))
        .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime attachment binding"))?;
        Ok(Self {
            binding,
            job_name,
            boot_id: boot_id()?.clone(),
            data_scope,
            proof_key: eliot_core::task_revision_digest(&material),
        })
    }

    pub(crate) fn source_credential(&self) -> String {
        eliot_core::task_revision_digest(format!("runtime source v1:{}", self.proof_key).as_bytes())
    }

    fn pipe_name(&self) -> Result<String> {
        let material = serde_json::to_vec(&(&self.job_name, &self.binding, &self.data_scope))
            .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime pipe binding"))?;
        Ok(format!(
            r"\\.\pipe\swarm-runtime-{}",
            eliot_core::task_revision_digest(&material)
        ))
    }

    pub(crate) async fn send(&self, input: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        write_record(input, self).await
    }

    pub(crate) async fn attach(
        &self,
        identity: &ProcessIdentity,
        launched: bool,
    ) -> Result<NamedPipeClient> {
        if identity.host_boot_id != self.boot_id {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Retained Runtime belongs to a different Windows boot",
            ));
        }
        let started = Instant::now();
        let endpoint = self.pipe_name()?;
        let process = DetachedProcess::open(identity.clone())?;
        let mut stream = loop {
            match ClientOptions::new().open(&endpoint) {
                Ok(stream) => break stream,
                Err(error)
                    if started.elapsed() < ATTACH_TIMEOUT
                        && (error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
                            || (launched
                                && error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32))) =>
                {
                    if process.try_wait()?.is_some() {
                        return Err(Error::new(
                            ErrorCode::ProcessGone,
                            "Runtime exited before attachment",
                        ));
                    }
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "Bounded wait for this newly launched Runtime's pipe."
                    )]
                    tokio::time::sleep(POLL).await;
                }
                Err(error) => return Err(io_error("open retained Runtime pipe", error)),
            }
        };
        if pipe_server_pid(&stream)? != identity.pid || process.try_wait()?.is_some() {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Runtime pipe server does not match its exact retained process",
            ));
        }
        let pipe = &mut stream;
        timeout_at(started + ATTACH_TIMEOUT, async move {
            write_record(pipe, &self.proof_key).await?;
            let hello: Hello = read_record(pipe).await?;
            if hello.binding != self.binding || &hello.process != identity {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Runtime pipe did not prove the original start, boot and process birth",
                ));
            }
            if process.try_wait()?.is_some() {
                return Err(Error::new(
                    ErrorCode::ProcessGone,
                    "Runtime exited during attachment",
                ));
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Timeout, "Runtime authentication timed out"))??;
        Ok(stream)
    }
}

/// Internal executable entrypoint for the detached Codex adapter.
pub async fn run_detached_codex_runtime<F, R>(run: R) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    R: FnOnce(
        Binding,
        mpsc::Receiver<(RpcRequest, PeerClient)>,
        watch::Receiver<Option<PeerClient>>,
    ) -> F,
{
    let bootstrap: Bootstrap = read_record(&mut tokio::io::stdin()).await?;
    bootstrap.binding.scope.validate()?;
    eliot_core::validate_command_id(&bootstrap.binding.start_op_id)?;
    let pid = std::process::id();
    let process = ProcessIdentity {
        pid,
        host_boot_id: bootstrap.boot_id.clone(),
        start_time: super::process_start_time(pid)?,
    };
    let endpoint = bootstrap.pipe_name()?;
    let server = super::create_pipe_server(&endpoint, true)?;
    let job = super::Job::new_named_kill_on_close(&bootstrap.job_name)?;
    let hello = Hello {
        binding: bootstrap.binding,
        process,
    };
    let (request, receive) = mpsc::channel(16);
    let (connection, watch) = watch::channel(None);
    let driver = serve_attachments(
        server,
        &endpoint,
        &bootstrap.proof_key,
        &hello,
        &request,
        &connection,
    );
    let adapter = eliot_plugin::native_transport::with_runtime_spawner(
        Box::new(move |command| {
            crate::platform::custody::spawn_windows_job_child(command, &job, true, |_| Ok(()))
                .map_err(crate::platform::custody::AgentSpawnError::into_error)
        }),
        run(hello.binding.clone(), receive, watch),
    );
    tokio::select! {
        result = adapter => result,
        result = driver => result,
    }
}

const BOOT_ID_PREFIX: &str = "windows-kernel-boot-filetime:";

pub(crate) fn is_retained_runtime(identity: &ProcessIdentity) -> bool {
    identity.host_boot_id.starts_with(BOOT_ID_PREFIX)
        || identity.host_boot_id.starts_with("windows-wmi-last-boot:")
}

/// A live PID with different birth evidence is an ambiguity, not exit proof.
/// A missing PID or a signalled handle to the same birth proves root exit
/// without relying on the boot timestamp, which can change on a clock step.
pub(crate) fn retained_root_alive(identity: &ProcessIdentity) -> Result<bool> {
    use eliot_client::platform::windows::{
        filetime_ticks, observed_process_state, open_observed_process,
    };

    let (handle, birth, _, _) = match open_observed_process(identity.pid) {
        Ok(observed) => observed,
        Err(error) if error.code == ErrorCode::ProcessGone => return Ok(false),
        Err(error) => return Err(error),
    };
    if filetime_ticks(birth) != identity.start_time {
        return Err(custody_error(
            ErrorCode::ProcessIdentity,
            "Retained Runtime PID now has a different process birth",
        ));
    }
    if observed_process_state(&handle)? == ProcessState::Exited {
        return Ok(false);
    }
    matches_boot(&identity.host_boot_id)
}

/// Stop an exact recorded Runtime without relying on its control pipe. The
/// Runtime owns the Job handle. Holding a Job handle while terminating the
/// root would delay the kill-on-close that stops the harness.
pub(crate) async fn terminate_retained(
    identity: &ProcessIdentity,
    job_name: &str,
    until: Instant,
) -> Result<()> {
    if retained_root_alive(identity)? {
        match DetachedProcess::open(identity.clone()) {
            Ok(mut root) => {
                if let Err(error) = root.terminate()
                    && root.try_wait()?.is_none()
                {
                    return Err(error);
                }
                timeout_at(until, root.wait())
                    .await
                    .map_err(|_| retained_exit_unproven())??;
            }
            Err(error) if retained_root_alive(identity)? => return Err(error),
            Err(_) => {}
        }
    }
    loop {
        if super::named_job_closed(job_name)? {
            return Ok(());
        }
        if Instant::now() >= until {
            return Err(retained_exit_unproven());
        }
        tokio::time::sleep_until((Instant::now() + POLL).min(until)).await;
    }
}

fn retained_exit_unproven() -> Error {
    custody_error(
        ErrorCode::ProcessCustodyUnproven,
        "Retained Runtime root exit or harness Job closure could not be confirmed",
    )
}

pub(crate) fn matches_boot(identity: &str) -> Result<bool> {
    if identity.starts_with(BOOT_ID_PREFIX) {
        if boot_id()? == identity {
            return Ok(true);
        }
        // The kernel boot timestamp can move with a wall-clock correction.
        // A mismatch refuses adoption without granting evidence of exit.
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Retained Windows Runtime boot time differs from the current kernel boot time",
        ));
    }
    if identity.starts_with("windows-wmi-last-boot:") {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Retained Windows Runtime used a different boot time source",
        ));
    }
    Ok(super::host_boot_id()? == identity)
}

fn boot_id() -> Result<&'static String> {
    static BOOT_ID: OnceLock<Result<String>> = OnceLock::new();
    BOOT_ID
        .get_or_init(query_boot_id)
        .as_ref()
        .map_err(Clone::clone)
}

fn query_boot_id() -> Result<String> {
    // The SDK declares this 48-byte result opaque. On Windows its first two
    // aligned LARGE_INTEGERs are the boot and current times in FILETIME units.
    #[repr(C, align(8))]
    #[derive(Default)]
    struct TimeOfDay {
        boot_time: i64,
        current_time: i64,
        reserved: [u8; 32],
    }
    type QuerySystemInformation = unsafe extern "system" fn(
        SYSTEM_INFORMATION_CLASS,
        *mut std::ffi::c_void,
        u32,
        *mut u32,
    ) -> NTSTATUS;

    let mut module = std::ptr::null_mut();
    // SAFETY: the module name is NUL-terminated and the out pointer is writable.
    if unsafe {
        GetModuleHandleExW(
            GET_MODULE_HANDLE_EX_FLAG_PIN,
            windows_sys::w!("ntdll.dll"),
            &mut module,
        )
    } == 0
    {
        return Err(io_error(
            "resolve Windows kernel time API",
            io::Error::last_os_error(),
        ));
    }
    // SAFETY: the module handle is pinned and the export name is NUL-terminated.
    let export = unsafe { GetProcAddress(module, c"NtQuerySystemInformation".as_ptr().cast()) };
    let export = export.ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "Windows kernel time API is unavailable",
        )
    })?;
    // SAFETY: this is the windows-sys ABI for the named ntdll export.
    let query = unsafe {
        std::mem::transmute::<unsafe extern "system" fn() -> isize, QuerySystemInformation>(export)
    };
    let mut times = TimeOfDay::default();
    let size = std::mem::size_of::<TimeOfDay>() as u32;
    let mut written = 0;
    // SAFETY: the output and length point to initialized, writable storage.
    let status = unsafe {
        query(
            SystemTimeOfDayInformation,
            (&raw mut times).cast(),
            size,
            &mut written,
        )
    };
    if status != 0
        || written != size
        || times.boot_time <= 0
        || times.boot_time > times.current_time
    {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            format!("Windows did not report a valid kernel boot time (NTSTATUS {status:#010x})"),
        ));
    }
    Ok(format!("{BOOT_ID_PREFIX}{}", times.boot_time))
}

async fn serve_attachments(
    mut server: NamedPipeServer,
    endpoint: &str,
    proof_key: &str,
    hello: &Hello,
    requests: &mpsc::Sender<(RpcRequest, PeerClient)>,
    connection: &watch::Sender<Option<PeerClient>>,
) -> Result<()> {
    let mut awaiting_first = true;
    loop {
        if awaiting_first {
            tokio::time::timeout(ATTACH_TIMEOUT, server.connect())
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Timeout,
                        "Runtime has no initial daemon attachment",
                    )
                })?
                .map_err(|error| io_error("accept Runtime attachment", error))?;
        } else {
            server
                .connect()
                .await
                .map_err(|error| io_error("accept Runtime attachment", error))?;
        }
        let handshake = async {
            let proof: String = read_record(&mut server).await?;
            if proof != proof_key {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Runtime attachment authentication failed",
                ));
            }
            write_record(&mut server, hello).await
        };
        if matches!(
            tokio::time::timeout(ATTACH_TIMEOUT, handshake).await,
            Ok(Ok(()))
        ) {
            awaiting_first = false;
            let (reader, writer) = tokio::io::split(server);
            let peer = Peer::from_io(reader, writer);
            connection.send_replace(Some(peer.client()));
            peer.forward_requests(requests.clone()).await;
            connection.send_replace(None);
            server = super::create_pipe_server(endpoint, true)?;
        } else {
            server
                .disconnect()
                .map_err(|error| io_error("reject Runtime attachment", error))?;
        }
    }
}

async fn write_record(
    stream: &mut (impl AsyncWrite + Unpin),
    value: &impl Serialize,
) -> Result<()> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode Runtime attachment frame"))?;
    if bytes.len() > MAX_BOOTSTRAP_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidFrame,
            "oversized Runtime attachment frame",
        ));
    }
    stream
        .write_u32(bytes.len() as u32)
        .await
        .map_err(|error| io_error("write Runtime attachment size", error))?;
    stream
        .write_all(&bytes)
        .await
        .map_err(|error| io_error("write Runtime attachment frame", error))?;
    stream
        .flush()
        .await
        .map_err(|error| io_error("flush Runtime attachment frame", error))
}

async fn read_record<T: DeserializeOwned>(stream: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    let size = stream
        .read_u32()
        .await
        .map_err(|error| io_error("read Runtime attachment size", error))? as usize;
    if size > MAX_BOOTSTRAP_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidFrame,
            "oversized Runtime attachment frame",
        ));
    }
    let mut bytes = vec![0; size];
    stream
        .read_exact(&mut bytes)
        .await
        .map_err(|error| io_error("read Runtime attachment frame", error))?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::new(ErrorCode::InvalidFrame, "invalid Runtime attachment frame"))
}

pub(crate) fn pipe_server_pid(
    pipe: &tokio::net::windows::named_pipe::NamedPipeClient,
) -> Result<u32> {
    let mut pid = 0u32;
    // SAFETY: the connected pipe handle is valid and pid is writable.
    if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle() as HANDLE, &mut pid) } == 0 {
        return Err(io_error(
            "read Runtime pipe server process ID",
            io::Error::last_os_error(),
        ));
    }
    if pid == 0 {
        return Err(custody_error(
            ErrorCode::ProcessIdentity,
            "Runtime pipe server returned an empty process ID",
        ));
    }
    Ok(pid)
}

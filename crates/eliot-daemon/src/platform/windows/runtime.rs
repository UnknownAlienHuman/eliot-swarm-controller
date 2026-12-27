use std::io;
use std::os::windows::io::AsRawHandle;
use std::os::windows::process::ExitStatusExt;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use eliot_client::platform::windows::ProcessHandle;
use eliot_core::{Error, ErrorCode, ProcessIdentity, Result};
use eliot_plugin::sync::LockExt;
use tokio::process::{Child, Command};
use windows_sys::Wdk::System::SystemInformation::{
    NtQuerySystemInformation, SystemTimeOfDayInformation,
};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_PIPE_BUSY, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId;
use windows_sys::Win32::System::Threading::{
    CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW, CloseThreadpoolWait, CreateThreadpoolWait,
    GetExitCodeProcess, PROCESS_TERMINATE, PTP_CALLBACK_INSTANCE, PTP_WAIT, SetThreadpoolWait,
    TerminateProcess, WaitForSingleObject, WaitForThreadpoolWaitCallbacks,
};

/// A single kernel wait. Disarm and join the callback before releasing either
/// the process handle or its notification, including on async cancellation.
pub(super) async fn wait_process(handle: Arc<Mutex<ProcessHandle>>) -> Result<()> {
    use tokio::sync::Notify;
    struct Registration(PTP_WAIT);
    impl Drop for Registration {
        fn drop(&mut self) {
            // SAFETY: this registration owns the wait until all callbacks finish.
            unsafe {
                SetThreadpoolWait(self.0, std::ptr::null_mut(), std::ptr::null());
                WaitForThreadpoolWaitCallbacks(self.0, 1);
                CloseThreadpoolWait(self.0);
            }
        }
    }
    unsafe extern "system" fn exited(
        _: PTP_CALLBACK_INSTANCE,
        context: *mut std::ffi::c_void,
        _: PTP_WAIT,
        _: u32,
    ) {
        // SAFETY: the boxed Notify outlives the registration and its callbacks.
        unsafe { &*context.cast::<Notify>() }.notify_one();
    }
    let signal = Box::new(Notify::new());
    // SAFETY: the context has a stable address and is dropped after registration.
    let wait = unsafe {
        CreateThreadpoolWait(
            Some(exited),
            std::ptr::from_ref(&*signal).cast_mut().cast(),
            std::ptr::null(),
        )
    };
    if wait == 0 {
        return Err(io_error(
            "register process exit wait",
            io::Error::last_os_error(),
        ));
    }
    let _registration = Registration(wait);
    // SAFETY: handle owns the process through disarm. A null deadline waits for exit only.
    unsafe { SetThreadpoolWait(wait, handle.lock_recover().raw(), std::ptr::null()) };
    signal.notified().await;
    Ok(())
}

const POLL: Duration = Duration::from_millis(50);

fn io_error(action: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

fn custody_error(code: ErrorCode, message: impl Into<String>) -> Error {
    Error::new(code, message.into())
}

/// A detached process pinned by an exact PID/start-time identity and a live
/// query/synchronize handle. The caller owns the child pipes separately.
#[derive(Clone)]
pub(crate) struct DetachedProcess {
    identity: ProcessIdentity,
    handle: Arc<Mutex<ProcessHandle>>,
    authenticated_legacy_job: Option<String>,
}

impl DetachedProcess {
    fn open(identity: ProcessIdentity) -> Result<Self> {
        let handle = match eliot_client::platform::windows::verified_process(
            identity.pid,
            identity.start_time,
            PROCESS_TERMINATE,
        ) {
            Ok(handle) => handle,
            Err(error) => {
                if !super::process_snapshot_contains_identity(identity.pid, identity.start_time)? {
                    return Err(runtime_exited());
                }
                return Err(error);
            }
        };
        Ok(Self {
            identity,
            handle: Arc::new(Mutex::new(handle)),
            authenticated_legacy_job: None,
        })
    }

    pub(crate) fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    pub(crate) fn try_wait(&self) -> Result<Option<ExitStatus>> {
        let handle = self.handle.lock_recover();
        // SAFETY: the owned handle is live for the duration of this query.
        let state = unsafe { WaitForSingleObject(handle.raw(), 0) };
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
        if unsafe { GetExitCodeProcess(handle.raw(), &mut code) } == 0 {
            return Err(io_error(
                "read detached process exit code",
                io::Error::last_os_error(),
            ));
        }
        Ok(Some(ExitStatus::from_raw(code)))
    }

    pub(crate) async fn wait(&mut self) -> Result<ExitStatus> {
        wait_process(Arc::clone(&self.handle)).await?;
        self.try_wait()?.ok_or_else(|| {
            custody_error(
                ErrorCode::ProcessCustodyUnproven,
                "Runtime exit was not confirmed",
            )
        })
    }

    fn named_job_membership(&self, job_name: &str) -> Result<Option<bool>> {
        super::process_in_named_job(job_name, &self.handle.lock_recover())
    }

    fn can_terminate(&self, job_name: &str) -> Result<bool> {
        if self.authenticated_legacy_job.as_deref() == Some(job_name) {
            return Ok(true);
        }
        Ok(self.named_job_membership(job_name)? == Some(true))
    }

    pub(crate) fn terminate(&self, job_name: &str) -> Result<()> {
        if !self.can_terminate(job_name)? {
            return Err(custody_error(
                ErrorCode::ProcessCustodyUnproven,
                "The Windows Runtime has no Job membership or authenticated attachment",
            ));
        }
        let handle = self.handle.lock_recover();
        // SAFETY: Job membership or the legacy handshake authorized this
        // exact pinned handle. Clones share that handle without reopening a PID.
        if unsafe { TerminateProcess(handle.raw(), 1) } == 0 {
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
        if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) {
            return crate::platform::custody::AgentSpawnError::NotSpawned(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                format!("spawn detached Windows Runtime: {error}"),
            ));
        }
        crate::platform::custody::spawn_io_error("spawn detached Windows Runtime", error)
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

use super::super::runtime_protocol::{Bootstrap, Hello, read_record};
use eliot_plugin::peer::{AttachmentDriver, RuntimeAttachment};
use eliot_plugin::{Peer, PeerClient, RpcRequest, peer::journal::Binding};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};

const ATTACH_TIMEOUT: Duration = Duration::from_secs(10);
/// Supplies the legacy marker for new Runtime records and hellos, which
/// older daemons use to recognize detached Runtimes after a rollback.
pub(crate) fn legacy_boot_id() -> Result<String> {
    // The SDK describes this 48-byte result as opaque. The first two aligned
    // LARGE_INTEGERs hold the boot and current times in FILETIME units.
    #[repr(C, align(8))]
    #[derive(Default)]
    struct TimeOfDay {
        boot_time: i64,
        current_time: i64,
        reserved: [u8; 32],
    }
    let mut times = TimeOfDay::default();
    let size = std::mem::size_of::<TimeOfDay>() as u32;
    let mut written = 0;
    // SAFETY: the output and length point to initialized, writable storage.
    let status = unsafe {
        NtQuerySystemInformation(
            SystemTimeOfDayInformation,
            (&raw mut times).cast(),
            size,
            &mut written,
        )
    };
    if status != 0 || written != size || !(1..=times.current_time).contains(&times.boot_time) {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            format!("Windows did not report a valid kernel boot time (NTSTATUS {status:#010x})"),
        ));
    }
    Ok(format!("windows-kernel-boot-filetime:{}", times.boot_time))
}

impl Bootstrap {
    fn pipe_name(&self) -> Result<String> {
        Ok(format!(
            r"\\.\pipe\swarm-runtime-{}",
            self.endpoint_digest()?
        ))
    }

    pub(crate) async fn attach(
        &self,
        identity: &ProcessIdentity,
        launched: bool,
    ) -> Result<(NamedPipeClient, DetachedProcess)> {
        let process = DetachedProcess::open(identity.clone())?;
        self.attach_pinned(process, launched, Instant::now() + ATTACH_TIMEOUT)
            .await
    }

    async fn attach_pinned(
        &self,
        mut process: DetachedProcess,
        launched: bool,
        until: Instant,
    ) -> Result<(NamedPipeClient, DetachedProcess)> {
        let endpoint = self.pipe_name()?;
        let mut stream = loop {
            match ClientOptions::new().open(&endpoint) {
                Ok(stream) => break stream,
                Err(error)
                    if Instant::now() < until
                        && (error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
                            || (launched
                                && error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32))) =>
                {
                    if process.try_wait()?.is_some() {
                        return Err(runtime_exited());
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
        if process.try_wait()?.is_some() {
            return Err(runtime_exited());
        }
        let identity = process.identity();
        if pipe_server_pid(&stream)? != identity.pid {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Runtime pipe server does not match its exact retained process",
            ));
        }
        timeout_at(until, self.authenticate(&mut stream, identity))
            .await
            .map_err(|_| Error::new(ErrorCode::Timeout, "Runtime authentication timed out"))??;
        if process.try_wait()?.is_some() {
            return Err(runtime_exited());
        }
        let membership = process.named_job_membership(&self.job_name)?;
        if membership.is_none() || (launched && membership != Some(true)) {
            return Err(custody_error(
                ErrorCode::ProcessCustodyUnproven,
                "The Windows Runtime did not prove its named Job",
            ));
        }
        // Current Runtimes join before serving the pipe and remain members
        // while alive. A retained nonmember uses the original legacy proof.
        if membership == Some(false) {
            process.authenticated_legacy_job = Some(self.job_name.clone());
        }
        Ok((stream, process))
    }
}

fn runtime_exited() -> Error {
    custody_error(
        ErrorCode::ProcessGone,
        "The recorded Windows Runtime exited",
    )
}

/// Internal executable entrypoint for a detached native adapter.
pub async fn run_detached_runtime<F, R>(run: R) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    R: FnOnce(Binding, mpsc::Receiver<(RpcRequest, PeerClient)>, RuntimeAttachment) -> F,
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
    let job = super::Job::new_named_kill_on_close(&bootstrap.job_name)?;
    job.assign_current_process()?;
    // This executable is itself a Job member. Keep its ownership handle
    // until Windows closes it on process exit, after normal Runtime shutdown.
    let job = std::mem::ManuallyDrop::new(job);
    let server = super::create_pipe_server(&endpoint, true)?;
    let hello = Hello {
        binding: bootstrap.binding.clone(),
        process,
    };
    let (request, receive) = mpsc::channel(16);
    let (connection, attachment) = RuntimeAttachment::channel();
    let driver = serve_attachments(server, &endpoint, &bootstrap, &hello, &request, connection);
    let adapter = eliot_plugin::native_transport::with_runtime_spawner(
        Box::new(move |command| {
            crate::platform::custody::spawn_windows_job_child(command, &job).map_err(|error| {
                match error {
                    crate::platform::custody::AgentSpawnError::NotSpawned(error)
                    | crate::platform::custody::AgentSpawnError::ProgramUnrunnable(error) => {
                        error.with_code(ErrorCode::NativeSpawnRefused)
                    }
                    crate::platform::custody::AgentSpawnError::Uncertain(error) => error,
                }
            })
        }),
        // Keep the adapter's request loop out of the task-local scope and
        // select state. Carrying it inline overflows the debug Codex stack.
        Box::pin(run(hello.binding.clone(), receive, attachment)),
    );
    tokio::select! {
        result = adapter => result,
        result = driver => result,
    }
}

/// Stop an exact recorded Runtime. Job members can be signalled directly.
/// Legacy roots need their original scoped attachment on the pinned handle.
pub(crate) async fn terminate_retained(
    identity: &ProcessIdentity,
    job_name: &str,
    attached: Option<DetachedProcess>,
    legacy_bootstrap: impl Future<Output = Result<Bootstrap>>,
    until: Instant,
) -> Result<()> {
    if !super::named_job_exists(job_name)? {
        return if retained_runtime_exited(identity, job_name)? {
            Ok(())
        } else {
            Err(retained_exit_unproven())
        };
    }
    match attached.map_or_else(|| DetachedProcess::open(identity.clone()), Ok) {
        Ok(mut root) => {
            if root.try_wait()?.is_none() {
                let mut attachment = None;
                if !root.can_terminate(job_name)? {
                    let bootstrap = legacy_bootstrap.await?;
                    if bootstrap.job_name != job_name {
                        return Err(custody_error(
                            ErrorCode::ScopeMismatch,
                            "Runtime stop named a different Job than the original start",
                        ));
                    }
                    let (stream, authenticated) = bootstrap
                        .attach_pinned(root, false, until.min(Instant::now() + ATTACH_TIMEOUT))
                        .await?;
                    attachment = Some(stream);
                    root = authenticated;
                }
                // TerminateProcess can fail while another caller is ending the
                // process. Observe the pinned handle before deciding custody.
                let termination = root.terminate(job_name);
                drop(attachment);
                timeout_at(until, root.wait())
                    .await
                    .map_err(|_| termination.err().unwrap_or_else(retained_exit_unproven))??;
            }
        }
        Err(error) if error.code != ErrorCode::ProcessGone => return Err(error),
        Err(_) => {}
    }
    loop {
        if retained_runtime_exited(identity, job_name)? {
            return Ok(());
        }
        if Instant::now() >= until {
            return Err(retained_exit_unproven());
        }
        tokio::time::sleep_until((Instant::now() + POLL).min(until)).await;
    }
}

fn retained_runtime_exited(identity: &ProcessIdentity, job_name: &str) -> Result<bool> {
    Ok(
        !super::process_snapshot_contains_identity(identity.pid, identity.start_time)?
            && !super::named_job_exists(job_name)?,
    )
}

fn retained_exit_unproven() -> Error {
    custody_error(
        ErrorCode::ProcessCustodyUnproven,
        "Retained Runtime root exit or harness Job closure could not be confirmed",
    )
}

async fn serve_attachments(
    mut server: NamedPipeServer,
    endpoint: &str,
    bootstrap: &Bootstrap,
    hello: &Hello,
    requests: &mpsc::Sender<(RpcRequest, PeerClient)>,
    mut connection: AttachmentDriver,
) -> Result<()> {
    let mut awaiting_first = true;
    loop {
        let peer = connection
            .accept(async {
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
                    let handshake = async { bootstrap.serve_handshake(&mut server, hello).await };
                    if matches!(
                        tokio::time::timeout(ATTACH_TIMEOUT, handshake).await,
                        Ok(Ok(()))
                    ) {
                        // Reserve the next server before the peer drops the old instance.
                        // Only the initial bind claims the first instance of the pipe.
                        let next = super::create_pipe_server(endpoint, false)?;
                        let (reader, writer) =
                            tokio::io::split(std::mem::replace(&mut server, next));
                        return Ok(Peer::from_io(reader, writer));
                    } else {
                        server
                            .disconnect()
                            .map_err(|error| io_error("reject Runtime attachment", error))?;
                    }
                }
            })
            .await?;
        awaiting_first = false;
        connection.forward(peer, requests.clone()).await;
    }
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

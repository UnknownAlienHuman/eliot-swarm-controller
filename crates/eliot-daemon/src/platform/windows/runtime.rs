use std::io;
use std::os::windows::io::AsRawHandle;
use std::os::windows::process::ExitStatusExt;
use std::process::ExitStatus;
use std::time::Duration;

use eliot_client::platform::windows::ProcessHandle;
use eliot_core::{Error, ErrorCode, ProcessIdentity, ProcessState, Result};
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

    pub(crate) fn require_named_job(&self, job_name: &str) -> Result<()> {
        if !super::process_in_named_job(job_name, &self.handle)? {
            return Err(custody_error(
                ErrorCode::ProcessCustodyUnproven,
                "The exact Windows Runtime is outside its named Job",
            ));
        }
        Ok(())
    }

    pub(crate) fn terminate(&self, job_name: &str) -> Result<()> {
        self.require_named_job(job_name)?;
        // SAFETY: the exact identity was verified when this handle was opened;
        // the named Job check proved membership on this same pinned handle.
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

use super::super::runtime_protocol::{Bootstrap, Hello, read_record};
use eliot_plugin::{Peer, PeerClient, RpcRequest, peer::journal::Binding};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer};
use tokio::sync::{mpsc, watch};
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
    ) -> Result<NamedPipeClient> {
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
        process.require_named_job(&self.job_name)?;
        if pipe_server_pid(&stream)? != identity.pid {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Runtime pipe server does not match its exact retained process",
            ));
        }
        let pipe = &mut stream;
        timeout_at(started + ATTACH_TIMEOUT, async move {
            self.authenticate(pipe, identity).await?;
            if process.try_wait()?.is_some() {
                return Err(runtime_exited());
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Timeout, "Runtime authentication timed out"))??;
        Ok(stream)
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
    let (connection, watch) = watch::channel(None);
    let driver = serve_attachments(server, &endpoint, &bootstrap, &hello, &request, &connection);
    let adapter = eliot_plugin::native_transport::with_runtime_spawner(
        Box::new(move |command| {
            crate::platform::custody::spawn_windows_job_child(command, &job, |_| Ok(()))
                .map_err(crate::platform::custody::AgentSpawnError::into_error)
        }),
        run(hello.binding.clone(), receive, watch),
    );
    tokio::select! {
        result = adapter => result,
        result = driver => result,
    }
}

/// Classifies by the exact root's live kernel Job membership, never its
/// persisted boot marker. Missing or reused exact roots remain Runtime records
/// so retirement can drain their sources and prove closure from Job custody.
pub(crate) fn is_retained_runtime(identity: &ProcessIdentity) -> Result<bool> {
    if identity.pid == 0 || identity.start_time == 0 {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Retained Runtime identity is incomplete",
        ));
    }
    match super::open_observed_process(identity.pid) {
        Ok((process, creation, _, _)) => {
            if eliot_client::platform::windows::filetime_ticks(creation) != identity.start_time
                || eliot_client::platform::windows::observed_process_state(&process)?
                    == ProcessState::Exited
            {
                return Ok(true);
            }
            process_outside_all_jobs(&process)
        }
        Err(error) => {
            if !super::process_snapshot_contains_identity(identity.pid, identity.start_time)? {
                Ok(true)
            } else {
                Err(error)
            }
        }
    }
}

fn process_outside_all_jobs(process: &ProcessHandle) -> Result<bool> {
    let mut in_job = 0;
    // SAFETY: the pinned handle is for the exact process birth; a null Job asks
    // the kernel about membership in any Job.
    if unsafe { IsProcessInJob(process.raw(), std::ptr::null_mut(), &mut in_job) } == 0 {
        return Err(io_error(
            "inspect retained Runtime Job membership",
            io::Error::last_os_error(),
        ));
    }
    Ok(in_job == 0)
}

/// Stop an exact recorded Runtime without relying on its control pipe. The
/// Runtime owns the Job handle. Holding a Job handle while terminating the
/// root would delay the kill-on-close that stops the harness.
pub(crate) async fn terminate_retained(
    identity: &ProcessIdentity,
    job_name: &str,
    until: Instant,
) -> Result<()> {
    if super::named_job_closed(job_name)? {
        return Ok(());
    }
    match DetachedProcess::open(identity.clone()) {
        Ok(mut root) => {
            if root.try_wait()?.is_none() {
                // TerminateProcess can fail while another caller is ending the
                // process. Observe the pinned handle before deciding custody.
                let termination = root.terminate(job_name);
                if termination
                    .as_ref()
                    .is_err_and(|error| error.code == ErrorCode::ProcessCustodyUnproven)
                {
                    return if super::named_job_closed(job_name)? {
                        Ok(())
                    } else {
                        termination
                    };
                }
                timeout_at(until, root.wait())
                    .await
                    .map_err(|_| termination.err().unwrap_or_else(retained_exit_unproven))??;
            }
        }
        Err(error) if error.code != ErrorCode::ProcessGone => return Err(error),
        Err(_) => {}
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

async fn serve_attachments(
    mut server: NamedPipeServer,
    endpoint: &str,
    bootstrap: &Bootstrap,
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
        let handshake = async { bootstrap.serve_handshake(&mut server, hello).await };
        if matches!(
            tokio::time::timeout(ATTACH_TIMEOUT, handshake).await,
            Ok(Ok(()))
        ) {
            awaiting_first = false;
            // Reserve the next server before the peer drops the old instance.
            // Only the initial bind claims the first instance of the pipe.
            let next = super::create_pipe_server(endpoint, false)?;
            let (reader, writer) = tokio::io::split(std::mem::replace(&mut server, next));
            let peer = Peer::from_io(reader, writer);
            connection.send_replace(Some(peer.client()));
            peer.forward_requests(requests.clone()).await;
            connection.send_replace(None);
        } else {
            server
                .disconnect()
                .map_err(|error| io_error("reject Runtime attachment", error))?;
        }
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

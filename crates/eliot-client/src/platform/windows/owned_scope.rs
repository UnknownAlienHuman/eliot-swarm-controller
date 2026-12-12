//! Suspended Windows process family with a receipt-gated lifetime.
//! Caller owns the durable launch operation; this module performs no Store I/O.
//! The operation must serialize prepare/commit/recovery: recovery must not
//! hold a second Job handle while prepare relies on last-handle close.

use super::{
    ProcessAttributes, ProcessHandleList, duplicate_inheritable_handle, explicit_environment,
    filetime_ticks, private_security_descriptor, process_times, verified_process,
    windows_command_line,
};
use crate::io_error;
use eliot_core::{Error, ErrorCode, Result};
use std::ffi::{OsStr, OsString};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{
    DuplicateHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE, SetLastError,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, IsProcessInJob, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation, OpenJobObjectW,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
    EXTENDED_STARTUPINFO_PRESENT, GetCurrentProcess, PROCESS_INFORMATION, ResumeThread,
    STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Identity {
    pub launch: ulid::Ulid,
    pub pid: u32,
    pub birth_filetime: u64,
}

fn native_error(action: &str) -> Error {
    io_error(action, std::io::Error::last_os_error())
}
fn unknown(message: &str) -> Error {
    Error::new(ErrorCode::Unknown, message.to_owned())
}
fn job_name(launch: ulid::Ulid) -> Vec<u16> {
    // Use an operation-specific never-reused ULID; Global permits same host/
    // authorized account observation when the desktop session changes.
    format!(r"Global\EliotOwnedScope.{launch}")
        .encode_utf16()
        .chain([0])
        .collect()
}
fn wide_path(path: &Path) -> Result<Vec<u16>> {
    let bytes: Vec<_> = path.as_os_str().encode_wide().collect();
    if !path.is_absolute() || bytes.contains(&0) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "owned process path must be absolute and NUL-free",
        ));
    }
    Ok(bytes.into_iter().chain([0]).collect())
}
fn arm_kill_on_close(job: &OwnedHandle) -> Result<()> {
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: live Job, correctly sized initialized buffer; this module
    // creates the Job and configures no other limits or breakaway.
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    } == 0
    {
        return Err(native_error("configure owned process Job"));
    }
    Ok(())
}
fn is_member(process: HANDLE, job: &OwnedHandle) -> Result<bool> {
    let mut member = 0;
    // SAFETY: known live handles, writable member flag.
    if unsafe { IsProcessInJob(process, job.as_raw_handle(), &mut member) } == 0 {
        return Err(native_error("verify owned process Job membership"));
    }
    Ok(member != 0)
}

pub struct Prepared {
    identity: Identity,
    process: OwnedHandle,
    thread: OwnedHandle,
    job: OwnedHandle,
}
impl Prepared {
    pub fn identity(&self) -> Identity {
        self.identity
    }

    /// The caller must have committed this exact birth/name receipt. If
    /// retaining the Job or resuming is uncertain, never retry this launch.
    pub fn commit(self, durable: Identity) -> Result<ObservedJob> {
        if self.identity != durable || !is_member(self.process.as_raw_handle(), &self.job)? {
            return Err(unknown("durable birth or process membership changed"));
        }
        let mut child_reference = null_mut();
        // SAFETY: exact held suspended child and its fresh owned Job. A
        // wait-only, noninheritable handle in the child keeps the temporary
        // name alive after the caller exits; it confers no Job control.
        // Before the durable receipt no child handle is retained.
        let retained = unsafe {
            DuplicateHandle(
                GetCurrentProcess(),
                self.job.as_raw_handle(),
                self.process.as_raw_handle(),
                &mut child_reference,
                SYNCHRONIZE,
                0,
                0,
            )
        };
        if retained == 0 || child_reference.is_null() {
            // SAFETY: stop this fresh owned Job only; never replace a PID.
            let _ = unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) };
            return Err(unknown("could not retain the exact Job in its leader"));
        }
        // SAFETY: this is our primary thread handle; exactly one suspension
        // is expected. Any other result may have started/effected the scope.
        if unsafe { ResumeThread(self.thread.as_raw_handle()) } != 1 {
            // SAFETY: exactly this fresh private Job, held before spawn.
            let _ = unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) };
            return Err(unknown("owned scope resume is uncertain"));
        }
        Ok(ObservedJob { job: self.job })
    }
}

/// Commit the exact launch intent immediately before process creation.
/// Earlier validation failures must not strand an unbound intent.
/// The supplied environment is explicit, including when empty.
pub fn prepare(
    launch: ulid::Ulid,
    executable: &Path,
    args: &[&OsStr],
    cwd: &Path,
    environment: Vec<(String, OsString)>,
    stdio: [BorrowedHandle<'_>; 3],
    commit_intent: impl FnOnce() -> Result<()>,
) -> Result<Prepared> {
    // Let Windows apply its normal inherited supervision. The inner
    // assignment is exact, not a request to leave an ancestor Job.
    let environment = explicit_environment(environment)?;
    let app = wide_path(executable)?;
    let cwd = wide_path(cwd)?;
    let argv: Vec<_> = std::iter::once(executable.as_os_str())
        .chain(args.iter().copied())
        .collect();
    let mut command_line = windows_command_line(&argv)?;
    let name = job_name(launch);
    let descriptor = private_security_descriptor(false)?;
    let access = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.raw(),
        bInheritHandle: 0,
    };
    // SAFETY: terminated name and private owner-only descriptor stay live.
    let (job, last) = unsafe {
        SetLastError(0);
        let job = CreateJobObjectW(&access, name.as_ptr());
        (job, GetLastError())
    };
    if job.is_null() {
        return Err(io_error(
            "create private named owned process Job",
            std::io::Error::from_raw_os_error(last as i32),
        ));
    }
    // SAFETY: CreateJobObjectW returned one owned handle.
    let job = unsafe { OwnedHandle::from_raw_handle(job) };
    if last == ERROR_ALREADY_EXISTS {
        return Err(Error::new(
            ErrorCode::Busy,
            "an owned process Job already exists for this launch",
        ));
    }
    arm_kill_on_close(&job)?;
    let stdio = [
        duplicate_inheritable_handle(stdio[0].as_raw_handle())?,
        duplicate_inheritable_handle(stdio[1].as_raw_handle())?,
        duplicate_inheritable_handle(stdio[2].as_raw_handle())?,
    ];
    let handles = stdio.each_ref().map(AsRawHandle::as_raw_handle);
    let job_handles = [job.as_raw_handle()];
    let mut attributes = ProcessAttributes::with_lists(&[
        (ProcessHandleList::JobList, &job_handles),
        (ProcessHandleList::HandleList, &handles),
    ])?;
    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: size_of::<STARTUPINFOEXW>() as u32,
            dwFlags: STARTF_USESTDHANDLES,
            hStdInput: handles[0],
            hStdOutput: handles[1],
            hStdError: handles[2],
            ..STARTUPINFOW::default()
        },
        lpAttributeList: attributes.list(),
    };
    let mut info = PROCESS_INFORMATION::default();
    commit_intent()?;
    // SAFETY: explicit UTF-16 buffers, borrowed environment and allowlisted
    // inheritable stdio outlive this call. Atomic Job assignment or failure.
    if unsafe {
        CreateProcessW(
            app.as_ptr(),
            command_line.as_mut_ptr(),
            null(),
            null(),
            1,
            CREATE_NO_WINDOW
                | CREATE_SUSPENDED
                | CREATE_UNICODE_ENVIRONMENT
                | EXTENDED_STARTUPINFO_PRESENT,
            environment.as_ptr().cast(),
            cwd.as_ptr(),
            &startup.StartupInfo,
            &mut info,
        )
    } == 0
    {
        return Err(native_error("prepare exact suspended owned executable"));
    }
    // SAFETY: unique returned handles.
    let (process, thread) = unsafe {
        (
            OwnedHandle::from_raw_handle(info.hProcess),
            OwnedHandle::from_raw_handle(info.hThread),
        )
    };
    let (birth, _, _, _) = process_times(process.as_raw_handle())
        .map_err(|error| io_error("observe prepared birth", error))?;
    let birth_filetime = filetime_ticks(birth);
    if birth_filetime == 0 || !is_member(process.as_raw_handle(), &job)? {
        return Err(unknown("prepared Job membership or birth is unproven"));
    }
    Ok(Prepared {
        identity: Identity {
            launch,
            pid: info.dwProcessId,
            birth_filetime,
        },
        process,
        thread,
        job,
    })
}

/// Retain only after opening exact recorded PID/birth and proving membership.
/// If reopening after leader loss, neither missing PID nor named Job alone
/// proves absence or authority: report Unknown. A held lease remains valid
/// after leader exits and can confirm its exact Job drains.
pub struct ObservedJob {
    job: OwnedHandle,
}
impl ObservedJob {
    /// Read back a complete durable birth receipt, never an unresolved launch
    /// intent. A vanished name alone cannot prove that descendants drained.
    pub fn open(receipt: Identity) -> Result<Self> {
        const JOB_QUERY_TERMINATE: u32 = 0x0004 | 0x0008;
        let name = job_name(receipt.launch);
        // SAFETY: terminated name, query and stop rights only.
        let raw = unsafe { OpenJobObjectW(JOB_QUERY_TERMINATE, 0, name.as_ptr()) };
        if raw.is_null() {
            // SAFETY: last error is the current thread's OpenJobObjectW result.
            let code = unsafe { GetLastError() };
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("recorded Job cannot confirm process custody (Windows error {code})"),
            ));
        }
        // SAFETY: successful OpenJobObjectW yields a new owned handle.
        let job = unsafe { OwnedHandle::from_raw_handle(raw) };
        let leader = verified_process(receipt.pid, receipt.birth_filetime, 0)
            .map_err(|_| unknown("recorded leader birth cannot attest this Job"))?;
        if !is_member(leader.raw(), &job)? {
            return Err(unknown("recorded birth is not a member of the named Job"));
        }
        Ok(Self { job })
    }

    pub fn is_empty(&self) -> Result<bool> {
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: exact held Job and writable correctly sized accounting.
        if unsafe {
            QueryInformationJobObject(
                self.job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        } == 0
        {
            return Err(unknown("exact Job accounting could not be read"));
        }
        Ok(accounting.ActiveProcesses == 0)
    }

    /// Run on the existing bounded blocking path, never the async actor.
    pub fn stop(&self, deadline: Instant) -> Result<()> {
        if self.is_empty()? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(unknown("owned Job stop deadline elapsed"));
        }
        // SAFETY: only the exact receipt-verified held Job is terminated.
        if unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) } == 0 {
            return Err(unknown("exact Job termination is unconfirmed"));
        }
        loop {
            if self.is_empty()? {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(unknown("exact Job drain is unconfirmed"));
            }
            std::thread::sleep(remaining.min(Duration::from_millis(25)));
        }
    }
}

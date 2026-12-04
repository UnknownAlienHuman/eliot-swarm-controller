//! Suspended, receipt-gated console preparation in the current Windows session.

use super::{
    filetime_ticks, interactive_session, try_acquire_global_event, wide_path, windows_command_line,
    with_job_breakaway,
};
use crate::io_error;
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, api::auth_login::AuthConsoleIdentity};
use std::ffi::OsString;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use windows_sys::Win32::Foundation::{FILETIME, HANDLE, WAIT_OBJECT_0};
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
    SetInformationJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_CONSOLE, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
    DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT, GetProcessTimes,
    InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROC_THREAD_ATTRIBUTE_JOB_LIST, PROCESS_INFORMATION, ResumeThread, STARTUPINFOEXW,
    STARTUPINFOW, UpdateProcThreadAttribute, WaitForSingleObject,
};

/// The exact process returned when the prepared console starts.
pub struct LoginConsole(OwnedHandle);

impl LoginConsole {
    pub fn exited(&self) -> bool {
        // SAFETY: the handle is owned for the lifetime of this console.
        unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) == WAIT_OBJECT_0 }
    }
}

/// A suspended console. Dropping it before start terminates the process.
pub struct PreparedConsole {
    process: OwnedHandle,
    thread: OwnedHandle,
    guard: OwnedHandle,
    _preparation_fence: OwnedHandle,
    identity: AuthConsoleIdentity,
}

impl PreparedConsole {
    pub fn identity(&self) -> AuthConsoleIdentity {
        self.identity
    }

    /// Call after confirming the durable receipt for this exact identity.
    pub fn start(self) -> Result<LoginConsole> {
        // SAFETY: this is the owned primary thread created suspended below.
        if unsafe { ResumeThread(self.thread.as_raw_handle()) } == u32::MAX {
            return Err(io_error(
                "start prepared console",
                std::io::Error::last_os_error(),
            ));
        }
        // The receipt lets the daemon observe the exact process after the desktop exits.
        // The preparation Job contains only the primary process. Its children,
        // including a browser opened for login, inherit outside that Job.
        set_console_guard(&self.guard, false)
            .map_err(|error| Error::new(ErrorCode::Unknown, *error.message))?;
        Ok(LoginConsole(self.process))
    }
}

fn set_console_guard(job: &OwnedHandle, kill_on_close: bool) -> Result<()> {
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK
        | if kill_on_close {
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        } else {
            0
        };
    // SAFETY: the Job handle and the correctly sized information buffer are live.
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    } == 0
    {
        return Err(io_error(
            "configure console preparation Job",
            std::io::Error::last_os_error(),
        ));
    }
    Ok(())
}

struct ConsoleAttributes(Vec<usize>);

impl ConsoleAttributes {
    fn new(job: &HANDLE) -> Result<Self> {
        let mut bytes = 0;
        // SAFETY: the null list requests the buffer size for one attribute.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io_error(
                "size console attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let mut storage = vec![0; bytes.div_ceil(size_of::<usize>())];
        let list = storage.as_mut_ptr().cast();
        // SAFETY: storage is aligned and large enough for the returned size.
        if unsafe { InitializeProcThreadAttributeList(list, 1, 0, &mut bytes) } == 0 {
            return Err(io_error(
                "initialize console attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let attributes = Self(storage);
        // SAFETY: the caller retains the one-element Job handle array until
        // after CreateProcessW has consumed the attribute list.
        if unsafe {
            UpdateProcThreadAttribute(
                list,
                0,
                PROC_THREAD_ATTRIBUTE_JOB_LIST as usize,
                (job as *const HANDLE).cast(),
                size_of::<HANDLE>(),
                null_mut(),
                null(),
            )
        } == 0
        {
            return Err(io_error(
                "set console Job attribute",
                std::io::Error::last_os_error(),
            ));
        }
        Ok(attributes)
    }

    fn list(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.0.as_mut_ptr().cast()
    }
}

impl Drop for ConsoleAttributes {
    fn drop(&mut self) {
        // SAFETY: this buffer contains a successfully initialized attribute list.
        unsafe { DeleteProcThreadAttributeList(self.list()) };
    }
}

/// Create the native command suspended and atomically in a preparation Job.
pub fn prepare_console(
    executable: &Path,
    args: &[OsString],
    environment: &[(OsString, OsString)],
    revision: &str,
    start_by_ms: i64,
) -> Result<PreparedConsole> {
    if !interactive_session(std::process::id()) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "console requires an active desktop session",
        ));
    }
    if !executable.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "console executable path must be absolute",
        ));
    }
    let argv: Vec<_> = std::iter::once(executable.as_os_str())
        .chain(args.iter().map(|arg| arg.as_os_str()))
        .collect();
    let command_line = windows_command_line(&argv)?;
    let application = wide_path(executable);
    let environment_block = environment_block(environment)?;
    let (environment_flags, environment_pointer) =
        environment_block.as_ref().map_or((0, null()), |block| {
            (CREATE_UNICODE_ENVIRONMENT, block.as_ptr().cast())
        });
    let revision = ulid::Ulid::from_string(revision)
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid console preparation revision"))?;
    // A reissued grant for this incident cannot concurrently create a second
    // suspended console while an earlier desktop is still in preparation.
    let preparation_fence = try_acquire_global_event(&format!(
        r"Global\EliotAuthPrepare.{revision}"
    ))?
    .ok_or_else(|| {
        Error::new(
            ErrorCode::Busy,
            "another desktop is preparing this console revision",
        )
    })?;
    // SAFETY: null attributes and name create one private noninheritable Job.
    let job = unsafe { CreateJobObjectW(null(), null()) };
    if job.is_null() {
        return Err(io_error(
            "create console preparation Job",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: CreateJobObjectW returned a uniquely owned handle.
    let guard = unsafe { OwnedHandle::from_raw_handle(job) };
    set_console_guard(&guard, true)?;
    let mut attributes = ConsoleAttributes::new(&job)?;
    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: size_of::<STARTUPINFOEXW>() as u32,
            ..STARTUPINFOW::default()
        },
        lpAttributeList: attributes.list(),
    };
    if crate::platform::daemon_now_ms() >= u128::try_from(start_by_ms).unwrap_or_default() {
        return Err(Error::new(
            ErrorCode::StaleItem,
            "console preparation deadline elapsed",
        ));
    }
    let process = with_job_breakaway(|job_flags| {
        let mut command_line = command_line.clone();
        let mut process = PROCESS_INFORMATION::default();
        // SAFETY: both UTF-16 arguments are terminated and all locals outlive
        // the call. Windows supplies new console handles; no parent handles
        // or desktop capture pipes are inherited.
        let created = unsafe {
            CreateProcessW(
                application.as_ptr(),
                command_line.as_mut_ptr(),
                null(),
                null(),
                0,
                CREATE_NEW_CONSOLE
                    | CREATE_SUSPENDED
                    | environment_flags
                    | EXTENDED_STARTUPINFO_PRESENT
                    | job_flags,
                environment_pointer,
                null(),
                &startup.StartupInfo,
                &mut process,
            )
        };
        if created == 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(process)
        }
    })
    .map_err(|error| io_error("prepare suspended console", error))?;
    // SAFETY: both handles are returned uniquely owned by CreateProcessW.
    let (process_handle, thread) = unsafe {
        (
            OwnedHandle::from_raw_handle(process.hProcess),
            OwnedHandle::from_raw_handle(process.hThread),
        )
    };
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: this is the exact owned process handle and all four outputs are writable.
    if unsafe {
        GetProcessTimes(
            process_handle.as_raw_handle(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io_error(
            "read console creation time",
            std::io::Error::last_os_error(),
        ));
    }
    let identity = AuthConsoleIdentity {
        pid: process.dwProcessId,
        start_time: i64::try_from(filetime_ticks(creation))
            .map_err(|_| Error::new(ErrorCode::ProcessIdentity, "invalid console creation time"))?,
    };
    Ok(PreparedConsole {
        process: process_handle,
        thread,
        guard,
        _preparation_fence: preparation_fence,
        identity,
    })
}

fn environment_block(overrides: &[(OsString, OsString)]) -> Result<Option<Vec<u16>>> {
    if overrides.is_empty() {
        return Ok(None);
    }
    let mut values: Vec<_> = std::env::vars_os().collect();
    for (key, value) in overrides {
        if key.is_empty()
            || key.to_string_lossy().contains('=')
            || key.encode_wide().any(|unit| unit == 0)
            || value.encode_wide().any(|unit| unit == 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "console environment contains an invalid entry",
            ));
        }
        values.retain(|(existing, _)| !existing.eq_ignore_ascii_case(key));
        values.push((key.clone(), value.clone()));
    }
    values.sort_by(|(left, _), (right, _)| {
        left.to_string_lossy()
            .to_ascii_uppercase()
            .cmp(&right.to_string_lossy().to_ascii_uppercase())
    });
    let mut block = Vec::new();
    for (key, value) in values {
        block.extend(key.encode_wide());
        block.push(u16::from(b'='));
        block.extend(value.encode_wide());
        block.push(0);
    }
    block.push(0);
    Ok(Some(block))
}

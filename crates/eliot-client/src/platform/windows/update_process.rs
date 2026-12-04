//! Native suspended launcher used by daemon update and rollback.

use super::{filetime_ticks, process_in_job, wide_path, windows_command_line, with_job_breakaway};
use crate::io_error;
use eliot_core::{Error, ErrorCode, Result};
use std::ffi::OsStr;
use std::fs::File;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use windows_sys::Win32::Foundation::SetHandleInformation;
use windows_sys::Win32::Foundation::{
    FILETIME, GENERIC_READ, GENERIC_WRITE, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING, ReadFile,
};
use windows_sys::Win32::System::Pipes::{CreatePipe, PeekNamedPipe};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
    CreateProcessW, DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT, INFINITE,
    InitializeProcThreadAttributeList, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROCESS_INFORMATION,
    ResumeThread, STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW, TerminateProcess,
    UpdateProcThreadAttribute, WaitForSingleObject,
};

const STDERR_CHUNK_LIMIT: usize = 4096;
const HANDLE_FLAG_INHERIT: u32 = 1;

/// The exact update daemon process, with its stderr retained until the caller
/// has either observed successful startup or recorded its early failure.
pub struct UpdateDaemonProcess {
    process: OwnedHandle,
    thread: OwnedHandle,
    stderr: File,
    pid: u32,
    birth: u64,
}

impl UpdateDaemonProcess {
    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn birth(&self) -> u64 {
        self.birth
    }

    pub fn has_exited(&self) -> Result<bool> {
        // SAFETY: the owned process handle remains open for the call.
        match unsafe { WaitForSingleObject(self.process.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => Ok(true),
            WAIT_TIMEOUT => Ok(false),
            _ => Err(io_error(
                "inspect update daemon process status",
                std::io::Error::last_os_error(),
            )),
        }
    }

    /// Drain at most one small chunk without waiting for more child output.
    pub fn read_stderr(&mut self) -> Result<Vec<u8>> {
        // SAFETY: the pipe read handle is owned and the output slots are writable.
        let available = unsafe {
            let mut available = 0;
            if PeekNamedPipe(
                self.stderr.as_raw_handle(),
                null_mut(),
                0,
                null_mut(),
                &mut available,
                null_mut(),
            ) == 0
            {
                return Err(io_error(
                    "inspect update daemon stderr",
                    std::io::Error::last_os_error(),
                ));
            }
            available
        };
        let mut bytes = vec![0; (available as usize).min(STDERR_CHUNK_LIMIT)];
        if bytes.is_empty() {
            return Ok(bytes);
        }
        // SAFETY: bytes is writable for the requested length and the pipe is owned.
        let mut read = 0;
        if unsafe {
            ReadFile(
                self.stderr.as_raw_handle(),
                bytes.as_mut_ptr(),
                bytes.len() as u32,
                &mut read,
                null_mut(),
            )
        } == 0
        {
            return Err(io_error(
                "read update daemon stderr",
                std::io::Error::last_os_error(),
            ));
        }
        bytes.truncate(read as usize);
        Ok(bytes)
    }
}

/// Prove this exact launch can be made outside a Windows Job before the
/// updater commits a restart. The child remains suspended and is terminated.
pub fn preflight_update_daemon_executable(
    binary: &Path,
    working_directory: &Path,
    args: &[&OsStr],
) -> Result<()> {
    let process = create_suspended(binary, working_directory, args)?;
    // SAFETY: this exact owned child is still suspended and cannot have side effects.
    terminate_suspended(&process.process)?;
    Ok(())
}

/// Start an update or rollback daemon outside any Windows Job.
pub fn start_update_daemon_executable(
    binary: &Path,
    working_directory: &Path,
    args: &[&OsStr],
) -> Result<UpdateDaemonProcess> {
    let process = create_suspended(binary, working_directory, args)?;
    // SAFETY: this is the primary thread created suspended for this process.
    let count = unsafe { ResumeThread(process.thread.as_raw_handle()) };
    match count {
        1 => Ok(process),
        u32::MAX => {
            let error = std::io::Error::last_os_error();
            // SAFETY: this exact child is ours and has not published daemon state.
            terminate_suspended(&process.process)?;
            Err(io_error("resume update daemon", error))
        }
        _ => {
            // SAFETY: this exact child is ours and has not published daemon state.
            terminate_suspended(&process.process)?;
            Err(Error::new(
                ErrorCode::ProcessResumeFailed,
                "update daemon primary thread had an unexpected suspend count",
            ))
        }
    }
}

fn create_suspended(
    binary: &Path,
    working_directory: &Path,
    args: &[&OsStr],
) -> Result<UpdateDaemonProcess> {
    if !binary.is_absolute() || !working_directory.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "update daemon executable and working directory must be absolute",
        ));
    }
    let argv: Vec<_> = std::iter::once(binary.as_os_str())
        .chain(args.iter().copied())
        .collect();
    let command_line = windows_command_line(&argv)?;
    let application = wide_path(binary);
    let directory = wide_path(working_directory);
    let environment = inherited_environment_block();
    let (stderr_read, stderr_write) = stderr_pipe()?;
    let (stdin, stdout) = null_stdio()?;
    let handles = [
        stderr_write.as_raw_handle(),
        stdin.as_raw_handle(),
        stdout.as_raw_handle(),
    ];
    let mut attributes = HandleAttributes::new(&handles)?;
    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: size_of::<STARTUPINFOEXW>() as u32,
            dwFlags: STARTF_USESTDHANDLES,
            hStdInput: stdin.as_raw_handle(),
            hStdOutput: stdout.as_raw_handle(),
            hStdError: stderr_write.as_raw_handle(),
            ..STARTUPINFOW::default()
        },
        lpAttributeList: attributes.list(),
    };
    let mut info = PROCESS_INFORMATION::default();
    let create = |job_flags| {
        let mut command_line = command_line.clone();
        // SAFETY: the explicit handle list, argv, environment inheritance and
        // current directory remain live until CreateProcessW returns.
        let created = unsafe {
            CreateProcessW(
                application.as_ptr(),
                command_line.as_mut_ptr(),
                null(),
                null(),
                1,
                CREATE_NO_WINDOW
                    | CREATE_NEW_PROCESS_GROUP
                    | CREATE_SUSPENDED
                    | CREATE_UNICODE_ENVIRONMENT
                    | EXTENDED_STARTUPINFO_PRESENT
                    | job_flags,
                environment.as_ptr().cast(),
                directory.as_ptr(),
                &startup.StartupInfo,
                &mut info,
            )
        };
        if created == 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    with_job_breakaway(create).map_err(|error| io_error("create update daemon", error))?;
    drop(stderr_write);
    drop(stdin);
    drop(stdout);
    // SAFETY: CreateProcessW returned unique handles for this suspended child.
    let process = unsafe { OwnedHandle::from_raw_handle(info.hProcess) };
    let thread = unsafe { OwnedHandle::from_raw_handle(info.hThread) };
    let in_job = match process_in_job(process.as_raw_handle()) {
        Ok(in_job) => in_job,
        Err(error) => {
            let failure = io_error("verify update daemon Job membership", error);
            let _ = terminate_suspended(&process);
            return Err(failure);
        }
    };
    if in_job {
        // SAFETY: this exact child is ours and remains suspended.
        terminate_suspended(&process)?;
        return Err(Error::windows_nested_job());
    }
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: these writable outputs refer to the exact live process handle.
    if unsafe {
        windows_sys::Win32::System::Threading::GetProcessTimes(
            process.as_raw_handle(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        // SAFETY: the exact child is ours and has not been resumed.
        let error = std::io::Error::last_os_error();
        let _ = terminate_suspended(&process);
        return Err(io_error("read update daemon creation time", error));
    }
    Ok(UpdateDaemonProcess {
        process,
        thread,
        stderr: stderr_read,
        pid: info.dwProcessId,
        birth: filetime_ticks(creation),
    })
}

fn stderr_pipe() -> Result<(File, OwnedHandle)> {
    let security = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: null_mut(),
        bInheritHandle: 1,
    };
    let mut read = null_mut();
    let mut write = null_mut();
    // SAFETY: both outputs are writable and the pipe attributes remain live.
    if unsafe { CreatePipe(&mut read, &mut write, &security, 0) } == 0 {
        return Err(io_error(
            "create update daemon stderr pipe",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: each handle was returned uniquely by CreatePipe.
    let read = unsafe { OwnedHandle::from_raw_handle(read) };
    let write = unsafe { OwnedHandle::from_raw_handle(write) };
    // SAFETY: this owned read endpoint has its inheritance bit cleared.
    if unsafe { SetHandleInformation(read.as_raw_handle(), HANDLE_FLAG_INHERIT, 0) } == 0 {
        return Err(io_error(
            "protect update daemon stderr pipe",
            std::io::Error::last_os_error(),
        ));
    }
    // The attribute list limits child inheritance to the designated handles.
    Ok((File::from(read), write))
}

fn null_stdio() -> Result<(OwnedHandle, OwnedHandle)> {
    let security = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: null_mut(),
        bInheritHandle: 1,
    };
    let path: Vec<u16> = OsStr::new("NUL").encode_wide().chain([0]).collect();
    let stdin = unsafe {
        CreateFileW(
            path.as_ptr(),
            GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &security,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    };
    if stdin.is_null() || stdin == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
        return Err(io_error(
            "open update daemon null input",
            std::io::Error::last_os_error(),
        ));
    }
    let stdin = unsafe { OwnedHandle::from_raw_handle(stdin) };
    let stdout = unsafe {
        CreateFileW(
            path.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &security,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    };
    if stdout.is_null() || stdout == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
        return Err(io_error(
            "open update daemon null output",
            std::io::Error::last_os_error(),
        ));
    }
    Ok((stdin, unsafe { OwnedHandle::from_raw_handle(stdout) }))
}

fn terminate_suspended(process: &OwnedHandle) -> Result<()> {
    // SAFETY: the handle belongs to this exact child created suspended here.
    if unsafe { TerminateProcess(process.as_raw_handle(), 1) } == 0 {
        return Err(io_error(
            "terminate suspended update daemon",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: waiting on the owned process handle confirms the child exited.
    if unsafe { WaitForSingleObject(process.as_raw_handle(), INFINITE) } != WAIT_OBJECT_0 {
        return Err(io_error(
            "wait for suspended update daemon",
            std::io::Error::last_os_error(),
        ));
    }
    Ok(())
}

fn inherited_environment_block() -> Vec<u16> {
    let mut values: Vec<_> = std::env::vars_os()
        .filter_map(|(name, value)| {
            let name: Vec<_> = name.encode_wide().collect();
            let is_swarm_variable = name.get(..6).is_some_and(|prefix| {
                prefix
                    .iter()
                    .zip(*b"ELIOT_")
                    .all(|(&unit, upper)| unit == u16::from(upper) || unit == u16::from(upper + 32))
            });
            (!is_swarm_variable).then(|| (name, value.encode_wide().collect::<Vec<_>>()))
        })
        .collect();
    values.sort_by(|(left, _), (right, _)| {
        left.iter()
            .map(|unit| fold_ascii_case(*unit))
            .cmp(right.iter().map(|unit| fold_ascii_case(*unit)))
    });
    let mut block = Vec::new();
    for (name, value) in values {
        block.extend(name);
        block.push(u16::from(b'='));
        block.extend(value);
        block.push(0);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    block
}

fn fold_ascii_case(unit: u16) -> u16 {
    if (u16::from(b'a')..=u16::from(b'z')).contains(&unit) {
        unit - 32
    } else {
        unit
    }
}

struct HandleAttributes(Vec<usize>);

impl HandleAttributes {
    fn new(handles: &[HANDLE]) -> Result<Self> {
        let mut bytes = 0;
        // SAFETY: null requests the required size for one process attribute.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io_error(
                "size update daemon process attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let mut storage = vec![0; bytes.div_ceil(size_of::<usize>())];
        let list = storage.as_mut_ptr().cast();
        // SAFETY: this aligned allocation has the requested attribute-list size.
        if unsafe { InitializeProcThreadAttributeList(list, 1, 0, &mut bytes) } == 0 {
            return Err(io_error(
                "initialize update daemon process attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let mut attributes = Self(storage);
        // SAFETY: handles is retained by the caller through CreateProcessW.
        if unsafe {
            UpdateProcThreadAttribute(
                attributes.list(),
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                handles.as_ptr().cast(),
                size_of_val(handles),
                null_mut(),
                null(),
            )
        } == 0
        {
            return Err(io_error(
                "set update daemon inherited handles",
                std::io::Error::last_os_error(),
            ));
        }
        Ok(attributes)
    }

    fn list(&mut self) -> windows_sys::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST {
        self.0.as_mut_ptr().cast()
    }
}

impl Drop for HandleAttributes {
    fn drop(&mut self) {
        // SAFETY: storage contains a successfully initialized attribute list.
        unsafe { DeleteProcThreadAttributeList(self.list()) };
    }
}

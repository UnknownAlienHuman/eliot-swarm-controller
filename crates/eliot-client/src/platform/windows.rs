#![allow(
    unsafe_code,
    reason = "Windows client paths use native ACL, named pipe and process identity APIs."
)]

mod data_acl;
pub mod owned_scope;
mod prepared_console;
mod update_process;

use eliot_core::ErrorCode;
pub use prepared_console::{LoginConsole, PreparedConsole, prepare_console};
pub use update_process::{
    UpdateDaemonProcess, preflight_update_daemon_executable, start_update_daemon_executable,
};

pub use data_acl::{
    acl_repair_failed, check_acl_write_access, data_dir_acl_report, inspect_current_user_acl,
    validate_current_user_acl, validate_store_file_acl,
};

use super::data_owner;
use crate::io_error;
use crate::platform::{DATA_DIR_ACL_UNREPAIRABLE_LOCATION, DATA_DIR_OWNER_LOCATION};
use eliot_core::{Error, ProcessState, Result, verbatim_path};
use std::ffi::{OsStr, OsString, c_void};
use std::fs;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use std::slice;
use std::sync::OnceLock;
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_INVALID_PARAMETER, FILETIME,
    GetLastError, HANDLE, HLOCAL, INVALID_HANDLE_VALUE, LocalFree, SetLastError, WAIT_OBJECT_0,
    WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, OWNER_SECURITY_INFORMATION, SECURITY_ATTRIBUTES, TOKEN_GROUPS,
    TOKEN_INFORMATION_CLASS, TOKEN_QUERY, TOKEN_USER, TokenGroups, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_DIRECTORY,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TYPE_DISK,
    GetFileInformationByHandle, GetFileType, OPEN_EXISTING, READ_CONTROL, WRITE_DAC,
};
use windows_sys::Win32::System::Console::{
    GetConsoleCP, GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE,
};
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::Pipes::WaitNamedPipeW;
use windows_sys::Win32::System::Threading::{
    CREATE_BREAKAWAY_FROM_JOB, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_SUSPENDED,
    CreateEventW, CreateProcessW, DeleteProcThreadAttributeList, GetCurrentProcess,
    GetProcessTimes, InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST, OpenProcess,
    OpenProcessToken, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_JOB_LIST,
    PROCESS_INFORMATION, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, ResumeThread,
    STARTUPINFOW, TerminateProcess, UpdateProcThreadAttribute, WaitForSingleObject,
};

/// Check that a process belongs to an active Windows desktop session.
pub fn interactive_session(pid: u32) -> bool {
    use windows_sys::Win32::System::RemoteDesktop::{
        ProcessIdToSessionId, WTS_CONNECTSTATE_CLASS, WTSActive, WTSConnectState, WTSFreeMemory,
        WTSQuerySessionInformationW,
    };

    let mut session = 0;
    let mut buffer = null_mut();
    let mut bytes = 0;
    // SAFETY: each output pointer refers to its initialized writable local.
    unsafe {
        if ProcessIdToSessionId(pid, &mut session) == 0
            || session == 0
            || WTSQuerySessionInformationW(
                null_mut(),
                session,
                WTSConnectState,
                &mut buffer,
                &mut bytes,
            ) == 0
            || buffer.is_null()
        {
            return false;
        }
        // WTSConnectState returns one WTS_CONNECTSTATE_CLASS enum.
        let active = bytes as usize >= size_of::<WTS_CONNECTSTATE_CLASS>()
            && buffer.cast::<WTS_CONNECTSTATE_CLASS>().read_unaligned() == WTSActive;
        WTSFreeMemory(buffer.cast());
        active
    }
}

/// Availability is only a connect hint: another client may win the instance.
/// This writes no request bytes and keeps the caller's original deadline.
/// https://learn.microsoft.com/windows/win32/api/namedpipeapi/nf-namedpipeapi-waitnamedpipew
pub(crate) fn ipc_connect_deadline_elapsed() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "daemon IPC connect deadline elapsed before any request was sent",
    )
}

pub(crate) async fn wait_pipe_available(endpoint: &str, until: tokio::time::Instant) -> Result<()> {
    let endpoint = endpoint.to_owned();
    tokio::task::spawn_blocking(move || {
        let remaining = until.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ipc_connect_deadline_elapsed());
        }
        // Zero selects the server default and MAX waits forever; use neither.
        let milliseconds = remaining.as_millis().clamp(1, u32::MAX as u128 - 1) as u32;
        let wide: Vec<u16> = endpoint.encode_utf16().chain(Some(0)).collect();
        // SAFETY: wide is NUL-terminated and lives through the bounded call.
        if unsafe { WaitNamedPipeW(wide.as_ptr(), milliseconds) } != 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_SEM_TIMEOUT as i32) {
            Err(ipc_connect_deadline_elapsed())
        } else {
            Err(io_error("wait for daemon named pipe", error))
        }
    })
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "daemon IPC availability wait failed before any request was sent",
        )
    })?
}

pub fn acquire_operator_event(data_dir: &Path) -> Result<OwnedHandle> {
    let root = fs::canonicalize(data_dir)
        .map_err(|error| io_error("resolve operator data root", error))?;
    let identity = root.to_string_lossy().to_lowercase();
    let hash = eliot_core::api::inference::sha256_hex(identity.as_bytes());
    try_acquire_global_event(&format!(r"Global\EliotSwarmOperator.{hash}"))?.ok_or_else(|| {
        Error::new(
            ErrorCode::OperatorBusy,
            "another local operator or daemon startup holds this data directory",
        )
    })
}

pub fn try_acquire_global_event(name: &str) -> Result<Option<OwnedHandle>> {
    let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
    let descriptor = private_security_descriptor(false)?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    // The single successful creator holds the name until it drops the handle.
    // Unlike a lock file in the root, this guard survives directory deletion.
    // SAFETY: both arguments stay live through CreateEventW. Last error is thread local.
    let (handle, error) = unsafe {
        SetLastError(0);
        let handle = CreateEventW(&attributes, 0, 0, name.as_ptr());
        (handle, GetLastError())
    };
    if handle.is_null() {
        return Err(io_error(
            "acquire global event",
            std::io::Error::from_raw_os_error(error as i32),
        ));
    }
    // SAFETY: CreateEventW returned a uniquely owned non-null handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    Ok((error != ERROR_ALREADY_EXISTS).then_some(handle))
}

pub fn start_background_daemon_executable(executable: &Path, data_dir: &Path) -> Result<()> {
    let command_line = windows_command_line(&[
        executable.as_os_str(),
        OsStr::new("--data-dir"),
        data_dir.as_os_str(),
        OsStr::new("daemon"),
        OsStr::new("--foreground"),
    ])?;
    let application = wide_path(executable);
    let startup = STARTUPINFOW {
        cb: std::mem::size_of::<STARTUPINFOW>() as u32,
        ..STARTUPINFOW::default()
    };
    let create = |job_flags| {
        // CreateProcessW may modify argv. Supply a fresh buffer on each attempt.
        let mut command_line = command_line.clone();
        let mut process = PROCESS_INFORMATION::default();
        // SAFETY: both UTF-16 buffers are NUL-terminated and all structures live
        // through the call. Handle inheritance is disabled, including capture pipes.
        // Null environment/current-directory pointers preserve the caller's values.
        let created = unsafe {
            CreateProcessW(
                application.as_ptr(),
                command_line.as_mut_ptr(),
                null(),
                null(),
                0,
                CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED | job_flags,
                null(),
                null(),
                &startup,
                &mut process,
            )
        };
        if created == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(process)
    };
    let process =
        with_job_breakaway(create).map_err(|error| io_error("start background daemon", error))?;
    // SAFETY: CreateProcessW returned two uniquely owned non-null handles.
    let (child, thread) = unsafe {
        (
            OwnedHandle::from_raw_handle(process.hProcess),
            OwnedHandle::from_raw_handle(process.hThread),
        )
    };
    let ready = (|| {
        if process_in_job(child.as_raw_handle())
            .map_err(|error| io_error("verify Windows daemon Job membership", error))?
        {
            return Err(Error::windows_nested_job());
        }
        // SAFETY: thread is the live primary thread created suspended above.
        let count = unsafe { ResumeThread(thread.as_raw_handle()) };
        match count {
            1 => Ok(()),
            u32::MAX => Err(io_error(
                "resume Windows daemon",
                std::io::Error::last_os_error(),
            )),
            _ => Err(Error::new(
                ErrorCode::ProcessResumeFailed,
                "Windows daemon primary thread had an unexpected suspend count",
            )),
        }
    })();
    if ready.is_err() {
        // SAFETY: this is our own child. No daemon identity has been published.
        unsafe { TerminateProcess(child.as_raw_handle(), 1) };
    }
    ready
}

fn explicit_environment(mut environment: Vec<(String, OsString)>) -> Result<Vec<u16>> {
    environment.sort_by_key(|(name, _)| name.to_ascii_uppercase());
    let mut env_block = Vec::new();
    for (name, value) in environment {
        if name.contains('\0') || value.encode_wide().any(|unit| unit == 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "explicit environment contains NUL",
            ));
        }
        env_block.extend(
            name.encode_utf16()
                .chain([u16::from(b'=')])
                .chain(value.encode_wide())
                .chain([0]),
        );
    }
    if env_block.is_empty() {
        env_block.push(0);
    }
    env_block.push(0);
    Ok(env_block)
}

/// Start the exact image in the current console and wait for its native status.
pub fn run_foreground_executable(
    executable: &Path,
    arguments: &[OsString],
    cwd: Option<&Path>,
    environment: Vec<(String, OsString)>,
) -> Result<i32> {
    use windows_sys::Win32::System::Threading::{
        CREATE_UNICODE_ENVIRONMENT, GetExitCodeProcess, INFINITE, STARTF_USESTDHANDLES,
    };

    let argv: Vec<_> = std::iter::once(executable.as_os_str())
        .chain(arguments.iter().map(OsString::as_os_str))
        .collect();
    let mut command_line = windows_command_line(&argv)?;
    let application = verbatim_file_path(executable);
    let directory = cwd.map(verbatim_file_path);
    let env_block = explicit_environment(environment)?;

    let stdin = duplicate_standard_handle(STD_INPUT_HANDLE)?;
    let stdout = duplicate_standard_handle(STD_OUTPUT_HANDLE)?;
    let stderr = duplicate_standard_handle(STD_ERROR_HANDLE)?;
    let handle = |stdio: &Option<OwnedHandle>| {
        stdio
            .as_ref()
            .map_or(null_mut(), AsRawHandle::as_raw_handle)
    };
    let startup = STARTUPINFOW {
        cb: size_of::<STARTUPINFOW>() as u32,
        dwFlags: STARTF_USESTDHANDLES,
        hStdInput: handle(&stdin),
        hStdOutput: handle(&stdout),
        hStdError: handle(&stderr),
        ..STARTUPINFOW::default()
    };
    let mut process = PROCESS_INFORMATION::default();
    // Interactive extensions keep the caller's console. A consoleless caller
    // gives the extension a windowless console and still forwards its streams.
    // SAFETY: GetConsoleCP takes no arguments and returns zero without a console.
    let console_flags = if unsafe { GetConsoleCP() } == 0 {
        CREATE_NO_WINDOW
    } else {
        0
    };
    // SAFETY: application, argv, directory and the double-NUL environment are
    // live UTF-16 buffers. The stdio duplicates allow inheritance by the child.
    let created = unsafe {
        CreateProcessW(
            application.as_ptr(),
            command_line.as_mut_ptr(),
            null(),
            null(),
            1,
            CREATE_UNICODE_ENVIRONMENT | console_flags,
            env_block.as_ptr().cast(),
            directory.as_ref().map_or(null(), |path| path.as_ptr()),
            &startup,
            &mut process,
        )
    };
    if created == 0 {
        return Err(io_error(
            "start foreground extension",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: CreateProcessW returned uniquely owned handles on success.
    let child = unsafe { OwnedHandle::from_raw_handle(process.hProcess) };
    drop(unsafe { OwnedHandle::from_raw_handle(process.hThread) });
    drop((stdin, stdout, stderr));
    let mut status = 0;
    // SAFETY: child remains open with wait and query access; status is writable.
    if unsafe { WaitForSingleObject(child.as_raw_handle(), INFINITE) } != WAIT_OBJECT_0
        || unsafe { GetExitCodeProcess(child.as_raw_handle(), &mut status) } == 0
    {
        return Err(io_error(
            "wait for foreground extension",
            std::io::Error::last_os_error(),
        ));
    }
    Ok(status as i32)
}

fn duplicate_standard_handle(which: u32) -> Result<Option<OwnedHandle>> {
    // SAFETY: the API lends the borrowed process standard handle.
    let handle = unsafe { GetStdHandle(which) };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Ok(None);
    }
    duplicate_inheritable_handle(handle).map(Some)
}

fn duplicate_inheritable_handle(handle: HANDLE) -> Result<OwnedHandle> {
    use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle};
    let mut duplicate = null_mut();
    // SAFETY: caller supplies a live handle in this process.
    let ok = unsafe {
        let current = GetCurrentProcess();
        DuplicateHandle(
            current,
            handle,
            current,
            &mut duplicate,
            0,
            1,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if ok == 0 {
        return Err(io_error(
            "duplicate inherited process handle",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: DuplicateHandle returns a uniquely owned handle on success.
    Ok(unsafe { OwnedHandle::from_raw_handle(duplicate) })
}

enum ProcessHandleList {
    JobList,
    HandleList,
}

struct ProcessAttributes<'a> {
    storage: Vec<usize>,
    _handles: std::marker::PhantomData<&'a [HANDLE]>,
}

impl<'a> ProcessAttributes<'a> {
    fn new(handles: &'a [HANDLE], kind: ProcessHandleList) -> Result<Self> {
        Self::with_lists(&[(kind, handles)])
    }

    fn with_lists(lists: &[(ProcessHandleList, &'a [HANDLE])]) -> Result<Self> {
        let count = lists.len() as u32;
        let mut bytes = 0;
        // SAFETY: a null list requests the required size.
        unsafe { InitializeProcThreadAttributeList(null_mut(), count, 0, &mut bytes) };
        if bytes == 0 {
            return Err(io_error(
                "size process attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let mut storage = vec![0; bytes.div_ceil(size_of::<usize>())];
        let list = storage.as_mut_ptr().cast();
        // SAFETY: the buffer is aligned and has at least the requested size.
        if unsafe { InitializeProcThreadAttributeList(list, count, 0, &mut bytes) } == 0 {
            return Err(io_error(
                "initialize process attributes",
                std::io::Error::last_os_error(),
            ));
        }
        let attributes = Self {
            storage,
            _handles: std::marker::PhantomData,
        };
        for (kind, handles) in lists {
            let (attribute, error) = match kind {
                ProcessHandleList::JobList => {
                    (PROC_THREAD_ATTRIBUTE_JOB_LIST, "set process Job attribute")
                }
                ProcessHandleList::HandleList => (
                    PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                    "set inherited process handles",
                ),
            };
            // SAFETY: both attributes borrow live HANDLE arrays through CreateProcessW.
            if unsafe {
                UpdateProcThreadAttribute(
                    list,
                    0,
                    attribute as usize,
                    handles.as_ptr().cast(),
                    size_of_val(*handles),
                    null_mut(),
                    null(),
                )
            } == 0
            {
                return Err(io_error(error, std::io::Error::last_os_error()));
            }
        }
        Ok(attributes)
    }

    fn list(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.storage.as_mut_ptr().cast()
    }
}

impl Drop for ProcessAttributes<'_> {
    fn drop(&mut self) {
        // SAFETY: this buffer contains a successfully initialized attribute list.
        unsafe { DeleteProcThreadAttributeList(self.list()) };
    }
}

pub fn with_job_breakaway<T>(
    mut create: impl FnMut(u32) -> std::io::Result<T>,
) -> std::io::Result<T> {
    create(CREATE_BREAKAWAY_FROM_JOB).or_else(|error| {
        if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
            && current_process_in_job().is_ok_and(|in_job| in_job)
        {
            return create(0);
        }
        Err(error)
    })
}

pub fn current_process_in_job() -> Result<bool> {
    // SAFETY: the pseudo-handle names the current process.
    process_in_job(unsafe { GetCurrentProcess() })
        .map_err(|error| io_error("inspect current Windows Job membership", error))
}

fn process_in_job(process: HANDLE) -> std::io::Result<bool> {
    let mut in_job = 0;
    // SAFETY: both callers supply a live process handle and the flag is writable.
    if unsafe { IsProcessInJob(process, null_mut(), &mut in_job) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(in_job != 0)
}

pub fn windows_command_line(arguments: &[&OsStr]) -> Result<Vec<u16>> {
    let mut command_line = Vec::new();
    for argument in arguments {
        if !command_line.is_empty() {
            command_line.push(u16::from(b' '));
        }
        command_line.push(u16::from(b'"'));
        let mut backslashes = 0;
        for unit in argument.encode_wide() {
            if unit == 0 {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "process argument contains NUL",
                ));
            }
            if unit == u16::from(b'\\') {
                backslashes += 1;
                continue;
            }
            // Windows argv parsing doubles backslashes before a quote, then
            // escapes that quote. Other backslashes are literal.
            let escapes = if unit == u16::from(b'"') {
                backslashes * 2 + 1
            } else {
                backslashes
            };
            command_line.extend(std::iter::repeat_n(u16::from(b'\\'), escapes));
            command_line.push(unit);
            backslashes = 0;
        }
        // Protect trailing backslashes from consuming the closing quote.
        command_line.extend(std::iter::repeat_n(u16::from(b'\\'), backslashes * 2));
        command_line.push(u16::from(b'"'));
    }
    if command_line.len() >= 32_767 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "process command line exceeds the Windows limit",
        ));
    }
    command_line.push(0);
    Ok(command_line)
}

pub struct LocalSecurityDescriptor(*mut c_void);

impl LocalSecurityDescriptor {
    /// Adopt an allocation returned by a Windows security descriptor API.
    ///
    /// # Safety
    /// The argument must be null or uniquely owned and allocated for LocalFree.
    pub unsafe fn from_raw(raw: *mut c_void) -> Self {
        Self(raw)
    }

    pub fn raw(&self) -> *mut c_void {
        self.0
    }
}

impl Drop for LocalSecurityDescriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: this descriptor was allocated by the matching Windows API.
            unsafe { LocalFree(self.0 as HLOCAL) };
        }
    }
}

pub fn private_security_descriptor(directory: bool) -> Result<LocalSecurityDescriptor> {
    let user_sid = current_user_sid()?;
    let sid = sid_to_string(&user_sid)?;
    let sddl = if directory {
        format!("O:{sid}D:P(A;OICI;FA;;;{sid})")
    } else {
        format!("O:{sid}D:P(A;;FA;;;{sid})")
    };
    let sddl_wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
    let mut descriptor = null_mut();
    // SAFETY: sddl_wide is NUL-terminated and descriptor is writable storage.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_wide.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io_error(
            "build current-user owner and ACL",
            std::io::Error::last_os_error(),
        ));
    }
    Ok(LocalSecurityDescriptor(descriptor))
}

/// Create a new current-user private file; never truncate an existing name.
pub fn create_private_file_new(path: &Path) -> std::io::Result<fs::File> {
    use windows_sys::Win32::Storage::FileSystem::{
        CREATE_NEW, FILE_ALL_ACCESS, FILE_ATTRIBUTE_NORMAL,
    };

    let descriptor = private_security_descriptor(false)
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.raw(),
        bInheritHandle: 0,
    };
    let path_wide = verbatim_file_path(path);
    // SAFETY: path and security descriptor remain alive through the call. CREATE_NEW
    // preserves existing-object validation and never opens or truncates an old file.
    let handle = unsafe {
        CreateFileW(
            path_wide.as_ptr(),
            FILE_ALL_ACCESS,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            &attributes,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: CreateFileW returned a uniquely owned handle for the new file.
    Ok(unsafe { fs::File::from_raw_handle(handle) })
}

/// Replace a file with Windows write-through semantics. Caller verifies the
/// source and target scope and handles sharing contention or unknown outcomes.
pub fn replace_file_once(source: &Path, target: &Path) -> std::io::Result<()> {
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    let source_wide = verbatim_file_path(source);
    let target_wide = verbatim_file_path(target);
    // SAFETY: both paths are NUL-terminated UTF-16 strings for this call.
    if unsafe {
        MoveFileExW(
            source_wide.as_ptr(),
            target_wide.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    } == 0
    {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub fn validate_private_root(path: &Path) -> Result<()> {
    check_no_reparse_components(path)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_error("inspect existing data directory", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
            "data directory must be a real directory, not a reparse point or file",
        ));
    }
    validate_current_user_acl(path, true)
}

pub fn validate_private_file(path: &Path) -> Result<()> {
    check_private_file_shape(path)?;
    validate_current_user_acl(path, false)
}

pub fn check_private_file_shape(path: &Path) -> Result<()> {
    reject_reparse(path)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_error(&format!("inspect {}", path.display()), error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            format!(
                "private data file {} must be a regular file",
                path.display()
            ),
        ));
    }
    Ok(())
}

pub fn check_no_reparse_components(path: &Path) -> Result<()> {
    for component in path
        .ancestors()
        .filter(|component| !component.as_os_str().is_empty())
    {
        match file_attributes(component) {
            Ok(attributes) if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 => {
                return Err(Error::new(
                    ErrorCode::UnsafeDataDir,
                    format!(
                        "data directory path passes through a reparse point at {}",
                        eliot_core::display_path(&component.to_string_lossy())
                    ),
                ));
            }
            Ok(_) => {}
            Err(error) if matches!(error.raw_os_error(), Some(2 | 3)) => {
                continue;
            }
            Err(error) => return Err(io_error("inspect data directory path", error)),
        }
    }
    Ok(())
}

pub fn reject_reparse(path: &Path) -> Result<()> {
    match file_attributes(path)
        .map_err(|error| io_error(&format!("inspect {}", path.display()), error))?
    {
        attributes if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 => Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            format!("private data file {} is a reparse point", path.display()),
        )),
        _ => Ok(()),
    }
}

fn file_attributes(path: &Path) -> std::io::Result<u32> {
    let path_wide = verbatim_file_path(path);
    // SAFETY: path_wide is NUL-terminated UTF-16 for this call.
    let attributes =
        unsafe { windows_sys::Win32::Storage::FileSystem::GetFileAttributesW(path_wide.as_ptr()) };
    if attributes == u32::MAX {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(attributes)
    }
}

pub fn ensure_current_owner(path: &Path, directory: bool) -> Result<()> {
    let handle = open_security_handle(path, READ_CONTROL, directory)?;
    let mut owner = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: outputs are writable pointers and the requested owner SID is
    // returned inside the allocated security descriptor.
    let status = unsafe {
        GetSecurityInfo(
            handle.0,
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(io_error(
            "read data owner ACL",
            std::io::Error::from_raw_os_error(status as i32),
        ));
    }
    let _descriptor = LocalSecurityDescriptor(descriptor);
    check_owner(path, owner, &current_user_sid()?, directory)
}

/// Accept the current user or, for a member, Administrators (security.md).
/// `owner` must point into a live security descriptor.
fn check_owner(path: &Path, owner: *mut c_void, user_sid: &[usize], directory: bool) -> Result<()> {
    let owner = if owner.is_null() {
        None
    } else {
        Some(sid_text(owner).unwrap_or_else(|_| "unreadable".to_owned()))
    };
    let user = sid_to_string(user_sid)?;
    // Read the token groups only when they can change the answer.
    let admin = owner.as_deref() == Some(data_owner::ADMINISTRATORS_SID)
        && current_user_is_administrator()?;
    if data_owner::owner_accepted(owner.as_deref(), &user, admin) {
        return Ok(());
    }
    let path = eliot_core::display_path(&path.to_string_lossy());
    let owner = owner.as_deref().unwrap_or("none");
    Err(if directory {
        Error::new(
            ErrorCode::UnsafeDataDir,
            data_owner::foreign_owner_message("data directory", &path, owner, &user, true),
        )
        .with_where(DATA_DIR_OWNER_LOCATION)
    } else {
        Error::new(
            ErrorCode::UnsafePrivateFile,
            data_owner::foreign_owner_message("private data file", &path, owner, &user, false),
        )
    })
}

pub fn current_user_sid_string() -> Result<String> {
    sid_to_string(&current_user_sid()?)
}

fn current_user_sid() -> Result<Vec<usize>> {
    token_information(TokenUser, "current user")
}

/// The current token lists Administrators, enabled or deny-only.
fn current_user_is_administrator() -> Result<bool> {
    let buffer = token_information(TokenGroups, "current user groups")?;
    // SAFETY: GetTokenInformation filled buffer with one TOKEN_GROUPS whose
    // GroupCount entries follow it inside the same allocation.
    let groups = unsafe {
        let groups = buffer.as_ptr().cast::<TOKEN_GROUPS>();
        slice::from_raw_parts((*groups).Groups.as_ptr(), (*groups).GroupCount as usize)
    };
    let mut named = Vec::with_capacity(groups.len());
    for group in groups {
        named.push((sid_text(group.Sid)?, group.Attributes));
    }
    Ok(data_owner::token_groups_include_administrators(
        named
            .iter()
            .map(|(sid, attributes)| (sid.as_str(), *attributes)),
    ))
}

/// One token information class of the current process, in
/// `usize`-aligned storage that keeps embedded SID pointers valid.
fn token_information(class: TOKEN_INFORMATION_CLASS, what: &str) -> Result<Vec<usize>> {
    let mut token: HANDLE = null_mut();
    // SAFETY: token points to writable storage and the current-process pseudo-
    // handle is valid for OpenProcessToken.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io_error(
            "open current user token",
            std::io::Error::last_os_error(),
        ));
    }

    let mut bytes = 0;
    // The first call obtains the required output size; a false return is expected.
    // SAFETY: null buffer with length zero is the documented size-query form.
    unsafe {
        GetTokenInformation(token, class, null_mut(), 0, &mut bytes);
    }
    if bytes == 0 {
        let error = std::io::Error::last_os_error();
        // SAFETY: token was opened above and is uniquely owned here.
        unsafe { CloseHandle(token) };
        return Err(io_error(&format!("size {what} token information"), error));
    }

    let words = (bytes as usize).div_ceil(std::mem::size_of::<usize>());
    let mut buffer = vec![0usize; words];
    // SAFETY: buffer is aligned storage large enough for `bytes` and remains
    // valid through GetTokenInformation.
    let ok =
        unsafe { GetTokenInformation(token, class, buffer.as_mut_ptr().cast(), bytes, &mut bytes) };
    // SAFETY: token was opened above and is uniquely owned here.
    unsafe { CloseHandle(token) };
    if ok == 0 {
        return Err(io_error(
            &format!("read {what} token information"),
            std::io::Error::last_os_error(),
        ));
    }
    Ok(buffer)
}

fn sid_pointer(buffer: &[usize]) -> *mut c_void {
    // SAFETY: current_user_sid fills the first TOKEN_USER structure in buffer.
    unsafe { (*(buffer.as_ptr().cast::<TOKEN_USER>())).User.Sid }
}

fn sid_to_string(buffer: &[usize]) -> Result<String> {
    sid_text(sid_pointer(buffer))
}

/// `sid` must point to a valid SID that stays live through the call.
fn sid_text(sid: *mut c_void) -> Result<String> {
    let mut text: *mut u16 = null_mut();
    // SAFETY: the caller guarantees `sid` references a live SID.
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io_error("format SID", std::io::Error::last_os_error()));
    }
    let mut length = 0usize;
    // SAFETY: ConvertSidToStringSidW returns a NUL-terminated allocation.
    while unsafe { *text.add(length) } != 0 {
        length += 1;
        if length > 256 {
            // SAFETY: text was allocated by ConvertSidToStringSidW.
            unsafe { windows_sys::Win32::Foundation::LocalFree(text as HLOCAL) };
            return Err(Error::new(ErrorCode::PlatformAcl, "SID is too long"));
        }
    }
    // SAFETY: text points to `length` initialized UTF-16 code units.
    let result = String::from_utf16(unsafe { slice::from_raw_parts(text, length) })
        .map_err(|error| Error::new(ErrorCode::PlatformAcl, error.to_string()));
    // SAFETY: text was allocated by ConvertSidToStringSidW.
    unsafe { windows_sys::Win32::Foundation::LocalFree(text as HLOCAL) };
    result
}

pub fn account_local_app_data() -> Result<PathBuf> {
    known_folder(&windows_sys::Win32::UI::Shell::FOLDERID_LocalAppData)
}

/// The current account's profile directory from the Known Folder API. Windows
/// does not redirect a packaged process's writes here, unlike AppData.
pub fn account_profile() -> Result<PathBuf> {
    known_folder(&windows_sys::Win32::UI::Shell::FOLDERID_Profile)
}

/// What a probe established about one AppData folder for this process.
enum Redirection {
    /// Every package cache was inspected and none holds the probe.
    NotRedirected,
    /// This package's cache holds the probe.
    Package(String),
    /// The probe could not be created, or a cache could not be inspected and
    /// none held it.
    Indeterminate(String),
}

/// One AppData folder Windows redirects on its own.
struct AppDataFolder {
    path: PathBuf,
    key: String,
    /// Where a package's `LocalCache` receives this folder's writes.
    cache_child: &'static str,
    redirection: OnceLock<Redirection>,
}

impl AppDataFolder {
    /// The answer for this process, probed once. Package identity cannot
    /// answer this: a shell started by a packaged app can be redirected with
    /// no identity of its own.
    fn redirection(&self) -> &Redirection {
        self.redirection.get_or_init(|| self.probe())
    }

    /// Create a delete-on-close file here and look for it in each package's
    /// cache.
    fn probe(&self) -> Redirection {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Foundation::{GENERIC_READ, GENERIC_WRITE};
        use windows_sys::Win32::Storage::FileSystem::{
            DELETE, FILE_FLAG_DELETE_ON_CLOSE, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        let packages = match account_local_app_data() {
            Ok(local) => local.join("Packages"),
            Err(error) => return Redirection::Indeterminate(error.message.to_string()),
        };
        let name = format!(".eliot-redirect-probe-{}", ulid::Ulid::generate());
        let _probe = match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .access_mode(GENERIC_READ | GENERIC_WRITE | DELETE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
            .open(self.path.join(&name))
        {
            Ok(probe) => probe,
            Err(error) => {
                return Redirection::Indeterminate(format!(
                    "create probe file in {}: {error}",
                    self.path.display()
                ));
            }
        };
        let entries = match fs::read_dir(&packages) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Redirection::NotRedirected;
            }
            Err(error) => {
                return Redirection::Indeterminate(format!("list {}: {error}", packages.display()));
            }
        };
        // A cache that holds the probe is proof, so an unreadable package
        // elsewhere only matters when no cache holds it.
        let mut failure = None;
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    failure.get_or_insert_with(|| format!("list {}: {error}", packages.display()));
                    continue;
                }
            };
            let mut landed = entry.path().join("LocalCache");
            if !self.cache_child.is_empty() {
                landed.push(self.cache_child);
            }
            landed.push(&name);
            match fs::symlink_metadata(&landed) {
                Ok(_) => {
                    return Redirection::Package(entry.file_name().to_string_lossy().into_owned());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    failure.get_or_insert_with(|| format!("inspect {}: {error}", landed.display()));
                }
            }
        }
        failure.map_or(Redirection::NotRedirected, Redirection::Indeterminate)
    }
}

/// The account's AppData folders, most specific first. Only a successful
/// lookup is kept, so a transient failure clears on the next call.
fn appdata_folders() -> Result<&'static [AppDataFolder]> {
    static FOLDERS: OnceLock<Vec<AppDataFolder>> = OnceLock::new();
    if let Some(folders) = FOLDERS.get() {
        return Ok(folders);
    }
    let folders = load_appdata_folders()?;
    Ok(FOLDERS.get_or_init(|| folders))
}

/// Windows also redirects a directory created directly under AppData, and
/// each known folder can be relocated away from it.
fn load_appdata_folders() -> Result<Vec<AppDataFolder>> {
    use windows_sys::Win32::UI::Shell::{
        FOLDERID_LocalAppData, FOLDERID_LocalAppDataLow, FOLDERID_RoamingAppData,
    };
    Ok([
        (known_folder(&FOLDERID_LocalAppData)?, "Local"),
        (known_folder(&FOLDERID_RoamingAppData)?, "Roaming"),
        (known_folder(&FOLDERID_LocalAppDataLow)?, "LocalLow"),
        (account_profile()?.join("AppData"), ""),
    ]
    .into_iter()
    .map(|(path, cache_child)| {
        let path = fs::canonicalize(&path).unwrap_or(path);
        AppDataFolder {
            key: eliot_core::workspace_path_key(&path.to_string_lossy()).into_owned(),
            path,
            cache_child,
            redirection: OnceLock::new(),
        }
    })
    .collect())
}

fn outside_appdata_remedy() -> String {
    let example = account_profile().map_or_else(
        |_| String::new(),
        |profile| format!(", for example {}", profile.join("swarm-data").display()),
    );
    format!("use a directory outside AppData with --data-dir, ELIOT_HOME or --root{example}")
}

/// `path` with its longest existing prefix resolved, for a path that may not
/// exist yet.
fn resolved_through_existing(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    for ancestor in absolute.ancestors() {
        if let Ok(resolved) = std::fs::canonicalize(ancestor) {
            return match absolute.strip_prefix(ancestor) {
                Ok(rest) if !rest.as_os_str().is_empty() => resolved.join(rest),
                _ => resolved,
            };
        }
    }
    absolute
}

/// Refuse a path this process's writes are definitely redirected from: they
/// land in an MSIX package's private cache, where a process outside the
/// package, such as a WMI-started daemon, cannot see them. An indeterminate
/// answer never refuses here, so opening an existing root keeps working.
pub fn refuse_package_redirected(path: &Path) -> Result<()> {
    check_redirection(path, false)
}

/// Refuse new state an out-of-package process will read when its location is
/// redirected or the redirection cannot be determined.
pub fn refuse_unverified_write(path: &Path) -> Result<()> {
    check_redirection(path, true)
}

fn check_redirection(path: &Path, creates_shared_state: bool) -> Result<()> {
    let folders = match appdata_folders() {
        Ok(folders) => folders,
        Err(lookup) if creates_shared_state => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                format!(
                    "{} cannot be created because the account's AppData folders, needed to check Windows redirection, cannot be read: {}",
                    path.display(),
                    lookup.message
                ),
            ));
        }
        Err(_) => return Ok(()),
    };
    let resolved = resolved_through_existing(path);
    let resolved = eliot_core::workspace_path_key(&resolved.to_string_lossy()).into_owned();
    let Some(folder) = folders
        .iter()
        .find(|folder| Path::new(&resolved).starts_with(Path::new(&folder.key)))
    else {
        return Ok(());
    };
    let message = match folder.redirection() {
        Redirection::NotRedirected => return Ok(()),
        Redirection::Package(package) => format!(
            "{} is under AppData, which Windows redirects for this process into the private cache of MSIX package {package}, so processes outside the package cannot see it; {}",
            path.display(),
            outside_appdata_remedy()
        ),
        Redirection::Indeterminate(_) if !creates_shared_state => return Ok(()),
        Redirection::Indeterminate(probe) => format!(
            "{} is under AppData, and whether Windows redirects it for this process could not be determined: {probe}; {}",
            path.display(),
            outside_appdata_remedy()
        ),
    };
    Err(Error::new(ErrorCode::NotAllowed, message))
}

fn known_folder(id: &windows_sys::core::GUID) -> Result<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::System::Com::CoTaskMemFree;
    use windows_sys::Win32::UI::Shell::SHGetKnownFolderPath;
    let mut raw: *mut u16 = null_mut();
    // SAFETY: the GUID outlives the call, the null token selects the current
    // user, and `raw` receives a CoTaskMem string freed below.
    let status = unsafe { SHGetKnownFolderPath(id, 0, null_mut(), &mut raw) };
    if status < 0 || raw.is_null() {
        if !raw.is_null() {
            // SAFETY: the API allocated `raw`; free it even on failure.
            unsafe { CoTaskMemFree(raw.cast()) };
        }
        return Err(Error::new(
            ErrorCode::PlatformIo,
            format!("an account Known Folder is unavailable (HRESULT {status:#010x})"),
        ));
    }
    let mut len = 0;
    // SAFETY: a successful call returns a NUL-terminated wide string.
    while unsafe { *raw.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `raw` is valid for `len` UTF-16 units until freed.
    let path = PathBuf::from(std::ffi::OsString::from_wide(unsafe {
        slice::from_raw_parts(raw, len)
    }));
    // SAFETY: `raw` was allocated by SHGetKnownFolderPath.
    unsafe { CoTaskMemFree(raw.cast()) };
    Ok(path)
}

pub fn wide_path(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain(Some(0)).collect()
}

pub fn verbatim_file_path(path: &Path) -> Vec<u16> {
    verbatim_path(path)
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect()
}

/// Uniquely owned handle for a handle-based private-data security call.
pub struct SecurityHandle(HANDLE);

impl SecurityHandle {
    pub fn raw(&self) -> HANDLE {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SecurityFileIdentity {
    pub volume_serial: u32,
    pub file_index: u64,
}

impl Drop for SecurityHandle {
    fn drop(&mut self) {
        // SAFETY: the handle came from CreateFileW and closes exactly once here.
        unsafe { CloseHandle(self.0) };
    }
}

/// Identify the opened object by volume serial and the complete 64-bit file
/// index. Both handles remain open while the caller compares these values.
pub fn security_handle_identity(
    path: &Path,
    handle: &SecurityHandle,
) -> Result<SecurityFileIdentity> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: the owned handle is valid and info is writable storage.
    if unsafe { GetFileInformationByHandle(handle.0, &mut info) } == 0 {
        return Err(io_error(
            &format!(
                "read file identity for {} before ACL repair",
                eliot_core::display_path(&path.to_string_lossy())
            ),
            std::io::Error::last_os_error(),
        ));
    }
    Ok(SecurityFileIdentity {
        volume_serial: info.dwVolumeSerialNumber,
        file_index: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    })
}

/// Open a private-data file or directory for a handle-based security call.
///
/// Backup semantics allow opening directories; pass READ_CONTROL to inspect
/// or READ_CONTROL | WRITE_DAC to replace the DACL.
pub fn open_security_handle(path: &Path, access: u32, directory: bool) -> Result<SecurityHandle> {
    let verbatim = verbatim_file_path(path);
    // SAFETY: verbatim is NUL-terminated and lives through the call; the
    // returned handle is uniquely owned when valid. OPEN_REPARSE_POINT stops
    // the open itself from following a junction or symlink, so a swap between
    // the path check and this open cannot redirect the handle to a target.
    let handle = unsafe {
        CreateFileW(
            verbatim.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        let error = std::io::Error::last_os_error();
        let permanent_acl_access_failure = directory
            && access & (READ_CONTROL | WRITE_DAC) != 0
            && error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32);
        let mut failure = io_error(
            &format!(
                "open {} with ACL access 0x{access:08x}",
                eliot_core::display_path(&path.to_string_lossy())
            ),
            error,
        );
        if permanent_acl_access_failure {
            // A path that became a reparse point is a retryable path race, not
            // a permanent inability to read or repair the root DACL.
            check_no_reparse_components(path)?;
            failure = failure.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION);
        }
        return Err(failure);
    }
    let guard = SecurityHandle(handle);
    validate_security_handle(&guard, directory)?;
    Ok(guard)
}

fn security_kind(directory: bool) -> ErrorCode {
    if directory {
        ErrorCode::UnsafeDataDir
    } else {
        ErrorCode::UnsafePrivateFile
    }
}

/// Validate the opened handle itself: it must be a disk file or directory of
/// the expected kind and must not be a reparse point. This closes the
/// check-to-open race where a junction swapped in after the path check would
/// otherwise redirect ACL inspection or mutation to its target.
fn validate_security_handle(handle: &SecurityHandle, directory: bool) -> Result<()> {
    // SAFETY: the handle is a valid open file handle owned by the guard.
    let file_type = unsafe { GetFileType(handle.0) };
    if file_type != FILE_TYPE_DISK {
        return Err(Error::new(
            security_kind(directory),
            "private data path is not a file or directory",
        ));
    }
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: the handle is valid and info is writable storage for the call.
    if unsafe { GetFileInformationByHandle(handle.0, &mut info) } == 0 {
        return Err(io_error(
            "inspect private data handle",
            std::io::Error::last_os_error(),
        ));
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(Error::new(
            security_kind(directory),
            "private data path is a reparse point",
        ));
    }
    let is_dir = info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0;
    if is_dir != directory {
        return Err(Error::new(
            security_kind(directory),
            "private data path has the wrong file kind",
        ));
    }
    Ok(())
}

pub fn filetime_ticks(time: FILETIME) -> u64 {
    (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime)
}

/// Open a process for observation with query/synchronize rights; the caller
/// maps failures to identity or custody errors.
fn open_query_process(pid: u32, extra_access: u32) -> std::io::Result<ProcessHandle> {
    // SAFETY: no pointer arguments; request only read/synchronization rights.
    let process = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE | extra_access,
            0,
            pid,
        )
    };
    if process.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: OpenProcess returned a uniquely owned handle on success.
    Ok(ProcessHandle(process))
}

/// Creation, exit, kernel and user times of one observed process.
fn process_times(handle: HANDLE) -> std::io::Result<(FILETIME, FILETIME, FILETIME, FILETIME)> {
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: the caller lends a live process handle; all outputs are writable.
    if unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((creation, exit, kernel, user))
}

pub fn verified_process(pid: u32, start_time: u64, extra_access: u32) -> Result<ProcessHandle> {
    // The query/synchronize handle pins the observed process identity.
    let process = open_query_process(pid, extra_access)
        .map_err(|error| io_error("open daemon process", error))?;
    let identity_changed = || {
        Error::new(
            ErrorCode::ProcessIdentity,
            "the daemon process identity changed",
        )
    };
    let (creation, _, _, _) = process_times(process.0).map_err(|_| identity_changed())?;
    // SAFETY: the handle stays live for this zero-timeout liveness wait.
    let valid = unsafe { WaitForSingleObject(process.0, 0) } == WAIT_TIMEOUT;
    if !valid || filetime_ticks(creation) != start_time {
        return Err(identity_changed());
    }
    Ok(process)
}

pub struct ProcessHandle(HANDLE);

// SAFETY: the owned kernel handle is valid across threads.
unsafe impl Send for ProcessHandle {}

impl ProcessHandle {
    pub fn raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for ProcessHandle {
    fn drop(&mut self) {
        // SAFETY: this handle was uniquely acquired from OpenProcess.
        unsafe { CloseHandle(self.0) };
    }
}

pub fn open_observed_process(pid: u32) -> Result<(ProcessHandle, FILETIME, FILETIME, FILETIME)> {
    if pid == 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "process id must be positive",
        ));
    }
    // Source: dc6f70aa process_group.rs process_birth_identity. Query/synchronize
    // only; the opened process handle pins GetProcessTimes across the observation.
    let process = open_query_process(pid, 0).map_err(|error| {
        if error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
            Error::new(ErrorCode::ProcessGone, "recorded process no longer exists")
        } else {
            io_error("open process for observation", error)
        }
    })?;
    let (creation, _, kernel, user) = process_times(process.0)
        .map_err(|error| io_error("read process birth and CPU time", error))?;
    Ok((process, creation, kernel, user))
}

pub fn observed_process_state(process: &ProcessHandle) -> Result<ProcessState> {
    // SAFETY: a zero-time wait only observes this query/synchronize process handle.
    let state = match unsafe { WaitForSingleObject(process.0, 0) } {
        WAIT_OBJECT_0 => ProcessState::Exited,
        WAIT_TIMEOUT => ProcessState::Running,
        _ => {
            return Err(io_error(
                "observe process liveness",
                std::io::Error::last_os_error(),
            ));
        }
    };
    Ok(state)
}

pub fn recorded_process_alive(pid: u32, start_time: u64) -> Result<bool> {
    match open_observed_process(pid) {
        Ok((process, creation, _, _)) => {
            let state = observed_process_state(&process)?;
            Ok(filetime_ticks(creation) == start_time && state == ProcessState::Running)
        }
        Err(error) if error.code == ErrorCode::ProcessGone => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) async fn wait_recorded_process_exit(pid: u32, start_time: u64) {
    #[expect(
        clippy::disallowed_methods,
        reason = "Short RPCs need no process handle."
    )]
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let process = match verified_process(pid, start_time, 0) {
        Ok(process) => process,
        Err(_) if matches!(recorded_process_alive(pid, start_time), Ok(false)) => return,
        Err(_) => return std::future::pending().await,
    };
    loop {
        // SAFETY: the verified query handle pins the exact birth identity.
        match unsafe { WaitForSingleObject(process.0, 0) } {
            WAIT_OBJECT_0 => return,
            WAIT_TIMEOUT => {}
            _ => return std::future::pending().await,
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "Check a pinned process handle without blocking a Tokio thread."
        )]
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

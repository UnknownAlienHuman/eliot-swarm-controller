#![allow(
    unsafe_code,
    reason = "Windows process custody requires Job and process-handle FFI."
)]

mod data_acl;
pub(crate) mod runtime;
pub(crate) mod wmi_launch;

use super::io_error;
use super::process_observation::{
    CommandClass, MAX_PROCESS_SAMPLES, exited_sample, unknown_sample,
};
pub(crate) use data_acl::repair_managed_dir_acl;
use eliot_client::data_dir::DATA_DIR_ACL_UNREPAIRABLE_LOCATION;
use eliot_client::platform::windows::{
    LocalSecurityDescriptor, ProcessHandle, SecurityHandle, check_no_reparse_components,
    check_private_file_shape, current_user_sid_string, ensure_current_owner, filetime_ticks,
    interactive_session, observed_process_state, open_observed_process, open_security_handle,
    private_security_descriptor, recorded_process_alive, reject_reparse, try_acquire_global_event,
    validate_current_user_acl, validate_private_root, validate_store_file_acl, verbatim_file_path,
    verified_process, wide_path,
};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, ProcessIdentity, ProcessRecord, ProcessSample, ProcessSnapshot, ProcessState, Result,
};
use eliot_plugin::process_activity::{ProcessActivitySnapshot, ProcessFamilyState};
use eliot_plugin::sync::LockExt;
use std::ffi::{OsStr, c_void};
use std::fs;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Component, Path, PathBuf};
use std::ptr::{null, null_mut};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use windows_sys::Wdk::System::SystemInformation::{
    NtQuerySystemInformation, SystemProcessInformation,
};
use windows_sys::Win32::Foundation::{
    CloseHandle, DuplicateHandle, ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND,
    ERROR_MORE_DATA, ERROR_SHARING_VIOLATION, GetLastError, HANDLE, HLOCAL, HWND,
    INVALID_HANDLE_VALUE, STATUS_BUFFER_TOO_SMALL, STATUS_INFO_LENGTH_MISMATCH, STILL_ACTIVE,
    UNICODE_STRING, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, SE_FILE_OBJECT, SetSecurityInfo,
};
use windows_sys::Win32::Security::{
    DACL_SECURITY_INFORMATION, GetSecurityDescriptorDacl, PROTECTED_DACL_SECURITY_INFORMATION,
    SECURITY_ATTRIBUTES,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CREATE_NEW, CreateDirectoryW, CreateFileW, FILE_ALL_ACCESS,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, FILE_SHARE_DELETE, FILE_SHARE_READ,
    FILE_SHARE_WRITE, GetDiskFreeSpaceExW, GetFileInformationByHandle, MOVEFILE_REPLACE_EXISTING,
    MOVEFILE_WRITE_THROUGH, MoveFileExW, READ_CONTROL, WRITE_DAC,
};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW, TH32CS_SNAPPROCESS,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, IsProcessInJob, JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION,
    JOBOBJECT_BASIC_PROCESS_ID_LIST, JobObjectBasicAndIoAccountingInformation,
    JobObjectBasicProcessIdList, OpenJobObjectW, QueryInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Pipes::{
    CreateNamedPipeW, GetNamedPipeClientProcessId, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS,
    PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
};
use windows_sys::Win32::System::ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
use windows_sys::Win32::System::SystemInformation::{GetSystemTimeAsFileTime, GetTickCount64};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetExitCodeProcess, GetProcessTimes, OpenProcess,
    PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE,
    QueryFullProcessImageNameW, TerminateProcess, WaitForSingleObject,
};
use windows_sys::Win32::UI::Input::KeyboardAndMouse::IsWindowEnabled;
use windows_sys::Win32::UI::WindowsAndMessaging::{
    EnumWindows, GW_OWNER, GetWindow, GetWindowThreadProcessId, IsWindowVisible, PostMessageW,
    WM_CLOSE,
};

/// A one-shot directory change observation. Waiting with a zero timeout
/// checks the entire subtree without starting a polling thread.
pub(crate) struct DirectoryChange(usize);

impl DirectoryChange {
    pub(crate) fn watch(path: &Path) -> Option<Self> {
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_DIR_NAME,
            FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE,
            FILE_NOTIFY_CHANGE_SECURITY, FILE_NOTIFY_CHANGE_SIZE, FindFirstChangeNotificationW,
        };

        check_no_reparse_components(path).ok()?;
        let path = verbatim_file_path(path);
        // SAFETY: path is absolute and NUL-terminated for the duration of the call.
        let handle = unsafe {
            FindFirstChangeNotificationW(
                path.as_ptr(),
                1,
                FILE_NOTIFY_CHANGE_ATTRIBUTES
                    | FILE_NOTIFY_CHANGE_DIR_NAME
                    | FILE_NOTIFY_CHANGE_FILE_NAME
                    | FILE_NOTIFY_CHANGE_LAST_WRITE
                    | FILE_NOTIFY_CHANGE_SECURITY
                    | FILE_NOTIFY_CHANGE_SIZE,
            )
        };
        (handle != INVALID_HANDLE_VALUE).then(|| Self(handle as usize))
    }

    pub(crate) fn changed(&self) -> bool {
        // SAFETY: this wrapper owns the notification handle until drop.
        unsafe { WaitForSingleObject(self.0 as HANDLE, 0) != WAIT_TIMEOUT }
    }
}

impl Drop for DirectoryChange {
    fn drop(&mut self) {
        use windows_sys::Win32::Storage::FileSystem::FindCloseChangeNotification;

        // SAFETY: only this wrapper owns the live notification handle.
        unsafe { FindCloseChangeNotification(self.0 as HANDLE) };
    }
}

/// Shared by the daemon process itself and stand teardown, including when
/// the last directory disposition has already made the root absent.
pub(crate) fn acquire_start_removal_event(data_dir: &Path) -> Result<OwnedHandle> {
    let path = eliot_client::normalize_identity_data_dir(data_dir);
    for prefix in path.ancestors() {
        let mut canonical = match fs::canonicalize(prefix) {
            Ok(canonical) => canonical,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error("resolve daemon startup root", error)),
        };
        let suffix = path
            .strip_prefix(prefix)
            .expect("prefix comes from ancestors");
        if !suffix.as_os_str().is_empty() {
            canonical.push(suffix);
        }
        let hash = eliot_client::identity_data_scope(&canonical);
        return try_acquire_global_event(&format!(r"Global\EliotSwarmStartRemoval.{hash}"))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::OperatorBusy,
                    "daemon startup or stand removal is in progress",
                )
            });
    }
    Err(Error::new(
        ErrorCode::Unavailable,
        "daemon startup root has no existing ancestor",
    ))
}

/// Prefer breakaway from any enclosing Job. A private daemon can inherit
/// its caller's restrictive Job, which is outside its own Agents' Jobs.
pub(crate) fn create_private_directory(path: &Path) -> Result<bool> {
    let descriptor = private_security_descriptor(true)?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.raw(),
        bInheritHandle: 0,
    };
    let path_wide = verbatim_file_path(path);
    // SAFETY: path and security descriptor remain alive through the call.
    if unsafe { CreateDirectoryW(path_wide.as_ptr(), &attributes) } != 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::AlreadyExists {
        Ok(false)
    } else {
        Err(io_error("create private data directory", error))
    }
}

pub(crate) fn create_private_file_new(path: &Path) -> std::io::Result<fs::File> {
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

fn create_private_directories(path: &Path) -> Result<()> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        if matches!(
            component,
            Component::Prefix(_) | Component::RootDir | Component::CurDir
        ) {
            continue;
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(Error::new(
                        ErrorCode::UnsafeDataDir,
                        "data directory component is not a real directory",
                    ));
                }
                reject_reparse(&current)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let created = create_private_directory(&current)?;
                let metadata = fs::symlink_metadata(&current)
                    .map_err(|error| io_error("inspect created data directory", error))?;
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return Err(Error::new(
                        ErrorCode::UnsafeDataDir,
                        "created data directory component is not a real directory",
                    ));
                }
                reject_reparse(&current)?;
                validate_new_or_raced_directory(&current, created)?;
            }
            Err(error) => return Err(io_error("inspect data directory component", error)),
        }
    }
    Ok(())
}

fn validate_new_or_raced_directory(path: &Path, created: bool) -> Result<()> {
    let context = if created {
        "newly created"
    } else {
        "concurrently existing"
    };
    ensure_current_owner(path, true).map_err(|mut error| {
        *error.message = format!(
            "{context} data directory failed owner validation: {}",
            error.message
        );
        error
    })?;
    validate_current_user_acl(path, true).map_err(|mut error| {
        *error.message = format!(
            "{context} data directory failed ACL validation: {}",
            error.message
        );
        error
    })
}

pub(crate) fn ensure_private_root(path: &Path) -> Result<()> {
    check_no_reparse_components(path)?;
    match fs::symlink_metadata(path) {
        Ok(_) => return validate_private_root(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error("inspect data directory", error)),
    }
    create_private_directories(path)?;
    check_no_reparse_components(path)?;

    let metadata =
        fs::symlink_metadata(path).map_err(|error| io_error("inspect data directory", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
            "data directory must be a real directory, not a reparse point or file",
        ));
    }
    validate_private_root(path)
}

pub(crate) fn ensure_private_file(path: &Path) -> Result<()> {
    let metadata =
        fs::symlink_metadata(path).map_err(|error| io_error("inspect private file", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            "private data files must be regular files, not reparse points or devices",
        ));
    }
    reject_reparse(path)?;
    ensure_current_owner(path, false)?;
    set_current_user_acl(path, false)
}

/// Validate the daemon store file, including the original SQLite-created ACL
/// shape that has only an inherited full-access entry for its current owner.
pub(crate) fn validate_store_file(path: &Path) -> Result<()> {
    check_private_file_shape(path)?;
    validate_store_file_acl(path)
}

/// How long `replace_file` waits out readers that hold the target open.
const REPLACE_CONTENTION: std::time::Duration = std::time::Duration::from_secs(2);

/// Replace `target` with `source`. Any open handle on the target, even one that
/// shares delete access, makes `MoveFileExW` fail with `ERROR_ACCESS_DENIED`, and
/// CLI clients read `daemon.json` while a restarting daemon republishes it. Those
/// reads are brief, so the local, idempotent rename is retried for a bounded time.
/// This blocks the calling thread for at most `REPLACE_CONTENTION`: once at daemon
/// startup, and on log rotation, whose file only the daemon itself normally opens.
pub(crate) fn replace_file(source: &Path, target: &Path) -> Result<()> {
    let deadline = std::time::Instant::now() + REPLACE_CONTENTION;
    loop {
        let error = match replace_file_once(source, target) {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let contended = matches!(
            error.raw_os_error().map(|code| code as u32),
            Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION)
        );
        if !contended || std::time::Instant::now() >= deadline {
            return Err(io_error("replace daemon metadata", error));
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

pub(crate) fn replace_file_once(source: &Path, target: &Path) -> std::io::Result<()> {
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

/// Writes the preexisting marker for ordinary Windows process and daemon records.
pub(crate) fn legacy_host_boot_id() -> &'static str {
    static BOOT_MARKER: OnceLock<String> = OnceLock::new();
    BOOT_MARKER.get_or_init(|| {
        // SAFETY: GetSystemTimeAsFileTime initializes the writable FILETIME.
        let mut now = std::mem::MaybeUninit::uninit();
        unsafe { GetSystemTimeAsFileTime(now.as_mut_ptr()) };
        let now = filetime_ticks(unsafe { now.assume_init() });
        let uptime = unsafe { GetTickCount64() }.saturating_mul(10_000);
        format!(
            "windows-boot-filetime-estimate:{}",
            now.saturating_sub(uptime)
        )
    })
}

pub(crate) fn current_process_birth() -> Result<String> {
    // Source: v1 donor dc6f70aa, process_group.rs process_creation_filetime /
    // process_birth_identity; reduced to the current process's birth timestamp.
    let mut creation = std::mem::MaybeUninit::uninit();
    let mut exit = std::mem::MaybeUninit::uninit();
    let mut kernel = std::mem::MaybeUninit::uninit();
    let mut user = std::mem::MaybeUninit::uninit();
    // SAFETY: GetCurrentProcess is a valid pseudo-handle and each output points
    // to one writable FILETIME. The pseudo-handle needs no close.
    if unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            creation.as_mut_ptr(),
            exit.as_mut_ptr(),
            kernel.as_mut_ptr(),
            user.as_mut_ptr(),
        )
    } == 0
    {
        return Err(io_error(
            "read current process birth identity",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: GetProcessTimes initialized creation on success.
    let creation = unsafe { creation.assume_init() };
    let birth = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
    Ok(format!("windows-creation-filetime:{birth}"))
}

pub(crate) fn create_pipe_server(
    endpoint: &str,
    first_instance: bool,
) -> Result<tokio::net::windows::named_pipe::NamedPipeServer> {
    if !endpoint.starts_with(r"\\.\pipe\")
        || endpoint.chars().any(char::is_control)
        || endpoint.contains('\0')
    {
        return Err(Error::new(
            ErrorCode::InvalidEndpoint,
            "invalid named-pipe endpoint",
        ));
    }
    let descriptor = current_user_pipe_descriptor()?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    let endpoint_wide: Vec<u16> = endpoint.encode_utf16().chain(Some(0)).collect();
    let first_instance_flag = if first_instance {
        FILE_FLAG_FIRST_PIPE_INSTANCE
    } else {
        0
    };
    // SAFETY: the pipe name and SECURITY_ATTRIBUTES remain valid through the
    // call; its explicit DACL grants access only to this process's user SID.
    let handle = unsafe {
        CreateNamedPipeW(
            endpoint_wide.as_ptr(),
            windows_sys::Win32::Storage::FileSystem::PIPE_ACCESS_DUPLEX
                | FILE_FLAG_OVERLAPPED
                | first_instance_flag,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES,
            64 * 1024,
            64 * 1024,
            0,
            &attributes,
        )
    };
    // SAFETY: the descriptor was allocated by the Windows security API above.
    unsafe { windows_sys::Win32::Foundation::LocalFree(descriptor as HLOCAL) };

    if handle == INVALID_HANDLE_VALUE {
        return Err(io_error(
            "create named-pipe server",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: CreateNamedPipeW returned a fresh overlapped pipe handle. Tokio
    // takes ownership and registers the handle with its I/O driver.
    unsafe {
        tokio::net::windows::named_pipe::NamedPipeServer::from_raw_handle(handle)
            .map_err(|error| io_error("register named-pipe server", error))
    }
}

pub(crate) struct Job {
    handle: OwnedHandle,
    query: Arc<Mutex<Option<QueryHandle>>>,
    family_empty_confirmed: Arc<AtomicBool>,
}

pub(crate) struct LocalPeer {
    pid: u32,
    process: Option<QueryHandle>,
}

/// Basename of one pid from a Toolhelp snapshot: no process handle is opened,
/// so a daemon that cannot open the peer (a WMI-started daemon in session 0
/// versus a desktop from another process tree) still names it. The guard only
/// compares the basename, so this carries the same strength. Unknown or
/// exited pids read as None.
fn toolhelp_image_file_name(pid: u32) -> Option<String> {
    // SAFETY: the snapshot handle is closed on every path below; the entry is
    // caller-owned and sized before the first enumeration call.
    unsafe {
        let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snapshot == INVALID_HANDLE_VALUE {
            return None;
        }
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        let mut found = None;
        if Process32FirstW(snapshot, &mut entry) != 0 {
            loop {
                if entry.th32ProcessID == pid {
                    let len = entry
                        .szExeFile
                        .iter()
                        .position(|&unit| unit == 0)
                        .unwrap_or(entry.szExeFile.len());
                    found = String::from_utf16(&entry.szExeFile[..len]).ok();
                    break;
                }
                if Process32NextW(snapshot, &mut entry) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snapshot);
        found.filter(|name| !name.is_empty())
    }
}

impl LocalPeer {
    pub(crate) fn is_interactive_desktop(&self) -> bool {
        self.image_path()
            .as_deref()
            .and_then(|image| Path::new(image).file_name())
            .and_then(|name| name.to_str())
            .map(str::to_owned)
            .or_else(|| toolhelp_image_file_name(self.pid))
            .is_some_and(|name| name.eq_ignore_ascii_case("swarm-desktop.exe"))
            && interactive_session(self.pid)
    }

    pub(crate) fn process_id(&self) -> u32 {
        self.pid
    }

    pub(crate) fn image_path(&self) -> Option<String> {
        self.process
            .as_ref()
            .and_then(|process| process_image_path(process.0))
    }

    pub(crate) fn capture(pipe: &tokio::net::windows::named_pipe::NamedPipeServer) -> Option<Self> {
        let mut pid = 0;
        // SAFETY: the accepted pipe instance is live and pid is a writable DWORD.
        if unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle(), &mut pid) } == 0 || pid == 0 {
            return None;
        }
        // SAFETY: OpenProcess takes a PID and returns a new noninheritable handle.
        let handle = unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
                0,
                pid,
            )
        };
        if handle.is_null() {
            // SAFETY: this is the thread's error from the failed OpenProcess.
            return (unsafe { GetLastError() } == ERROR_ACCESS_DENIED)
                .then_some(Self { pid, process: None });
        }
        Some(Self {
            pid,
            process: Some(QueryHandle(handle)),
        })
    }

    pub(crate) fn inspect(self, _owned_agents: bool) -> Result<Self> {
        self.verify()?;
        Ok(self)
    }

    pub(crate) fn outside_all_jobs(&self) -> bool {
        self.process.as_ref().is_some_and(|process| {
            let mut contained = 0;
            // SAFETY: the pinned process has query access. A null Job handle
            // asks the kernel about membership in any Job.
            let queried = unsafe { IsProcessInJob(process.0, null_mut(), &mut contained) };
            queried != 0 && contained == 0
        })
    }

    pub(crate) fn verify(&self) -> Result<()> {
        let Some(process) = &self.process else {
            // With a denied process handle, every Job must resolve the
            // kernel-reported client PID through its own member list.
            return Ok(());
        };
        // SAFETY: the process handle has synchronize access and outlives the wait.
        if unsafe { WaitForSingleObject(process.0, 0) } != WAIT_TIMEOUT {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "named-pipe client is no longer live",
            ));
        }
        Ok(())
    }
}

/// A wait is only a wake hint. Never keep the Runtime's Job open across await.
pub(crate) async fn wait_restart_exit(
    generation: &eliot_store::RetainedGeneration,
    missing: &str,
) -> Result<bool> {
    for record in &generation.processes {
        if let Some(process) = pin_process(&record.identity) {
            runtime::wait_process(Arc::new(Mutex::new(process.handle))).await?;
            return Ok(true);
        }
    }
    if missing == "windows_process_live" {
        // Exit raced registration, or the snapshot saw an inaccessible process.
        return Ok(!super::custody::windows_recorded_process_live(generation)?);
    }
    if missing != "windows_job_live" {
        return Ok(false);
    }
    let Some(namespace) = &generation.custody_namespace else {
        return Ok(false);
    };
    let name =
        super::custody::agent_custody_name(namespace, &generation.agent, generation.generation);
    JobMembership::runtime(name.clone()).wait_empty().await?;
    Ok(!named_job_exists(&name)?)
}

pub(crate) struct JobMembership(JobQuery);

enum JobQuery {
    Owned(Arc<Mutex<Option<QueryHandle>>>),
    Runtime(String),
}

impl JobQuery {
    fn query<T>(&self, read: impl FnOnce(Option<HANDLE>) -> Result<T>) -> Result<T> {
        match self {
            Self::Owned(query) => {
                let handle = query.lock_recover();
                read(handle.as_ref().map(|handle| handle.0))
            }
            Self::Runtime(name) => {
                // Hold a query handle only for this observation. The daemon
                // cannot keep the Runtime's kill-on-close Job alive.
                let handle = open_named_job_for_query(name)?.map(QueryHandle);
                read(handle.as_ref().map(|handle| handle.0))
            }
        }
    }
}

impl JobMembership {
    /// Pin one current member at a time. Re-read membership after each exit
    /// to include children born during the wait. Never retain a named Job
    /// handle across await: the Runtime owns its kill-on-close lifetime.
    pub(super) async fn wait_empty(&self) -> Result<()> {
        loop {
            let member = self.0.query(|job| {
                let Some(job) = job else {
                    return Ok(None);
                };
                let (pids, complete) = job_members(job)?;
                if complete && pids.is_empty() {
                    return Ok(None);
                }
                for pid in pids {
                    let process = match open_observed_process(pid) {
                        Ok((process, ..)) => process,
                        Err(error) if error.code == ErrorCode::ProcessGone => continue,
                        Err(error) => return Err(error),
                    };
                    if process_in_job(&process, job)? {
                        return Ok(Some(Some(process)));
                    }
                }
                // Every listed member left before its handle could be pinned.
                Ok(Some(None))
            })?;
            match member {
                None => return Ok(()),
                Some(Some(process)) => runtime::wait_process(Arc::new(Mutex::new(process))).await?,
                Some(None) => tokio::task::yield_now().await,
            }
        }
    }

    pub(crate) fn runtime(name: String) -> Self {
        Self(JobQuery::Runtime(name))
    }

    pub(crate) fn contains(&self, peer: &LocalPeer) -> Result<bool> {
        let runtime = matches!(self.0, JobQuery::Runtime(_));
        self.0.query(|job| {
            let Some(job) = job else {
                // A Runtime's named kill-on-close Job that no longer exists has
                // no members: the daemon never holds it open. A closed owned
                // query handle stays unknown.
                if runtime {
                    return Ok(false);
                }
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnknown,
                    "owned Job query handle is closed",
                )
                .with_where("owner.peer.job_closed"));
            };
            let Some(process) = &peer.process else {
                let (pids, complete) = job_members(job)?;
                if pids.contains(&peer.pid) {
                    return Ok(true);
                }
                if !complete {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnknown,
                        "owned Job member list is incomplete",
                    ));
                }
                return Ok(false);
            };
            let mut contained = 0;
            // SAFETY: both handles remain live during this read-only membership query.
            if unsafe { IsProcessInJob(process.0, job, &mut contained) } == 0 {
                return Err(io_error(
                    "verify owned Job membership",
                    std::io::Error::last_os_error(),
                ));
            }
            Ok(contained != 0)
        })
    }
}

// The owned kernel handle may be transferred to another thread; no borrowed
// pointer or thread-affine state is stored in this wrapper.
impl Job {
    fn raw_handle(&self) -> HANDLE {
        self.handle.as_raw_handle() as HANDLE
    }

    fn query_handle(&self) -> Result<std::sync::MutexGuard<'_, Option<QueryHandle>>> {
        let mut query = self.query.lock_recover();
        if query.is_none() {
            let mut handle = null_mut();
            // JOB_OBJECT_QUERY (0x0004) is documented by Job Object Security and
            // Access Rights but is not exported by windows-sys 0.61.2.
            // SAFETY: duplicate our private Job with query-only, non-inheritable access.
            if unsafe {
                DuplicateHandle(
                    GetCurrentProcess(),
                    self.raw_handle(),
                    GetCurrentProcess(),
                    &mut handle,
                    0x0004,
                    0,
                    0,
                )
            } == 0
            {
                return Err(io_error(
                    "duplicate owned Job query handle",
                    std::io::Error::last_os_error(),
                ));
            }
            *query = Some(QueryHandle(handle));
        }
        Ok(query)
    }

    pub(crate) fn membership(&self) -> Result<JobMembership> {
        drop(self.query_handle()?);
        Ok(JobMembership(JobQuery::Owned(Arc::clone(&self.query))))
    }

    pub(crate) fn observer(&self, pid: u32) -> Result<ProcessObserver> {
        let query = self.query_handle()?;
        let handle = query
            .as_ref()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnknown,
                    "owned Job query handle is closed",
                )
            })?
            .0;
        let (sample, contained) =
            read_job_process(Some(handle), pid, legacy_host_boot_id(), "", "plugin", 0)?;
        if !contained || sample.record.state != ProcessState::Running {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "plugin is no longer live in its owned Job",
            ));
        }
        Ok(ProcessObserver {
            query: JobQuery::Owned(Arc::clone(&self.query)),
            family_empty_confirmed: Arc::clone(&self.family_empty_confirmed),
            root: sample.record.identity,
            root_exit: None,
            activity: ProcessActivitySnapshot::UNKNOWN,
        })
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        self.family_empty_confirmed.store(false, Ordering::Release);
        let (pids, complete) = job_members(self.raw_handle())?;
        let empty = complete && pids.is_empty();
        self.family_empty_confirmed.store(empty, Ordering::Release);
        Ok(empty)
    }

    /// Source: v1 donor dc6f70aa, process_group.rs. This uses only its Job
    /// Object lifetime/assignment mechanism; process schemas and wrappers stay local.
    pub(crate) fn new_kill_on_close() -> Result<Self> {
        Self::new_with_leaf_limit(false, None)
    }

    /// A kill-on-close Job whose name lets a later daemon prove it closed.
    /// An existing object with that name is never adopted as custody.
    pub(crate) fn new_named_kill_on_close(name: &str) -> Result<Self> {
        Self::new_with_leaf_limit(false, Some(name))
    }

    pub(crate) fn assign_current_process(&self) -> Result<()> {
        // SAFETY: the Job is owned and the pseudo-handle denotes this Runtime.
        if unsafe { AssignProcessToJobObject(self.raw_handle(), GetCurrentProcess()) } == 0 {
            return Err(io_error(
                "assign Runtime root to its named Job",
                std::io::Error::last_os_error(),
            ));
        }
        Ok(())
    }

    pub(crate) fn new_leaf() -> Result<Self> {
        Self::new_with_leaf_limit(true, None)
    }

    fn new_with_leaf_limit(leaf: bool, name: Option<&str>) -> Result<Self> {
        let handle =
            match eliot_plugin::native_cli::create_kill_on_close_job(name.map(OsStr::new), leaf) {
                Ok(handle) => handle,
                Err(error)
                    if name.is_some()
                        && error.raw_os_error() == Some(ERROR_ALREADY_EXISTS as i32) =>
                {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyConflict,
                        "a Job Object with this custody name already exists",
                    ));
                }
                Err(error) => {
                    return Err(io_error("create or configure process Job Object", error));
                }
            };
        Ok(Self {
            handle,
            query: Arc::new(Mutex::new(None)),
            family_empty_confirmed: Arc::new(AtomicBool::new(false)),
        })
    }

    pub(super) fn assign_suspended(&self, process: HANDLE) -> Result<()> {
        self.family_empty_confirmed.store(false, Ordering::Release);
        // The process was created with CREATE_SUSPENDED, so assignment occurs
        // before any child instruction can execute.
        // SAFETY: both handles are live and owned by this launch operation.
        if unsafe { AssignProcessToJobObject(self.raw_handle(), process) } == 0 {
            let error = std::io::Error::last_os_error();
            let mut in_job = 0;
            // SAFETY: process is still suspended and the output flag is writable.
            let nested = error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
                && unsafe { IsProcessInJob(process, null_mut(), &mut in_job) } != 0
                && in_job != 0;
            // The suspended process is not in our Job if assignment failed.
            // SAFETY: process is the live handle returned by Tokio's spawn.
            unsafe { TerminateProcess(process, 1) };
            if nested {
                return Err(Error::windows_nested_job());
            }
            return Err(io_error("assign suspended process to Job Object", error));
        }

        Ok(())
    }

    pub(super) fn resume_assigned(&self, process: HANDLE) -> Result<()> {
        // Tokio exposes the process handle and async stdio, but not the primary
        // thread handle required by ResumeThread. This narrow NT call resumes
        // only after the exact Job membership has been established.
        let status = unsafe { NtResumeProcess(process) };
        if status < 0 {
            // SAFETY: the Job owns the suspended process and kills its members.
            unsafe { TerminateJobObject(self.raw_handle(), 1) };
            return Err(Error::new(
                ErrorCode::ProcessResumeFailed,
                format!("NtResumeProcess returned status {status:#x}"),
            ));
        }
        Ok(())
    }

    pub(crate) fn terminate(&self) -> Result<()> {
        // SAFETY: this wrapper owns a live Job handle.
        if unsafe { TerminateJobObject(self.raw_handle(), 1) } == 0 {
            Err(io_error(
                "terminate process Job Object",
                std::io::Error::last_os_error(),
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // A retained observer never retains a Job handle beyond this owner.
        // Explicitly terminate, then close the shared query handle before the
        // original handle: kill-on-close remains effective even if termination fails.
        let _ = self.terminate();
        self.query.lock_recover().take();
    }
}

/// Terminate the exact named generation Job, independently of its runtime actor.
/// A removed routing entry does not imply a closed Job: the actor task can
/// still own it while draining or stuck, keeping tool descendants alive
/// after a stop that reports `not_found`. Opening by name never adopts
/// custody: a missing name means the generation already closed and there is
/// nothing to terminate. Returns false only when the name is absent; a live
/// Job must be observed empty within the bounded wait or the outcome is unknown.
pub(crate) fn terminate_named_generation_job(name: &str) -> Result<bool> {
    terminate_named_job(name, JobTermination::Generation)
}

/// Terminate one recorded TaskAttempt Job only when its exact plugin root is
/// still a member. Descendants may also be present; the Job name plus the
/// exact root birth identity binds that whole contained family.
pub(crate) fn terminate_named_task_job(
    name: &str,
    expected: &eliot_core::ProcessIdentity,
) -> Result<bool> {
    terminate_named_job(name, JobTermination::Task(expected))
}

enum JobTermination<'a> {
    Generation,
    Task(&'a eliot_core::ProcessIdentity),
}

fn terminate_named_job(name: &str, target: JobTermination<'_>) -> Result<bool> {
    let (label, job_kind) = match target {
        JobTermination::Generation => ("recorded custody Job Object", "generation"),
        JobTermination::Task(_) => ("recorded Task custody Job Object", "Task"),
    };
    let wide: Vec<u16> = OsStr::new(name).encode_wide().chain(Some(0)).collect();
    // JOB_OBJECT_TERMINATE (0x0008) plus the query-only rights from
    // Job::observer; neither is exported by windows-sys 0.61.2.
    const TERMINATE_AND_QUERY: u32 = 0x0008 | 0x0004;
    // SAFETY: `wide` is a NUL-terminated name that outlives the call.
    let handle = unsafe { OpenJobObjectW(TERMINATE_AND_QUERY, 0, wide.as_ptr()) };
    if handle.is_null() {
        let error = std::io::Error::last_os_error();
        return if error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) {
            Ok(false)
        } else {
            Err(io_error(&format!("open {label}"), error))
        };
    }
    if let JobTermination::Task(expected) = target {
        let verified = job_members(handle).and_then(|(members, complete)| {
            if !complete {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task Job membership is incomplete; no process was terminated",
                ));
            }
            if members.is_empty() {
                return Ok(false);
            }
            let member = if members.contains(&expected.pid) {
                let process = verified_process(expected.pid, expected.start_time, 0)?;
                process_in_job(&process, handle)?
            } else {
                false
            };
            if !member {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task Job does not contain the exact recorded plugin root; no process was terminated",
                ));
            }
            Ok(true)
        });
        if !matches!(verified, Ok(true)) {
            // SAFETY: this function owns the handle and has not dispatched termination.
            unsafe { CloseHandle(handle) };
            return verified;
        }
    }
    // SAFETY: handle was opened above and is not shared.
    let terminated = unsafe { TerminateJobObject(handle, 1) } != 0;
    let terminated_error = std::io::Error::last_os_error();
    // Members die asynchronously after termination; confirm emptiness on a
    // bounded wait before reporting, the same way the owned stop path does.
    let mut empty = false;
    if terminated {
        for _ in 0..20 {
            match job_members(handle) {
                Ok((pids, complete)) if complete && pids.is_empty() => {
                    empty = true;
                    break;
                }
                Ok(_) => std::thread::sleep(std::time::Duration::from_millis(100)),
                Err(_) => break,
            }
        }
    }
    // SAFETY: handle was opened above and is not shared.
    unsafe { CloseHandle(handle) };
    if !terminated {
        return Err(io_error(&format!("terminate {label}"), terminated_error));
    }
    if !empty {
        return Err(Error::new(
            ErrorCode::Unknown,
            format!("terminated {job_kind} Job did not confirm empty before its deadline"),
        ));
    }
    Ok(true)
}

/// Whether a named kill-on-close custody Job has been closed. The name leaves
/// the namespace when the last handle closes, which tells the kernel to
/// terminate every member. These Jobs do not allow breakaway.
/// An open Job counts only when it has no member.
pub(crate) fn named_job_closed(name: &str) -> Result<bool> {
    let Some(handle) = open_named_job_for_query(name)? else {
        return Ok(true);
    };
    let members = job_members(handle);
    // SAFETY: handle was opened above and is not shared.
    unsafe { CloseHandle(handle) };
    let (pids, complete) = members?;
    Ok(complete && pids.is_empty())
}

fn open_named_job_for_query(name: &str) -> Result<Option<HANDLE>> {
    let wide: Vec<u16> = OsStr::new(name).encode_wide().chain(Some(0)).collect();
    // JOB_OBJECT_QUERY (0x0004); see Job::observer.
    // SAFETY: `wide` is a NUL-terminated name that outlives the call.
    let handle = unsafe { OpenJobObjectW(0x0004, 0, wide.as_ptr()) };
    if handle.is_null() {
        let error = std::io::Error::last_os_error();
        return if error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) {
            Ok(None)
        } else {
            Err(io_error("open recorded custody Job Object", error))
        };
    }
    Ok(Some(handle))
}

fn process_in_named_job(name: &str, process: &ProcessHandle) -> Result<Option<bool>> {
    let Some(handle) = open_named_job_for_query(name)? else {
        return Ok(None);
    };
    let member = process_in_job(process, handle);
    // SAFETY: this query owns the handle and does not share it.
    unsafe { CloseHandle(handle) };
    member.map(Some)
}

pub(crate) fn named_job_exists(name: &str) -> Result<bool> {
    Ok(open_named_job_for_query(name)?.map(QueryHandle).is_some())
}

fn process_in_job(process: &ProcessHandle, job: HANDLE) -> Result<bool> {
    let mut member = 0;
    // SAFETY: both handles are live and member is a writable BOOL.
    if unsafe { IsProcessInJob(process.raw(), job, &mut member) } == 0 {
        return Err(io_error(
            "verify exact process membership in the named Job",
            std::io::Error::last_os_error(),
        ));
    }
    Ok(member != 0)
}

/// Whether a numeric process id names a process that has not exited yet.
/// Query-only rights are used and the handle is always closed. A reused PID
/// reads as alive, which only keeps a directory: never a deletion proof.
pub(crate) fn lock_owner_process_alive(pid: u32) -> bool {
    // SAFETY: OpenProcess with query-only rights performs no write to the
    // target; the handle is closed on every path below.
    unsafe {
        let process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if process.is_null() {
            return false;
        }
        let mut code: u32 = 0;
        let ok = GetExitCodeProcess(process, &mut code) != 0;
        CloseHandle(process);
        ok && code == STILL_ACTIVE as u32
    }
}

/// Whether a process recorded by an earlier daemon (exact creation FILETIME)
/// is still running. A missing, exited or reused PID is not that process.
pub(crate) fn process_start_time(pid: u32) -> Result<u64> {
    let (sample, _) = read_job_process(None, pid, "", "", "", 0)?;
    if sample.record.state == ProcessState::Exited {
        return Err(Error::new(
            ErrorCode::ProcessGone,
            "the launched process already exited",
        ));
    }
    Ok(sample.record.identity.start_time)
}

/// Request a graceful close of the recorded desktop only. Keep the process
/// handle through the wait; a later process with the same PID is not authority.
pub(crate) fn close_desktop(pid: u32, start_time: u64) -> Result<()> {
    let (process, creation, _, _) = match open_observed_process(pid) {
        Err(error) if error.code == ErrorCode::ProcessGone => return Ok(()),
        observed => observed?,
    };
    if filetime_ticks(creation) != start_time
        || observed_process_state(&process)? == ProcessState::Exited
    {
        return Ok(());
    }
    let busy = || {
        Error::new(
            ErrorCode::DesktopBusy,
            format!("desktop PID {pid} did not close; finish its pending interaction and retry"),
        )
    };
    struct Search {
        pid: u32,
        window: HWND,
    }
    unsafe extern "system" fn find_main_window(window: HWND, search: isize) -> i32 {
        // SAFETY: the synchronous EnumWindows invocation lends this Search
        // exclusively to the callback and does not retain its pointer.
        let search = unsafe { &mut *(search as *mut Search) };
        if !is_desktop_main_window(window, search.pid) {
            return 1;
        }
        search.window = window;
        0
    }
    // Match .NET MainWindowFinder: first visible unowned top-level window
    // of the exact PID. A disabled first match is not permission to pick another.
    let mut search = Search {
        pid,
        window: null_mut(),
    };
    // SAFETY: search remains valid until synchronous enumeration returns. The
    // API visits only the calling desktop. A missing match grants no authority.
    unsafe {
        EnumWindows(
            Some(find_main_window),
            (&mut search as *mut Search) as isize,
        )
    };
    let window = search.window;
    if window.is_null() {
        return Err(busy());
    }

    if observed_process_state(&process)? == ProcessState::Exited {
        return Ok(());
    }
    // SAFETY: use the non-null HWND only as a Window Manager identifier. Recheck
    // ownership immediately before the post; Win32 cannot pin an HWND here.
    if unsafe { IsWindowEnabled(window) } == 0
        || !is_desktop_main_window(window, pid)
        || unsafe { PostMessageW(window, WM_CLOSE, 0, 0) } == 0
    {
        return Err(busy());
    }
    // SAFETY: wait on the same query/synchronize handle, never reopen by PID.
    match unsafe { WaitForSingleObject(process.raw(), 5_000) } {
        WAIT_OBJECT_0 => Ok(()),
        WAIT_TIMEOUT => Err(busy()),
        _ => Err(io_error(
            "wait for desktop close",
            std::io::Error::last_os_error(),
        )),
    }
}

fn is_desktop_main_window(window: HWND, pid: u32) -> bool {
    let mut owner_pid = 0;
    // SAFETY: these calls only query the selected HWND; owner_pid is writable.
    unsafe {
        GetWindow(window, GW_OWNER).is_null()
            && IsWindowVisible(window) != 0
            && GetWindowThreadProcessId(window, &mut owner_pid) != 0
            && owner_pid == pid
    }
}

/// Checks the exact process birth from a system snapshot when opening an
/// individual process handle is denied. The snapshot is observation-only: it
/// never grants authority to signal or otherwise control the process.
pub(crate) fn recorded_process_alive_with_snapshot(pid: u32, start_time: u64) -> Result<bool> {
    match recorded_process_alive(pid, start_time) {
        Ok(alive) => Ok(alive),
        Err(_) => process_snapshot_contains_identity(pid, start_time),
    }
}

pub(super) fn process_snapshot_contains_identity(pid: u32, start_time: u64) -> Result<bool> {
    process_snapshot_contains_any(&[(pid, start_time)])
}

/// Checks recorded births in one observation without opening their processes.
pub(super) fn process_snapshot_contains_any(identities: &[(u32, u64)]) -> Result<bool> {
    if identities.is_empty() {
        return Ok(false);
    }
    if identities
        .iter()
        .any(|&(pid, birth)| pid == 0 || birth == 0)
    {
        return Err(process_snapshot_error(
            "recorded process identity is incomplete",
        ));
    }
    const MAX_BYTES: usize = 64 * 1024 * 1024;
    let mut capacity: usize = 64 * 1024;
    while capacity <= MAX_BYTES {
        let mut storage = vec![0u64; capacity.div_ceil(size_of::<u64>())];
        let buffer_len = storage.len() * size_of::<u64>();
        let mut returned = 0u32;
        // SAFETY: storage is aligned and writable for the bounded length.
        let status = unsafe {
            NtQuerySystemInformation(
                SystemProcessInformation,
                storage.as_mut_ptr().cast(),
                buffer_len as u32,
                &mut returned,
            )
        };
        match status {
            0 if returned as usize <= buffer_len => {
                // SAFETY: the initialized allocation covers the returned length.
                let bytes = unsafe {
                    slice::from_raw_parts(storage.as_ptr().cast::<u8>(), returned as usize)
                };
                return parse_process_snapshot(bytes, identities);
            }
            STATUS_INFO_LENGTH_MISMATCH | STATUS_BUFFER_TOO_SMALL => {
                capacity = (returned as usize).max(buffer_len * 2);
            }
            _ => {
                return Err(process_snapshot_error(format!(
                    "NtQuerySystemInformation returned {status:#010x}, length {returned}"
                )));
            }
        }
    }
    Err(process_snapshot_error(
        "process snapshot exceeded its bounded capacity",
    ))
}

fn parse_process_snapshot(mut entries: &[u8], identities: &[(u32, u64)]) -> Result<bool> {
    // SYSTEM_PROCESS_INFORMATION through UniqueProcessId. Winternl.h leaves
    // the three times in Reserved1; the process creation FILETIME is at 0x20.
    #[repr(C)]
    struct ProcessInformationPrefix {
        next_entry_offset: u32,
        _thread_count: u32,
        _reserved: [u8; 24],
        create_time: i64,
        _cpu_times: [u8; 16],
        _image_name: UNICODE_STRING,
        _base_priority: i32,
        process_id: usize,
    }

    // Check this process against the handle-based reading before using the
    // snapshot as exit evidence. A layout mismatch leaves custody unknown.
    let self_pid = std::process::id();
    let self_birth = process_start_time(self_pid)?;
    let mut self_matches = false;
    let mut recorded_alive = false;
    loop {
        if entries.len() < size_of::<ProcessInformationPrefix>() {
            return Err(process_snapshot_error("truncated process snapshot entry"));
        }
        // SAFETY: the prefix fits in the slice. Its fields admit arbitrary bits,
        // and the image name pointer is never dereferenced.
        let entry = unsafe {
            entries
                .as_ptr()
                .cast::<ProcessInformationPrefix>()
                .read_unaligned()
        };
        if entry.process_id == self_pid as usize {
            self_matches = entry.create_time as u64 == self_birth;
        }
        for &(pid, start_time) in identities {
            if entry.process_id != pid as usize {
                continue;
            }
            if entry.create_time <= 0 {
                return Err(process_snapshot_error(
                    "process snapshot contains an invalid CreateTime",
                ));
            }
            recorded_alive |= entry.create_time as u64 == start_time;
        }
        let next = entry.next_entry_offset as usize;
        if next == 0 {
            return if self_matches {
                Ok(recorded_alive)
            } else {
                Err(process_snapshot_error(
                    "process snapshot birth layout did not match",
                ))
            };
        }
        if next < size_of::<ProcessInformationPrefix>() || next >= entries.len() {
            return Err(process_snapshot_error(
                "invalid process snapshot entry offset",
            ));
        }
        entries = &entries[next..];
    }
}

fn process_snapshot_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProcessObservation, message)
}

pub(crate) fn recorded_process_argv(pid: u32, start_time: u64) -> Result<Vec<String>> {
    let process = verified_process(pid, start_time, 0)?;
    let command_line = process_command_line(process.raw()).ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "the daemon command line is unavailable",
        )
    })?;
    Ok(eliot_core::split_windows_command_line(&command_line))
}

pub(crate) fn recorded_process_image(pid: u32, start_time: u64) -> Result<PathBuf> {
    let process = verified_process(pid, start_time, 0)?;
    process_image_path(process.raw())
        .map(PathBuf::from)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "the daemon executable is unavailable",
            )
        })
}

pub(crate) fn terminate_recorded_process(pid: u32, start_time: u64) -> Result<()> {
    if !recorded_process_alive(pid, start_time)? {
        return Ok(());
    }
    let process = match verified_process(pid, start_time, PROCESS_TERMINATE) {
        Ok(process) => process,
        Err(_) if !recorded_process_alive(pid, start_time)? => return Ok(()),
        Err(error) => return Err(error),
    };
    // SAFETY: this handle belongs to the exact candidate process verified above.
    unsafe {
        TerminateProcess(process.raw(), 1);
        if WaitForSingleObject(process.raw(), 5000) == WAIT_OBJECT_0 {
            return Ok(());
        }
    }
    Err(Error::new(
        ErrorCode::ProcessIdentity,
        "the replacement process did not exit",
    ))
}

/// Read-only query/synchronize handle pinning one exact verified process identity
/// on Windows so its exit code remains readable if the parent harness closes its
/// own child handle between sampling ticks.
pub(crate) struct PinnedProcess {
    handle: ProcessHandle,
}

/// Creation FILETIME (100 ns since 1601) to Unix milliseconds.
pub(crate) fn process_start_unix_ms(start_time: u64) -> Option<i64> {
    const UNIX_EPOCH_FILETIME: u64 = 116_444_736_000_000_000;
    i64::try_from(start_time.checked_sub(UNIX_EPOCH_FILETIME)? / 10_000).ok()
}

pub(crate) fn pin_process(identity: &ProcessIdentity) -> Option<PinnedProcess> {
    if identity.pid == 0 || identity.start_time == 0 {
        return None;
    }
    let handle = verified_process(identity.pid, identity.start_time, 0).ok()?;
    Some(PinnedProcess { handle })
}

impl PinnedProcess {
    pub(crate) fn poll_exit(&self) -> (ProcessState, Option<i32>) {
        // SAFETY: `self.handle.0` is an owned live query/synchronize process handle.
        match unsafe { WaitForSingleObject(self.handle.raw(), 0) } {
            WAIT_TIMEOUT => (ProcessState::Running, None),
            WAIT_OBJECT_0 => {
                let mut exit_code = 0;
                // SAFETY: process handle is signaled exited and `exit_code` is writable.
                let code = if unsafe { GetExitCodeProcess(self.handle.raw(), &mut exit_code) } != 0
                {
                    Some(exit_code as i32)
                } else {
                    None
                };
                (ProcessState::Exited, code)
            }
            _ => (ProcessState::Unknown, None),
        }
    }
}

pub(crate) fn inspect_process_node(pid: u32, start_time: u64) -> Option<super::ProcessNodeInfo> {
    let process = verified_process(pid, start_time, 0).ok()?;
    let parent_pid = process_parent_pid(process.raw());
    let image_path = process_image_path(process.raw());
    let command_line = process_command_line(process.raw());
    let mut argv = command_line
        .as_deref()
        .map(eliot_core::split_windows_command_line)
        .unwrap_or_default();
    if argv.len() > MAX_HEAVY_ARGV_TOKENS {
        argv.truncate(MAX_HEAVY_ARGV_TOKENS);
    }
    Some(super::ProcessNodeInfo {
        parent_pid,
        process_group: None,
        image_path,
        command_line,
        argv,
    })
}
/// ProcessCommandLineInformation class for NtQueryInformationProcess.
const PROCESS_COMMAND_LINE_INFORMATION: u32 = 60;
/// ProcessBasicInformation class for NtQueryInformationProcess (parent pid).
const PROCESS_BASIC_INFORMATION: u32 = 0;
/// Ancestor depth bound for heavy attribution: the harness wrapper, driver
/// and compiler sit within a few levels; anything deeper is not one command.
const HEAVY_ANCESTOR_DEPTH: usize = 8;
/// Cap on one argv read: only the program plus its first tokens ever matter
/// downstream, and the full line never persists.
const MAX_HEAVY_ARGV_TOKENS: usize = 64;

#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtQueryInformationProcess(
        ProcessHandle: HANDLE,
        ProcessInformationClass: u32,
        ProcessInformation: *mut c_void,
        ProcessInformationLength: u32,
        ReturnLength: *mut u32,
    ) -> i32;
}

/// `PROCESS_BASIC_INFORMATION` prefix for the parent pid read (Microsoft
/// Learn: NtQueryInformationProcess). Only the inherited pid is used.
#[repr(C)]
#[allow(
    non_snake_case,
    reason = "Windows ABI fields must retain the platform's required spelling."
)]
struct ProcessBasicInformation {
    ExitStatus: i32,
    PebBaseAddress: *mut c_void,
    AffinityMask: usize,
    BasePriority: i32,
    UniqueProcessId: usize,
    InheritedFromUniqueProcessId: usize,
}

/// Bounded program identity for one process: the image basename plus at most
/// one subcommand token, classified at read time so full argv never persists.
///
/// Microsoft Learn: QueryFullProcessImageNameW for the image (documented,
/// same query rights the observer already holds); NtQueryInformationProcess
/// with ProcessCommandLineInformation for the command line (documented entry
/// point). Access-denied, exited-race and unparseable results fail closed to
/// the image-only category or to None.
/// Parent pid for heavy attribution (Microsoft Learn:
/// NtQueryInformationProcess with ProcessBasicInformation). Exited races and
/// denied queries fail closed to None; pid 0 is never a parent.
fn process_parent_pid(process: HANDLE) -> Option<u32> {
    let mut info = ProcessBasicInformation {
        ExitStatus: 0,
        PebBaseAddress: null_mut(),
        AffinityMask: 0,
        BasePriority: 0,
        UniqueProcessId: 0,
        InheritedFromUniqueProcessId: 0,
    };
    let mut returned: u32 = 0;
    // SAFETY: info is caller-owned and sized; the kernel fills the struct.
    let status = unsafe {
        NtQueryInformationProcess(
            process,
            PROCESS_BASIC_INFORMATION,
            &mut info as *mut ProcessBasicInformation as *mut c_void,
            std::mem::size_of::<ProcessBasicInformation>() as u32,
            &mut returned,
        )
    };
    if status != 0 {
        return None;
    }
    let parent = u32::try_from(info.InheritedFromUniqueProcessId).ok()?;
    if parent == 0 {
        return None;
    }
    Some(parent)
}

/// Bounded argv plus parent pid for one process in a single query handle.
/// Empty, overlong or unreadable results fail closed to None; the full line
/// never persists.
fn query_argv_and_parent(process: HANDLE) -> Option<(Vec<String>, Option<u32>)> {
    let cmdline = process_command_line(process)?;
    let mut argv = eliot_core::split_windows_command_line(&cmdline);
    if argv.is_empty() || argv.len() > MAX_HEAVY_ARGV_TOKENS {
        return None;
    }
    if argv.iter().any(|token| token.len() > 32_768) {
        return None;
    }
    argv.truncate(MAX_HEAVY_ARGV_TOKENS);
    Some((argv, process_parent_pid(process)))
}

/// Heavy category for one owned child process: its own argv plus ancestors'
/// argv (nearest first) resolve through harness plumbing (console hosts,
/// the shell wrapper) to the program that actually consumed the resources,
/// via `eliot_core::resolve_heavy_category`. Anything unobservable fails
/// closed to the image-only category; console-host plumbing with no
/// meaningful relative yields None so no episode opens on it.
pub(crate) fn resolve_heavy_category(pid: u32) -> Option<CommandClass> {
    if pid == 0 {
        return None;
    }
    // SAFETY: read-only query rights; the wrapper closes the handle.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if process.is_null() {
        return None;
    }
    let process = QueryHandle(process);
    let image = process_image_path(process.0).unwrap_or_default();
    let image_category = eliot_core::classify_heavy_command(&image, &[]);
    if image_category == "unknown" {
        return None;
    }
    let Some(cmdline) = process_command_line(process.0) else {
        return Some(CommandClass {
            category: image_category,
            source: eliot_core::CATEGORY_SOURCE_IMAGE,
        });
    };
    let mut own = eliot_core::split_windows_command_line(&cmdline);
    if own.is_empty() || own.len() > MAX_HEAVY_ARGV_TOKENS {
        return Some(CommandClass {
            category: image_category,
            source: eliot_core::CATEGORY_SOURCE_IMAGE,
        });
    }
    own.truncate(MAX_HEAVY_ARGV_TOKENS);
    let mut ancestors: Vec<Vec<String>> = Vec::new();
    let mut seen: Vec<u32> = vec![pid];
    let mut cursor = process_parent_pid(process.0);
    while let Some(ppid) = cursor {
        if ancestors.len() >= HEAVY_ANCESTOR_DEPTH || seen.contains(&ppid) || ppid == 0 {
            break;
        }
        seen.push(ppid);
        // SAFETY: read-only query rights; the wrapper closes the handle.
        let parent = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, ppid) };
        if parent.is_null() {
            break;
        }
        let parent = QueryHandle(parent);
        match query_argv_and_parent(parent.0) {
            Some((argv, grandparent)) => {
                ancestors.push(argv);
                cursor = grandparent;
            }
            None => break,
        }
    }
    match eliot_core::resolve_heavy_category(&own, &ancestors) {
        Some(category) => Some(CommandClass {
            category,
            source: eliot_core::CATEGORY_SOURCE_CMDLINE,
        }),
        None => {
            let stem = image
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or(&image)
                .trim()
                .to_ascii_lowercase();
            if eliot_core::CONSOLE_HOST_PROGRAMS.contains(&stem.as_str()) {
                return None;
            }
            Some(CommandClass {
                category: image_category,
                source: eliot_core::CATEGORY_SOURCE_IMAGE,
            })
        }
    }
}

pub(crate) fn process_image_path(process: HANDLE) -> Option<String> {
    let mut size: u32 = 32_768;
    let mut name = vec![0u16; size as usize];
    // SAFETY: the buffer holds size UTF-16 units; the kernel writes at most
    // size units and reports the count back through size.
    if unsafe { QueryFullProcessImageNameW(process, 0, name.as_mut_ptr(), &mut size) } == 0 {
        return None;
    }
    String::from_utf16(&name[..size as usize]).ok()
}

fn process_command_line(process: HANDLE) -> Option<String> {
    const BUFFER_BYTES: usize = 65_536;
    let mut buffer = vec![0u8; BUFFER_BYTES];
    let mut returned: u32 = 0;
    // SAFETY: the buffer is caller-owned and sized; the kernel fills a
    // UNICODE_STRING header plus the string bytes inside it.
    let status = unsafe {
        NtQueryInformationProcess(
            process,
            PROCESS_COMMAND_LINE_INFORMATION,
            buffer.as_mut_ptr() as *mut c_void,
            BUFFER_BYTES as u32,
            &mut returned,
        )
    };
    if status != 0 {
        return None;
    }
    let ptr_size = std::mem::size_of::<usize>();
    let header = 4 + ptr_size;
    if (returned as usize) > buffer.len() || (returned as usize) < header + 2 {
        return None;
    }
    let length = u16::from_ne_bytes([buffer[0], buffer[1]]) as usize;
    if length == 0 || !length.is_multiple_of(2) || length > 32_760 {
        return None;
    }
    let mut addr = [0u8; 8];
    if ptr_size == 8 {
        addr.copy_from_slice(&buffer[8..16]);
    } else {
        addr[..4].copy_from_slice(&buffer[4..8]);
    }
    let str_ptr = usize::from_ne_bytes(addr) as *const u16;
    if str_ptr.is_null() {
        return None;
    }
    let base = buffer.as_ptr() as usize;
    let addr = str_ptr as usize;
    // The kernel returns the string inside the caller buffer; anything else
    // is not a command line.
    if addr < base || addr + length > base + buffer.len() {
        return None;
    }
    // SAFETY: bounds validated above; the kernel wrote UTF-16 units there.
    let units = unsafe { std::slice::from_raw_parts(str_ptr, length / 2) };
    String::from_utf16(units)
        .ok()
        .filter(|line| !line.is_empty())
}
struct QueryHandle(HANDLE);

// A query-only kernel handle has no thread-affine state. The observer serializes
// its operations and this wrapper only closes its own handle.
unsafe impl Send for QueryHandle {}

impl Drop for QueryHandle {
    fn drop(&mut self) {
        // SAFETY: this wrapper owns exactly this query/process handle.
        unsafe { CloseHandle(self.0) };
    }
}

pub(crate) struct ProcessObserver {
    query: JobQuery,
    family_empty_confirmed: Arc<AtomicBool>,
    root: ProcessIdentity,
    root_exit: Option<Option<i32>>,
    activity: ProcessActivitySnapshot,
}

impl ProcessObserver {
    pub(crate) fn runtime(root: ProcessIdentity, name: String) -> Self {
        // The detached Runtime runs outside its named Job. The Job accounts
        // for active and exited native processes without the Runtime's own I/O.
        Self {
            query: JobQuery::Runtime(name),
            family_empty_confirmed: Arc::new(AtomicBool::new(false)),
            root,
            root_exit: None,
            activity: ProcessActivitySnapshot::UNKNOWN,
        }
    }

    pub(crate) fn record_root_exit(&mut self, code: Option<i32>) {
        self.root_exit = Some(code);
    }

    pub(crate) fn snapshot(&mut self, owner: &str, now: i64) -> Result<ProcessSnapshot> {
        let (snapshot, activity) = self.query.query(|job| {
            let root = ProcessSample {
                record: ProcessRecord {
                    identity: self.root.clone(),
                    owner: owner.to_owned(),
                    role: "plugin".to_owned(),
                    state: ProcessState::Unknown,
                    exit_code: None,
                    updated_at: now,
                },
                cpu_time_ns: None,
                rss_bytes: None,
            };
            let root = self.refresh_with_job(job, &root, now);
            let (pids, mut complete) = match job {
                Some(job) => job_members(job)?,
                // The detached root's exit can be proved by exact process
                // readback even if its actor did not record the wait result.
                // The Job lookup already proved the name is absent.
                None => (
                    Vec::new(),
                    match self.query {
                        JobQuery::Runtime(_) => root.record.state == ProcessState::Exited,
                        JobQuery::Owned(_) => self.family_empty_confirmed.load(Ordering::Acquire),
                    },
                ),
            };
            let family_has_members = !pids.is_empty();
            let mut samples = vec![root];
            for pid in pids {
                if pid == self.root.pid {
                    continue;
                }
                if samples.len() >= MAX_PROCESS_SAMPLES {
                    complete = false;
                    break;
                }
                match read_job_process(job, pid, &self.root.host_boot_id, owner, "child", now) {
                    Ok((sample, true)) => samples.push(sample),
                    _ => complete = false,
                }
            }
            let activity = match job {
                Some(job) => query_job_activity(job).unwrap_or(ProcessActivitySnapshot {
                    family: if complete {
                        if family_has_members {
                            ProcessFamilyState::Live
                        } else {
                            ProcessFamilyState::Exited
                        }
                    } else {
                        ProcessFamilyState::Unknown
                    },
                    ..ProcessActivitySnapshot::UNKNOWN
                }),
                None if matches!(self.query, JobQuery::Runtime(_))
                    || self.family_empty_confirmed.load(Ordering::Acquire) =>
                {
                    ProcessActivitySnapshot {
                        family: ProcessFamilyState::Exited,
                        ..ProcessActivitySnapshot::UNKNOWN
                    }
                }
                None => ProcessActivitySnapshot::UNKNOWN,
            };
            Ok((ProcessSnapshot { samples, complete }, activity))
        })?;
        self.activity = activity;
        Ok(snapshot)
    }

    pub(crate) fn activity_snapshot(&self) -> ProcessActivitySnapshot {
        self.activity
    }

    pub(crate) fn register_pid(
        &self,
        pid: u32,
        role: &str,
        owner: &str,
        now: i64,
    ) -> Result<ProcessSample> {
        self.query.query(|job| {
            let job = job
                .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "owned Job has been released"))?;
            let (sample, contained) =
                read_job_process(Some(job), pid, &self.root.host_boot_id, owner, role, now)?;
            let runtime_root =
                matches!(self.query, JobQuery::Runtime(_)) && sample.record.identity == self.root;
            if !(contained || runtime_root) || sample.record.state != ProcessState::Running {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "registered process is not running in the owned Job",
                ));
            }
            if (role == "plugin") != (sample.record.identity == self.root) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "only the owned root has the plugin role",
                ));
            }
            Ok(sample)
        })
    }

    pub(crate) fn refresh(&self, old: &ProcessSample, now: i64) -> ProcessSample {
        self.query
            .query(|job| Ok(self.refresh_with_job(job, old, now)))
            .unwrap_or_else(|_| unknown_sample(old, now))
    }

    fn refresh_with_job(
        &self,
        job: Option<HANDLE>,
        old: &ProcessSample,
        now: i64,
    ) -> ProcessSample {
        if old.record.identity == self.root
            && let Some(code) = self.root_exit
        {
            let mut sample = exited_sample(old, now);
            sample.record.exit_code = code;
            return sample;
        }
        match read_job_process(
            job,
            old.record.identity.pid,
            &old.record.identity.host_boot_id,
            &old.record.owner,
            &old.record.role,
            now,
        ) {
            Ok((sample, _)) if sample.record.identity != old.record.identity => {
                exited_sample(old, now)
            }
            Ok((sample, true)) => sample,
            Ok((sample, false))
                if matches!(self.query, JobQuery::Runtime(_))
                    && sample.record.identity == self.root =>
            {
                sample
            }
            Ok((sample, false)) if sample.record.state == ProcessState::Exited => sample,
            Err(error) if error.code == ErrorCode::ProcessGone => exited_sample(old, now),
            _ => unknown_sample(old, now),
        }
    }
}

fn query_job_activity(job: HANDLE) -> Result<ProcessActivitySnapshot> {
    let mut accounting = JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION::default();
    // SAFETY: `job` is an owned query handle and accounting matches the API class.
    let result = unsafe {
        QueryInformationJobObject(
            job,
            JobObjectBasicAndIoAccountingInformation,
            (&mut accounting as *mut JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION).cast(),
            size_of::<JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION>() as u32,
            null_mut(),
        )
    };
    if result == 0 {
        return Err(io_error(
            "query process-family activity",
            std::io::Error::last_os_error(),
        ));
    }
    let cpu_100ns = accounting
        .BasicInfo
        .TotalUserTime
        .checked_add(accounting.BasicInfo.TotalKernelTime)
        .and_then(|time| u64::try_from(time).ok());
    let cpu_time_ns = cpu_100ns.and_then(|time| time.checked_mul(100));
    let family = if accounting.BasicInfo.ActiveProcesses == 0 {
        ProcessFamilyState::Exited
    } else {
        ProcessFamilyState::Live
    };
    let Some(cpu_time_ns) = cpu_time_ns else {
        return Ok(ProcessActivitySnapshot {
            family,
            ..ProcessActivitySnapshot::UNKNOWN
        });
    };
    Ok(ProcessActivitySnapshot {
        family,
        complete: true,
        cpu_time_ns: Some(cpu_time_ns),
        read_bytes: Some(accounting.IoInfo.ReadTransferCount),
        written_bytes: Some(accounting.IoInfo.WriteTransferCount),
    })
}

fn job_members(job: HANDLE) -> Result<(Vec<u32>, bool)> {
    let header = std::mem::offset_of!(JOBOBJECT_BASIC_PROCESS_ID_LIST, ProcessIdList);
    let bytes = header + MAX_PROCESS_SAMPLES * std::mem::size_of::<usize>();
    let mut storage = vec![0usize; bytes.div_ceil(std::mem::size_of::<usize>())];
    // SAFETY: storage is pointer-aligned and sized for the complete bounded list.
    let ok = unsafe {
        QueryInformationJobObject(
            job,
            JobObjectBasicProcessIdList,
            storage.as_mut_ptr().cast(),
            bytes as u32,
            null_mut(),
        )
    };
    if ok == 0 && std::io::Error::last_os_error().raw_os_error() != Some(ERROR_MORE_DATA as i32) {
        return Err(io_error(
            "enumerate owned Job processes",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: even a truncated list has its two DWORD counts in the initialized buffer.
    let info = unsafe { &*storage.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
    let count = info.NumberOfProcessIdsInList as usize;
    if count > MAX_PROCESS_SAMPLES {
        return Err(Error::new(
            ErrorCode::ProcessObservation,
            "Job process list exceeded its buffer",
        ));
    }
    // SAFETY: header is the API layout's pointer-array offset and count was bounded above.
    let ids = unsafe {
        slice::from_raw_parts(
            storage.as_ptr().cast::<u8>().add(header).cast::<usize>(),
            count,
        )
    };
    let pids = ids
        .iter()
        .map(|pid| u32::try_from(*pid))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "Job returned an invalid process id",
            )
        })?;
    Ok((
        pids,
        ok != 0 && count == info.NumberOfAssignedProcesses as usize,
    ))
}

fn read_job_process(
    job: Option<HANDLE>,
    pid: u32,
    boot_id: &str,
    owner: &str,
    role: &str,
    now: i64,
) -> Result<(ProcessSample, bool)> {
    let (process, creation, kernel, user) = open_observed_process(pid)?;
    let mut contained = 0;
    if let Some(job) = job {
        // SAFETY: compare against this exact private Job, never NULL/any-job membership.
        if unsafe { IsProcessInJob(process.raw(), job, &mut contained) } == 0 {
            return Err(io_error(
                "verify owned Job membership",
                std::io::Error::last_os_error(),
            ));
        }
    }
    let state = observed_process_state(&process)?;
    let mut exit_code = 0;
    // SAFETY: read an exit code only after the process object was signalled.
    let exit_code = if state == ProcessState::Exited
        && unsafe { GetExitCodeProcess(process.raw(), &mut exit_code) } != 0
    {
        Some(exit_code as i32)
    } else {
        None
    };
    let mut memory = PROCESS_MEMORY_COUNTERS {
        cb: std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
        ..Default::default()
    };
    // SAFETY: memory has the exact API size. A denied/unavailable RSS remains None.
    let rss_bytes = if state == ProcessState::Running
        && unsafe {
            GetProcessMemoryInfo(
                process.raw(),
                &mut memory,
                std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
            )
        } != 0
    {
        u64::try_from(memory.WorkingSetSize).ok()
    } else {
        None
    };
    let cpu_time_ns = filetime_ticks(kernel)
        .checked_add(filetime_ticks(user))
        .and_then(|ticks| ticks.checked_mul(100));
    Ok((
        ProcessSample {
            record: ProcessRecord {
                identity: ProcessIdentity {
                    host_boot_id: boot_id.to_owned(),
                    pid,
                    start_time: filetime_ticks(creation),
                },
                owner: owner.to_owned(),
                role: role.to_owned(),
                state,
                exit_code,
                updated_at: now,
            },
            cpu_time_ns,
            rss_bytes,
        },
        contained != 0,
    ))
}

fn set_current_user_acl(path: &Path, directory: bool) -> Result<()> {
    let sid = current_user_sid_string()?;
    let sddl = if directory {
        format!("D:P(A;OICI;FA;;;{sid})")
    } else {
        format!("D:P(A;;FA;;;{sid})")
    };
    let handle = open_security_handle(path, READ_CONTROL | WRITE_DAC, directory)?;
    write_protected_dacl(path, &handle, &sddl, directory)
}

fn write_protected_dacl(
    path: &Path,
    handle: &SecurityHandle,
    sddl: &str,
    directory: bool,
) -> Result<()> {
    let sddl_wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
    let mut descriptor: *mut c_void = null_mut();
    // SAFETY: sddl_wide is NUL-terminated and descriptor is writable.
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
            "build current-user ACL",
            std::io::Error::last_os_error(),
        ));
    }

    let descriptor = unsafe { LocalSecurityDescriptor::from_raw(descriptor) };
    let mut present = 0;
    let mut defaulted = 0;
    let mut dacl = null_mut();
    // SAFETY: descriptor is valid and output pointers are writable.
    let dacl_ok = unsafe {
        GetSecurityDescriptorDacl(descriptor.raw(), &mut present, &mut dacl, &mut defaulted)
    } != 0
        && present != 0
        && !dacl.is_null();
    if !dacl_ok {
        return Err(Error::new(
            ErrorCode::PlatformAcl,
            format!(
                "Windows did not produce a private data DACL for {}",
                eliot_core::display_path(&path.to_string_lossy())
            ),
        ));
    }

    // SAFETY: the handle and the descriptor backing the DACL stay live.
    let status = unsafe {
        SetSecurityInfo(
            handle.raw(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            dacl,
            null(),
        )
    };
    if status != 0 {
        let error = io_error(
            &format!(
                "apply current-user ACL to {}",
                eliot_core::display_path(&path.to_string_lossy())
            ),
            std::io::Error::from_raw_os_error(status as i32),
        );
        if directory && status == ERROR_ACCESS_DENIED {
            Err(error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION))
        } else {
            Err(error)
        }
    } else {
        Ok(())
    }
}

fn current_user_pipe_descriptor() -> Result<*mut c_void> {
    let sid = current_user_sid_string()?;
    let sddl = format!("D:P(A;;GA;;;{sid})");
    let sddl_wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
    let mut descriptor = null_mut();
    // SAFETY: sddl_wide is NUL-terminated and descriptor is writable.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_wide.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        Err(io_error(
            "build named-pipe ACL",
            std::io::Error::last_os_error(),
        ))
    } else {
        Ok(descriptor)
    }
}

pub(crate) fn disk_volume_serial(path: &Path) -> std::io::Result<u64> {
    let directory = fs::OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the File owns a live handle and info is writable for the call.
    if unsafe { GetFileInformationByHandle(directory.as_raw_handle(), &mut info) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 {
        return Err(std::io::ErrorKind::NotADirectory.into());
    }
    Ok(u64::from(info.dwVolumeSerialNumber))
}

pub(crate) fn file_has_single_link(path: &Path) -> bool {
    let Ok(file) = fs::File::open(path) else {
        return false;
    };
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the File owns a live handle and info is writable for the call.
    let queried = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) };
    queried != 0 && info.nNumberOfLinks == 1
}

pub(crate) fn disk_space(path: &Path) -> Result<(u64, u64)> {
    let path = wide_path(path);
    let mut available = 0;
    let mut total = 0;
    // SAFETY: the path is NUL-terminated and both requested outputs are writable.
    if unsafe { GetDiskFreeSpaceExW(path.as_ptr(), &mut available, &mut total, null_mut()) } == 0 {
        return Err(io_error(
            "query available disk space",
            std::io::Error::last_os_error(),
        ));
    }
    Ok((available, total))
}

#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtResumeProcess(process_handle: HANDLE) -> i32;
}
/// `ExecutionRequired` keeps the process running on Modern Standby hosts and
/// acts as `SystemRequired` on S3 hosts, so both are held together.
const POWER_REQUESTS: [windows_sys::Win32::System::Power::POWER_REQUEST_TYPE; 2] = [
    windows_sys::Win32::System::Power::PowerRequestSystemRequired,
    windows_sys::Win32::System::Power::PowerRequestExecutionRequired,
];

/// One power request object and the requests it actually set. Dropping it
/// clears exactly those requests, then closes the object.
struct PowerRequest {
    handle: OwnedHandle,
    set: [bool; 2],
}

impl PowerRequest {
    /// Create a fresh object holding both requests. A partial failure drops
    /// the object, which releases whatever it did set.
    fn assert() -> Result<Self> {
        use windows_sys::Win32::System::Threading::{
            POWER_REQUEST_CONTEXT_SIMPLE_STRING, REASON_CONTEXT, REASON_CONTEXT_0,
        };
        let mut text: Vec<u16> = OsStr::new("Eliot Swarm: an Agent turn is running")
            .encode_wide()
            .chain(Some(0))
            .collect();
        let context = REASON_CONTEXT {
            Version: windows_sys::Win32::System::SystemServices::POWER_REQUEST_CONTEXT_VERSION,
            Flags: POWER_REQUEST_CONTEXT_SIMPLE_STRING,
            Reason: REASON_CONTEXT_0 {
                SimpleReasonString: text.as_mut_ptr(),
            },
        };
        // SAFETY: the context and its NUL-terminated reason outlive the call.
        let handle = unsafe { windows_sys::Win32::System::Power::PowerCreateRequest(&context) };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return Err(io_error(
                "create the system power request",
                std::io::Error::last_os_error(),
            ));
        }
        let mut request = Self {
            // SAFETY: PowerCreateRequest returned a new handle that only this object owns.
            handle: unsafe { OwnedHandle::from_raw_handle(handle) },
            set: [false; 2],
        };
        let raw = request.handle.as_raw_handle();
        for (index, kind) in POWER_REQUESTS.into_iter().enumerate() {
            // SAFETY: `raw` is the live power request handle owned by `request`.
            if unsafe { windows_sys::Win32::System::Power::PowerSetRequest(raw, kind) } == 0 {
                return Err(io_error(
                    "set the system power request",
                    std::io::Error::last_os_error(),
                ));
            }
            request.set[index] = true;
        }
        Ok(request)
    }
}

impl Drop for PowerRequest {
    fn drop(&mut self) {
        let raw = self.handle.as_raw_handle();
        for (index, kind) in POWER_REQUESTS.into_iter().enumerate() {
            if self.set[index] {
                // SAFETY: `raw` is still open; it closes when `handle` drops after this.
                unsafe { windows_sys::Win32::System::Power::PowerClearRequest(raw, kind) };
            }
        }
    }
}

/// The daemon's hold against idle sleep while a turn runs. `asserts` counts
/// turn-start assertions so a poll that read an idle Store before a turn
/// started does not release that turn's request.
struct TurnPower {
    current: Option<PowerRequest>,
    asserts: u64,
}

static TURN_POWER: Mutex<TurnPower> = Mutex::new(TurnPower {
    current: None,
    asserts: 0,
});

/// Replace the held object with a freshly asserted one. Windows cancels
/// requests on a user-initiated sleep, so every assertion makes new requests
/// instead of trusting a cached state; the previous object is released only
/// after the new one holds.
fn reassert_turn_power(power: &mut TurnPower) -> Result<()> {
    power.current = Some(PowerRequest::assert()?);
    Ok(())
}

/// Hold the host awake as a turn starts, before the next poll.
pub(crate) fn assert_turn_power() -> Result<()> {
    let mut power = TURN_POWER.lock_recover();
    power.asserts = power.asserts.wrapping_add(1);
    reassert_turn_power(&mut power)
}

/// The assertion count to pass back to [`refresh_turn_power`].
pub(crate) fn turn_power_asserts() -> u64 {
    TURN_POWER.lock_recover().asserts
}

/// Re-assert while work is in flight; release when the Store read idle and no
/// turn started since `seen` was taken.
pub(crate) fn refresh_turn_power(active: bool, seen: u64) -> Result<()> {
    let mut power = TURN_POWER.lock_recover();
    if active {
        return reassert_turn_power(&mut power);
    }
    if power.asserts == seen {
        power.current = None;
    }
    Ok(())
}


/// A scheduled child may delegate watchdog restart only to its live, exact
/// launch owner. The inherited identity alone is not sufficient.
pub(crate) fn scheduled_supervisor_owns(root: &Path) -> bool {
    let Some(identity) = std::env::var_os("ELIOT_WINDOWS_SCHEDULED_SUPERVISOR") else {
        return false;
    };
    verify_scheduled_supervisor(root, &identity).is_some()
}

fn verify_scheduled_supervisor(root: &Path, identity: &std::ffi::OsStr) -> Option<()> {
    use eliot_client::platform::windows::{filetime_ticks, observed_process_state, open_observed_process};

    let (pid, birth) = identity.to_str()?.split_once(':')?;
    let pid: u32 = pid.parse().ok()?;
    let birth: u64 = birth.parse().ok()?;
    // SAFETY: GetCurrentProcess returns a valid pseudo-handle for this process.
    let current = unsafe { GetCurrentProcess() };
    if process_parent_pid(current)? != pid {
        return None;
    }
    let (parent, created, _, _) = open_observed_process(pid).ok()?;
    if filetime_ticks(created) != birth {
        return None;
    }
    let parent_image = process_image_path(parent.raw())?;
    let child_image = process_image_path(current)?;
    let (argv, _) = query_argv_and_parent(parent.raw())?;
    if std::fs::canonicalize(parent_image).ok()? != std::fs::canonicalize(child_image).ok()?
        || !scheduled_supervisor_matches_root(&argv, root)
        || observed_process_state(&parent).ok()? != eliot_core::ProcessState::Running
    {
        return None;
    }
    Some(())
}

fn scheduled_supervisor_matches_root(argv: &[String], root: &Path) -> bool {
    let [_, data_dir, parent_root, daemon, action] = argv else { return false };
    data_dir == "--data-dir" && daemon == "daemon" && action == "run-scheduled-daemon"
        && std::fs::canonicalize(parent_root).ok().as_deref() == Some(root)
}

#[cfg(test)]
#[test]
fn scheduled_watchdog_owner_rejects_wrong_action_root_and_identity() {
    let root = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let words = |data: &Path, action: &str| {
        ["swarm.exe".into(), "--data-dir".into(), data.to_string_lossy().into_owned(),
         "daemon".into(), action.into()]
    };
    assert!(scheduled_supervisor_matches_root(&words(&root, "run-scheduled-daemon"), &root));
    assert!(!scheduled_supervisor_matches_root(&words(&root, "--foreground"), &root));
    assert!(!scheduled_supervisor_matches_root(&words(&root, "run-scheduled-daemon"), &root.join("different-root")));
    assert!(verify_scheduled_supervisor(&root, std::ffi::OsStr::new("bad-marker")).is_none());
    let self_marker = format!("{}:1", std::process::id());
    assert!(verify_scheduled_supervisor(&root, std::ffi::OsStr::new(&self_marker)).is_none());
}

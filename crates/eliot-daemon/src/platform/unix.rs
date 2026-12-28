#![allow(
    unsafe_code,
    reason = "Unix process custody requires process-group and signal FFI."
)]

use super::io_error;
use super::process_observation::unknown_sample;
#[cfg(target_os = "linux")]
use super::process_observation::{
    CommandClass, MAX_PROCESS_SAMPLES, SweepEntry, exited_sample, select_sweep_members,
};
#[cfg(target_os = "linux")]
use eliot_client::platform::unix::effective_uid;
use eliot_client::platform::unix::{
    check_path_components, require_current_owner, validate_private_root,
};
use eliot_core::ErrorCode;
#[cfg(target_os = "linux")]
pub(crate) mod runtime;
#[cfg(target_os = "linux")]
pub(crate) mod supervisor;
use eliot_core::{Error, ProcessSample, ProcessSnapshot, Result};
#[cfg(target_os = "linux")]
use eliot_core::{ProcessIdentity, ProcessRecord, ProcessState};
use eliot_plugin::process_activity::ProcessActivitySnapshot;
#[cfg(target_os = "linux")]
use eliot_plugin::process_activity::ProcessFamilyState;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

#[cfg(target_os = "linux")]
use eliot_client::platform::linux_process::{
    LinuxProcessStat, parse_linux_process_stat_bytes, read_linux_process_stat,
};

/// Whether the current account may create an entry in `dir`
/// (`access(W_OK | X_OK)`), without creating anything.
pub(crate) fn can_create_in(dir: &Path) -> bool {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let Ok(native) = CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: native is a NUL-terminated C string valid for this call.
    unsafe { libc::access(native.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

pub(crate) fn disk_space(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Store directory contains NUL"))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is NUL-terminated and the statvfs buffer is writable.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(io_error(
            "query available disk space",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: statvfs returned success and initialized the structure.
    let stats = unsafe { stats.assume_init() };
    let block_size = if stats.f_frsize == 0 {
        stats.f_bsize
    } else {
        stats.f_frsize
    };
    let bytes = u128::from(stats.f_bavail) * u128::from(block_size);
    let available = u64::try_from(bytes).unwrap_or(u64::MAX);
    let total =
        u64::try_from(u128::from(stats.f_blocks) * u128::from(block_size)).unwrap_or(u64::MAX);
    Ok((available, total))
}

pub(crate) fn ensure_private_root(path: &Path) -> Result<()> {
    check_path_components(path)?;
    match fs::symlink_metadata(path) {
        Ok(_) => validate_private_root(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut builder = fs::DirBuilder::new();
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700).recursive(true);
            match builder.create(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(io_error("create private data directory", error)),
            }
            check_path_components(path)?;
            validate_private_root(path)
        }
        Err(error) => Err(io_error("inspect data directory", error)),
    }
}

pub(crate) fn ensure_private_file(path: &Path) -> Result<()> {
    let metadata =
        fs::symlink_metadata(path).map_err(|error| io_error("inspect private file", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            "private data files must be regular files, not symlinks or devices",
        ));
    }
    require_current_owner(&metadata, "private data file")?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
        .map_err(|error| io_error("restrict private file", error))
}

#[expect(
    clippy::disallowed_types,
    reason = "This Unix helper adds the leaf-process fence to the prepared Git command."
)]
pub(crate) fn prepare_leaf_command(
    mut command: tokio::process::Command,
) -> Result<tokio::process::Command> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        verify_unprivileged_leaf().map_err(|_| {
            Error::new(
                ErrorCode::GitLeafFenceUnavailable,
                "leaf execution requires verified unprivileged nonroot Linux credentials",
            )
        })?;
        // SAFETY: this callback captures nothing and only uses stack storage
        // and direct credential/limit syscalls. No allocation, locks, or I/O.
        unsafe {
            command.as_std_mut().pre_exec(|| {
                verify_unprivileged_leaf()?;
                // Prevent setuid/file capabilities from restoring privileges on exec.
                if libc::prctl(
                    libc::PR_SET_NO_NEW_PRIVS,
                    1 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                ) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                let limit = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::setrlimit(libc::RLIMIT_NPROC, &limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let mut actual = libc::rlimit {
                    rlim_cur: libc::RLIM_INFINITY,
                    rlim_max: libc::RLIM_INFINITY,
                };
                if libc::getrlimit(libc::RLIMIT_NPROC, &mut actual) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if actual.rlim_cur != 0 || actual.rlim_max != 0 {
                    return Err(std::io::Error::from_raw_os_error(libc::EPERM));
                }
                Ok(())
            });
        }
        Ok(command)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = &mut command;
        Err(Error::new(
            ErrorCode::GitLeafFenceUnavailable,
            "leaf process restrictions are not verified on this Unix platform",
        ))
    }
}

#[cfg(target_os = "linux")]
fn verify_unprivileged_leaf() -> std::io::Result<()> {
    let (mut real, mut effective, mut saved) = (0, 0, 0);
    // SAFETY: all three outputs point to writable uid_t-sized local values.
    if unsafe { libc::getresuid(&mut real, &mut effective, &mut saved) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    if real == 0 || effective == 0 || saved == 0 || real != effective || real != saved {
        return Err(std::io::Error::from_raw_os_error(libc::EPERM));
    }
    // Linux capget v3 uses two 32-bit capability words. Query the calling
    // thread again after fork: capabilities are thread-local, not daemon-global.
    #[repr(C)]
    struct Header {
        version: u32,
        pid: i32,
    }
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Capabilities {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    let mut header = Header {
        version: 0x2008_0522,
        pid: 0,
    };
    let mut caps = [Capabilities::default(); 2];
    // SAFETY: the v3 header and two correctly sized output words remain live.
    if unsafe {
        libc::syscall(
            libc::SYS_capget,
            &mut header as *mut Header,
            caps.as_mut_ptr(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // CAP_SYS_ADMIN and CAP_SYS_RESOURCE bypass RLIMIT_NPROC. Reject every
    // capability-bearing context, including privileges that could change UID.
    if caps
        .iter()
        .any(|caps| caps.effective != 0 || caps.permitted != 0 || caps.inheritable != 0)
    {
        return Err(std::io::Error::from_raw_os_error(libc::EPERM));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn host_boot_id() -> Result<String> {
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map_err(|error| io_error("read host boot identity", error))?;
    let boot_id = boot_id.trim();
    if boot_id.is_empty() || boot_id.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "Linux host boot identity is malformed",
        ));
    }
    Ok(boot_id.to_owned())
}

/// Pin a current birth if possible, even when the inventory is incomplete.
#[cfg(target_os = "linux")]
pub(crate) async fn wait_restart_exit(
    generation: &eliot_store::RetainedGeneration,
    missing: &str,
) -> Result<bool> {
    use eliot_client::platform::linux_process::recorded_process_alive;
    let boot = host_boot_id()?;
    for record in generation.processes.iter().rev() {
        let id = &record.identity;
        if missing == "unix_group_live" {
            if record.role != "plugin" || id.host_boot_id != boot {
                continue;
            }
            let group = ProcessGroupIdentity {
                pid: id.pid,
                pgid: id.pid as i32,
                start_ticks: id.start_time,
            };
            group.wait_empty(true).await?;
            return recorded_process_group_empty(id.pid);
        }
        let alive = || {
            if runtime::is_retained_runtime(id) {
                runtime::recorded_member_alive(id)
            } else {
                Ok(id.host_boot_id == boot && recorded_process_alive(id.pid, id.start_time)?)
            }
        };
        if !record.exited && alive()? {
            wait_member_exit(id.pid, alive).await?;
            return Ok(true);
        }
    }
    // Only a previously live process disappearing is exit evidence.
    Ok(missing == "unix_process_live")
}

#[cfg(target_os = "linux")]
async fn wait_member_exit(pid: u32, current: impl FnOnce() -> Result<bool>) -> Result<()> {
    let fd = match runtime::process_fd(pid) {
        Ok(fd) => fd,
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => return Ok(()),
        Err(error) => return Err(io_error("pin process", error)),
    };
    if current()? {
        // SAFETY: pidfd_open returned a fresh owned descriptor with no other
        // owner; it stays valid until the AsyncFd below is dropped.
        let fd = unsafe { tokio::io::unix::AsyncFd::register(fd) }
            .map_err(|error| io_error("register process exit", error.into_parts().1))?;
        let _ready = fd
            .readable()
            .await
            .map_err(|error| io_error("wait for process exit", error))?;
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn host_boot_id() -> Result<String> {
    // Other Unix targets lack a shared boot UUID API. Keep the approximation
    // visibly qualified instead of presenting it as an exact kernel boot ID.
    let mut uptime = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: uptime points to writable storage for one timespec.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, uptime.as_mut_ptr()) } != 0 {
        return Err(io_error(
            "read monotonic clock",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: clock_gettime initialized uptime on success.
    let uptime = unsafe { uptime.assume_init() };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| Error::new(ErrorCode::ProcessIdentity, error.to_string()))?
        .as_secs();
    Ok(format!(
        "unix-boot-estimate:{}",
        now.saturating_sub(uptime.tv_sec as u64)
    ))
}

#[cfg(target_os = "linux")]
pub(crate) fn current_process_birth() -> Result<String> {
    let stat = fs::read_to_string("/proc/self/stat")
        .map_err(|error| io_error("read process birth identity", error))?;
    let close = stat.rfind(')').ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "Linux process stat record is malformed",
        )
    })?;
    // The comm field may contain spaces and parentheses. Fields after its final
    // ')' begin with field 3; starttime is field 22 (index 19 in this suffix).
    let start_ticks = stat[close + 1..]
        .split_whitespace()
        .nth(19)
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "Linux process start time is invalid",
            )
        })?;
    Ok(format!("linux-start-ticks:{start_ticks}"))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn current_process_birth() -> Result<String> {
    Err(Error::new(
        ErrorCode::ProcessIdentityUnsupported,
        "exact Unix process birth identity is currently implemented on Linux",
    ))
}

/// Exact birth and group of a retained child. Normally the child leads its
/// group; inside a detached check the worker leads it through result sealing.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ProcessGroupIdentity {
    #[cfg(target_os = "linux")]
    pub(super) pid: u32,
    #[cfg(target_os = "linux")]
    pgid: i32,
    #[cfg(target_os = "linux")]
    pub(super) start_ticks: u64,
}

#[cfg(target_os = "linux")]
impl ProcessGroupIdentity {
    pub(crate) fn identity(&self) -> Result<ProcessIdentity> {
        Ok(ProcessIdentity {
            host_boot_id: host_boot_id()?,
            pid: self.pid,
            start_time: self.start_ticks,
        })
    }

    /// Keep the direct leader unreaped. A pidfd is only a wake source:
    /// after each exit, check the captured group again for surviving forks.
    pub(super) async fn wait_empty(&self, detached: bool) -> Result<()> {
        loop {
            if !detached {
                validate_process_group_leader(self)?;
            }
            let Some((pid, birth)) = self.live_member()? else {
                return Ok(());
            };
            wait_member_exit(pid, || {
                Ok(read_linux_process_identity(pid)
                    .is_ok_and(|member| member == (self.pgid, birth)))
            })
            .await?;
        }
    }

    pub(crate) fn contains(&self, peer: &InspectedLocalPeer) -> Result<bool> {
        if peer
            .lineage
            .iter()
            .any(|(pid, stat)| *pid == self.pid && stat.start_ticks == self.start_ticks)
        {
            return Ok(true);
        }
        if peer.lineage.iter().any(|(_, stat)| stat.pgid == self.pgid) {
            return process_group_leader_matches(self);
        }
        Ok(false)
    }
}

#[cfg(target_os = "linux")]
pub(crate) struct LocalPeer {
    pid: u32,
    proc_dir: fs::File,
}

#[cfg(target_os = "linux")]
pub(crate) struct InspectedLocalPeer {
    peer: LocalPeer,
    lineage: Vec<(u32, LinuxProcessStat)>,
}

#[cfg(target_os = "linux")]
impl LocalPeer {
    pub(crate) fn process_id(&self) -> u32 {
        self.pid
    }

    pub(crate) fn image_path(&self) -> Option<String> {
        use std::os::fd::AsRawFd;

        fs::read_link(format!("/proc/self/fd/{}/exe", self.proc_dir.as_raw_fd()))
            .ok()
            .map(|path| path.to_string_lossy().into_owned())
    }

    pub(crate) fn capture(stream: &tokio::net::UnixStream) -> Option<Self> {
        let credentials = stream.peer_cred().ok()?;
        let pid = u32::try_from(credentials.pid()?)
            .ok()
            .filter(|pid| *pid != 0)?;
        if credentials.uid() != effective_uid() {
            return None;
        }
        // Keep the proc directory open so later reads stay bound to this
        // process rather than reopening a numeric PID that may be reused.
        let proc_dir = fs::File::open(format!("/proc/{pid}")).ok()?;
        Some(Self { pid, proc_dir })
    }

    fn stat(&self) -> Result<LinuxProcessStat> {
        use std::os::fd::AsRawFd;

        let path = format!("/proc/self/fd/{}/stat", self.proc_dir.as_raw_fd());
        let stat = fs::read(path)
            .and_then(|bytes| parse_linux_process_stat_bytes(self.pid, &bytes))
            .map_err(|error| io_error("read Unix socket client identity", error))?;
        if stat.state != ProcessState::Running {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Unix socket client is no longer live",
            ));
        }
        Ok(stat)
    }

    pub(crate) fn inspect(self, owned_agents: bool) -> Result<InspectedLocalPeer> {
        let mut lineage = vec![(self.pid, self.stat()?)];
        if owned_agents {
            loop {
                let (pid, stat) = lineage[lineage.len() - 1];
                if stat.parent == 0 {
                    break;
                }
                if stat.parent == pid || lineage.len() >= 256 {
                    return Err(Error::new(
                        ErrorCode::ProcessIdentity,
                        "Unix socket client ancestry is incomplete",
                    ));
                }
                let parent = read_linux_process_stat(stat.parent)
                    .map_err(|error| io_error("read Unix socket client ancestry", error))?;
                if parent.start_ticks > stat.start_ticks {
                    return Err(Error::new(
                        ErrorCode::ProcessIdentity,
                        "Unix socket client ancestry changed",
                    ));
                }
                lineage.push((stat.parent, parent));
            }
        }
        Ok(InspectedLocalPeer {
            peer: self,
            lineage,
        })
    }
}

#[cfg(target_os = "linux")]
impl InspectedLocalPeer {
    pub(crate) fn into_peer(self) -> LocalPeer {
        self.peer
    }

    pub(crate) fn verify(&self) -> Result<()> {
        for (index, (pid, expected)) in self.lineage.iter().enumerate() {
            let current = if index == 0 {
                self.peer.stat()?
            } else {
                read_linux_process_stat(*pid)
                    .map_err(|error| io_error("verify Unix socket client ancestry", error))?
            };
            if (current.start_ticks, current.parent, current.pgid)
                != (expected.start_ticks, expected.parent, expected.pgid)
            {
                return Err(Error::new(
                    ErrorCode::ProcessIdentity,
                    "Unix socket client ancestry changed",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
const MAX_PROC_SCAN_ENTRIES: usize = 65_536;

/// One bounded host-process enumeration shared by a monitoring sweep.
#[cfg(target_os = "linux")]
pub(crate) struct LinuxProcessSweep {
    pub(crate) entries: Vec<SweepEntry>,
    pub(crate) complete: bool,
}

/// Enumerate host processes once per sweep. `/proc` is host-wide: the scan
/// cap applies to this single enumeration, never per owner. A failed scan is
/// an error (unavailable); truncation or stat errors are incomplete coverage,
/// and an omitted process is not proof of exit.
#[cfg(target_os = "linux")]
pub(crate) fn enumerate_process_sweep() -> Result<LinuxProcessSweep> {
    let mut sweep = LinuxProcessSweep {
        entries: Vec::new(),
        complete: true,
    };
    let entries =
        fs::read_dir("/proc").map_err(|error| io_error("enumerate host processes", error))?;
    // /proc is host-wide: scanned directory entries are bounded once per
    // sweep. This never limits spawning or signals a process.
    for (index, entry) in entries.enumerate() {
        if index >= MAX_PROC_SCAN_ENTRIES {
            sweep.complete = false;
            break;
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => {
                sweep.complete = false;
                continue;
            }
        };
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        // The worker's own sampling I/O is not progress of its command.
        if worker_group() != 0 && pid == std::process::id() {
            continue;
        }
        match read_linux_process_stat(pid) {
            Ok(stat) => sweep.entries.push((pid, stat)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => sweep.complete = false,
        }
    }
    Ok(sweep)
}

#[cfg(target_os = "linux")]
pub(crate) fn capture_process_group_identity(pid: u32) -> Result<ProcessGroupIdentity> {
    capture_child_identity(pid, 0)
}

// Like the Windows Job, this binding belongs only to the standalone worker.
// Even its checkout verification commands must stay in the recorded family.
#[cfg(target_os = "linux")]
static WORKER_GROUP: std::sync::OnceLock<i32> = std::sync::OnceLock::new();

#[cfg(target_os = "linux")]
pub(crate) fn retain_worker_group() -> Result<impl Drop> {
    struct WorkerGroup(ProcessGroupIdentity);
    impl Drop for WorkerGroup {
        fn drop(&mut self) {
            // Never abandon a live family on an inconclusive command drain
            // or unwind. This process still pins the recorded group leader.
            if !matches!(self.0.live_member(), Ok(None)) {
                let _ = terminate_process_group(&self.0);
            }
        }
    }
    let group = capture_process_group_identity(std::process::id())?;
    WORKER_GROUP.set(group.pgid).map_err(|_| {
        Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "Worker group already bound",
        )
    })?;
    Ok(WorkerGroup(group))
}

#[cfg(target_os = "linux")]
pub(super) fn worker_group() -> i32 {
    WORKER_GROUP.get().copied().unwrap_or(0)
}

#[cfg(target_os = "linux")]
pub(super) fn capture_child_identity(pid: u32, group: i32) -> Result<ProcessGroupIdentity> {
    let (pgid, start_ticks) = read_linux_process_identity(pid)
        .map_err(|error| unknown_process_identity("cannot read spawned process identity", error))?;
    let child_pid = i32::try_from(pid).map_err(|_| {
        Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "spawned process ID cannot be represented as a process group",
        )
    })?;
    let expected_pgid = if group == 0 { child_pid } else { group };
    if expected_pgid <= 1 || pgid != expected_pgid {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "spawned process is outside its requested process group",
        ));
    }
    Ok(ProcessGroupIdentity {
        pid,
        pgid,
        start_ticks,
    })
}

/// Terminate a recorded task process family only when the retained PID is
/// still the exact leader of its birth-checked process group. This constructor
/// deliberately remains inside `unix` so callers cannot invent a PGID from a
/// bare PID and accidentally signal a reused group.
#[cfg(target_os = "linux")]
pub(crate) fn terminate_recorded_task_group(pid: u32, start_ticks: u64) -> Result<()> {
    let current = capture_process_group_identity(pid)?;
    if current.start_ticks != start_ticks {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task plugin PID birth changed; no process group was signalled",
        ));
    }
    terminate_process_group(&current)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn capture_child_identity(_pid: u32, _group: i32) -> Result<ProcessGroupIdentity> {
    Err(Error::new(
        ErrorCode::ProcessIdentityUnsupported,
        "exact process-group leader identity is currently implemented on Linux",
    ))
}

pub(crate) fn terminate_process_group(identity: &ProcessGroupIdentity) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        validate_process_group_leader(identity)?;

        if identity.pgid == worker_group() && identity.pid != std::process::id() {
            // The worker must survive local cleanup to seal the outcome.
            // Signal only pinned members, never the worker itself. The normal
            // pre/post-reap scans still decide whether the family drained.
            for (pid, stat) in enumerate_process_sweep()?.entries {
                if stat.pgid != identity.pgid
                    || pid == std::process::id()
                    || stat.state == ProcessState::Exited
                {
                    continue;
                }
                if let Ok(fd) = runtime::process_fd(pid)
                    && read_linux_process_identity(pid).ok() == Some((stat.pgid, stat.start_ticks))
                {
                    runtime::terminate_pinned(&fd)?;
                }
            }
            return Ok(());
        }

        // The owner retains the Tokio child until wait succeeds. A reaped leader
        // loses this identity in OwnedChild, so its numeric PGID cannot be reused
        // between this check and the group signal.
        // SAFETY: the negative PGID is the exact group revalidated above.
        if unsafe { libc::kill(-identity.pgid, libc::SIGKILL) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Err(unknown_process_identity(
                "process group disappeared before it could be signalled",
                error,
            ))
        } else {
            Err(io_error("terminate process group", error))
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = identity;
        Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "no exact Unix process-group identity is available; no signal was sent",
        ))
    }
}

#[cfg(target_os = "linux")]
fn validate_process_group_leader(identity: &ProcessGroupIdentity) -> Result<()> {
    if !process_group_leader_matches(identity)? {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "process-group leader PID birth or PGID changed; no signal was sent",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn process_group_leader_matches(identity: &ProcessGroupIdentity) -> Result<bool> {
    let (pgid, start_ticks) = read_linux_process_identity(identity.pid).map_err(|error| {
        unknown_process_identity("cannot revalidate process-group leader", error)
    })?;
    Ok(pgid == identity.pgid && start_ticks == identity.start_ticks)
}

/// Observe the retained direct child without consuming its wait status. The
/// caller must keep the Tokio Child and birth-checked group identity alive.
#[cfg(target_os = "linux")]
pub(crate) fn process_group_leader_exited_unreaped(
    identity: &ProcessGroupIdentity,
) -> Result<bool> {
    validate_process_group_leader(identity)?;
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: this is our retained direct child, and WNOWAIT leaves its exit
    // status waitable so the validated leader continues to anchor its PGID.
    if unsafe {
        libc::waitid(
            libc::P_PID,
            identity.pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    } != 0
    {
        return Err(io_error(
            "observe unreaped process-group leader exit",
            std::io::Error::last_os_error(),
        ));
    }

    // WNOHANG may return no waitable child. The siginfo value was zeroed first
    // so kernels that leave it untouched also produce the no-exit result.
    let pid = unsafe { info.si_pid() };
    if pid == 0 {
        return Ok(false);
    }
    if u32::try_from(pid).ok() != Some(identity.pid)
        || !matches!(
            info.si_code,
            libc::CLD_EXITED | libc::CLD_KILLED | libc::CLD_DUMPED
        )
    {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "waitid returned an unexpected child identity or state",
        ));
    }
    validate_process_group_leader(identity)?;
    Ok(true)
}

/// Check the recorded group while its exact exited leader is still unreaped.
/// Only that revalidated leader is excluded; every other PGID member retains it.
#[cfg(target_os = "linux")]
pub(crate) fn process_group_empty_except_leader(identity: &ProcessGroupIdentity) -> Result<bool> {
    if !process_group_leader_exited_unreaped(identity)? || identity.live_member()?.is_some() {
        return Ok(false);
    }
    process_group_leader_exited_unreaped(identity)
}

#[cfg(target_os = "linux")]
impl ProcessGroupIdentity {
    fn live_member(&self) -> Result<Option<(u32, u64)>> {
        let entries = fs::read_dir("/proc")
            .map_err(|error| io_error("enumerate retained process group", error))?;
        for (index, entry) in entries.enumerate() {
            if index >= MAX_PROC_SCAN_ENTRIES {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnknown,
                    "process-group scan exceeded its existing observation bound",
                ));
            }
            let entry = entry.map_err(|error| io_error("read process directory entry", error))?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            else {
                continue;
            };
            if self.pgid == worker_group() && pid == std::process::id() {
                continue;
            }
            // Only live members retain the group: an unreaped zombie (a grandchild
            // adopted by an init that never reaps) is already dead, so it must not
            // pin custody closure after SIGKILL.
            match read_linux_process_stat(pid) {
                Ok(stat) if stat.pgid == self.pgid && stat.state != ProcessState::Exited => {
                    return Ok(Some((pid, stat.start_ticks)));
                }
                Ok(_) => {}
                // A member that exits after its /proc/<pid>/stat is opened
                // reports ESRCH on read instead of NotFound on open; either way
                // it is gone, not unobservable. The leader checks below stay
                // strict: only this non-leader scan treats ESRCH as exited.
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound
                        || error.raw_os_error() == Some(libc::ESRCH) => {}
                Err(error) => {
                    return Err(unknown_process_identity(
                        "cannot observe a retained process-group member",
                        error,
                    ));
                }
            }
        }
        Ok(None)
    }
}

#[cfg(target_os = "linux")]
fn read_linux_process_identity(pid: u32) -> std::io::Result<(i32, u64)> {
    let stat = read_linux_process_stat(pid)?;
    Ok((stat.pgid, stat.start_ticks))
}

#[cfg(target_os = "linux")]
/// Handle deletion is unavailable off Windows: always keep a directory whose
/// daemon lock file is present.
pub(crate) fn lock_owner_process_alive(_pid: u32) -> bool {
    true
}

/// Group probe for a leader recorded by an earlier daemon, after
/// `recorded_process_alive` showed that leader is gone.
#[cfg(target_os = "linux")]
pub(crate) fn recorded_process_group_empty(leader: u32) -> Result<bool> {
    let pgid = i32::try_from(leader).map_err(|_| {
        Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "recorded process-group leader cannot be a PGID",
        )
    })?;
    process_group_empty(pgid)
}

/// A reused PGID conservatively reports nonempty; escaped descendants remain
/// possible, so emptiness is not exact family containment.
#[cfg(target_os = "linux")]
fn process_group_empty(pgid: i32) -> Result<bool> {
    // kill(-1, 0) is a broadcast probe, not a process-group probe.
    // https://pubs.opengroup.org/onlinepubs/9799919799/functions/kill.html
    if pgid <= 1 {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            "process-group emptiness requires a PGID greater than one",
        ));
    }
    // SAFETY: the PGID exceeds one and signal zero sends no signal.
    if unsafe { libc::kill(-pgid, 0) } == 0 {
        return Ok(false);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ESRCH) => Ok(true),
        Some(libc::EPERM) => Ok(false),
        _ => Err(unknown_process_identity(
            "observe process-group emptiness",
            error,
        )),
    }
}

#[cfg(target_os = "linux")]
pub(crate) struct ProcessObserver {
    group: ProcessGroupIdentity,
    root: ProcessIdentity,
    root_exit: Option<Option<i32>>,
    activity: ProcessActivitySnapshot,
    activity_counters: std::collections::HashMap<ProcessIdentity, (u64, u64, u64)>,
    retired_counters: (u64, u64, u64),
}

#[cfg(target_os = "linux")]
impl ProcessObserver {
    pub(crate) fn new(group: ProcessGroupIdentity) -> Result<Self> {
        Self::with_root(
            group,
            ProcessIdentity {
                host_boot_id: host_boot_id()?,
                pid: group.pid,
                start_time: group.start_ticks,
            },
        )
    }

    pub(super) fn with_root(group: ProcessGroupIdentity, root: ProcessIdentity) -> Result<Self> {
        let current = read_linux_process_identity(group.pid)
            .map_err(|error| unknown_process_identity("verify observed group leader", error))?;
        if current != (group.pgid, group.start_ticks)
            || root.pid != group.pid
            || root.start_time != group.start_ticks
        {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "owned group leader identity changed",
            ));
        }
        Ok(Self {
            group,
            root,
            root_exit: None,
            activity: ProcessActivitySnapshot::UNKNOWN,
            activity_counters: std::collections::HashMap::new(),
            retired_counters: (0, 0, 0),
        })
    }

    pub(crate) fn group_is_current(&self) -> bool {
        read_linux_process_identity(self.group.pid).ok()
            == Some((self.group.pgid, self.group.start_ticks))
    }

    pub(crate) fn record_root_exit(&mut self, code: Option<i32>) {
        self.root_exit = Some(code);
    }

    pub(crate) fn activity_snapshot(&self) -> ProcessActivitySnapshot {
        self.activity
    }

    pub(crate) fn known_process_group_empty(&self) -> Result<bool> {
        if self.root_exit.is_none() {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "known process-group emptiness requires recorded root exit",
            ));
        }
        if self.group.pgid == worker_group() {
            return Ok(self.group.live_member()?.is_none());
        }
        // Only observe the captured group after reaping its leader.
        process_group_empty(self.group.pgid)
    }

    pub(crate) fn snapshot(&mut self, owner: &str, now: i64) -> Result<ProcessSnapshot> {
        self.snapshot_with(owner, now, enumerate_process_sweep)
    }

    /// Snapshot with the host enumeration injected: production passes
    /// [`enumerate_process_sweep`], while tests inject a refusing enumerator
    /// scoped to that snapshot instead of counting through a process global.
    fn snapshot_with<E>(&mut self, owner: &str, now: i64, enumerate: E) -> Result<ProcessSnapshot>
    where
        E: FnOnce() -> Result<LinuxProcessSweep>,
    {
        let leader_before = self.group_is_current();
        if !leader_before {
            // Keep the existing load bound: a dead group avoids a host-wide
            // sweep, and its exit path owns family settlement.
            let empty = LinuxProcessSweep {
                entries: Vec::new(),
                complete: false,
            };
            return Ok(self.snapshot_from_sweep(owner, now, &empty, false));
        }
        let sweep = enumerate()?;
        Ok(self.snapshot_from_sweep(owner, now, &sweep, leader_before))
    }

    pub(crate) fn snapshot_from_sweep(
        &mut self,
        owner: &str,
        now: i64,
        sweep: &LinuxProcessSweep,
        leader_before: bool,
    ) -> ProcessSnapshot {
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
        let mut snapshot = ProcessSnapshot {
            samples: vec![self.refresh(&root, now)],
            complete: false,
        };
        if !leader_before {
            self.activity = ProcessActivitySnapshot::UNKNOWN;
            return snapshot;
        }
        // The shared scan cap was applied once during enumeration; the member
        // cap below applies per owner. This never limits spawning or signals.
        snapshot.complete = sweep.complete;
        let (members, members_complete) = select_sweep_members(
            &sweep.entries,
            self.group.pgid,
            self.root.pid,
            MAX_PROCESS_SAMPLES.saturating_sub(1),
        );
        if !members_complete {
            snapshot.complete = false;
        }
        snapshot.samples.extend(
            members
                .into_iter()
                .map(|(pid, stat)| self.sample(pid, stat, "child", owner, now)),
        );
        // Verify the root and its children across each I/O read.
        let mut current = std::collections::HashMap::new();
        let mut activity_complete = snapshot.complete;
        for sample in &snapshot.samples {
            let identity = &sample.record.identity;
            let Some((cpu_time_ns, (read_bytes, written_bytes))) =
                sample.cpu_time_ns.and_then(|cpu| {
                    process_io_bytes(identity.pid, identity.start_time, self.group.pgid)
                        .map(|io| (cpu, io))
                })
            else {
                // Linux can deny /proc/<pid>/io for an unreaped zombie.
                // Retire its last counters below, just like a reaped member.
                if sample.record.state != ProcessState::Exited {
                    activity_complete = false;
                }
                continue;
            };
            current.insert(identity.clone(), (cpu_time_ns, read_bytes, written_bytes));
        }
        if !self.group_is_current() {
            // The identity-bound leader is the authority for this PGID. A
            // changed leader invalidates both newly seen members and activity.
            snapshot.samples.truncate(1);
            snapshot.complete = false;
            activity_complete = false;
        }
        if activity_complete {
            for (identity, counters) in &self.activity_counters {
                if !current.contains_key(identity) {
                    self.retired_counters.0 = self.retired_counters.0.saturating_add(counters.0);
                    self.retired_counters.1 = self.retired_counters.1.saturating_add(counters.1);
                    self.retired_counters.2 = self.retired_counters.2.saturating_add(counters.2);
                }
            }
            for (identity, counters) in &mut current {
                if let Some(previous) = self.activity_counters.get(identity) {
                    counters.0 = counters.0.max(previous.0);
                    counters.1 = counters.1.max(previous.1);
                    counters.2 = counters.2.max(previous.2);
                }
            }
            self.activity_counters = current;
        }
        let family_live = snapshot
            .samples
            .iter()
            .any(|sample| sample.record.state == ProcessState::Running);
        self.activity = if activity_complete && family_live {
            let totals = self.activity_counters.values().fold(
                self.retired_counters,
                |mut total, counters| {
                    total.0 = total.0.saturating_add(counters.0);
                    total.1 = total.1.saturating_add(counters.1);
                    total.2 = total.2.saturating_add(counters.2);
                    total
                },
            );
            ProcessActivitySnapshot {
                family: ProcessFamilyState::Live,
                complete: true,
                cpu_time_ns: Some(totals.0),
                read_bytes: Some(totals.1),
                written_bytes: Some(totals.2),
            }
        } else {
            ProcessActivitySnapshot {
                family: if family_live {
                    ProcessFamilyState::Live
                } else {
                    ProcessFamilyState::Unknown
                },
                ..ProcessActivitySnapshot::UNKNOWN
            }
        };
        snapshot
    }

    pub(crate) fn register_pid(
        &self,
        pid: u32,
        role: &str,
        owner: &str,
        now: i64,
    ) -> Result<ProcessSample> {
        if !self.group_is_current() {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "owned group leader cannot be verified",
            ));
        }
        let stat = read_linux_process_stat(pid)
            .map_err(|error| io_error("verify registered process", error))?;
        if stat.pgid != self.group.pgid
            || stat.state != ProcessState::Running
            || !self.group_is_current()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "registered process is not live in the owned process group",
            ));
        }
        let is_root = pid == self.root.pid && stat.start_ticks == self.root.start_time;
        if (role == "plugin") != is_root {
            return Err(Error::new(
                ErrorCode::Invalid,
                "only the owned root has the plugin role",
            ));
        }
        Ok(self.sample(pid, stat, role, owner, now))
    }

    pub(crate) fn refresh(&self, old: &ProcessSample, now: i64) -> ProcessSample {
        if old.record.identity == self.root
            && let Some(code) = self.root_exit
        {
            let mut sample = exited_sample(old, now);
            sample.record.exit_code = code;
            return sample;
        }
        match read_linux_process_stat(old.record.identity.pid) {
            Ok(stat) if stat.start_ticks != old.record.identity.start_time => {
                exited_sample(old, now)
            }
            Ok(stat) if stat.pgid == self.group.pgid => self.sample(
                old.record.identity.pid,
                stat,
                &old.record.role,
                &old.record.owner,
                now,
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => exited_sample(old, now),
            _ => unknown_sample(old, now),
        }
    }

    fn sample(
        &self,
        pid: u32,
        stat: LinuxProcessStat,
        role: &str,
        owner: &str,
        now: i64,
    ) -> ProcessSample {
        ProcessSample {
            record: ProcessRecord {
                identity: ProcessIdentity {
                    host_boot_id: self.root.host_boot_id.clone(),
                    pid,
                    start_time: stat.start_ticks,
                },
                owner: owner.to_owned(),
                role: role.to_owned(),
                state: stat.state,
                // Only OwnedChild::wait supplies a known Linux leader code.
                // Missing/filtered proc exit status must not invent a child code.
                exit_code: None,
                updated_at: now,
            },
            cpu_time_ns: stat.cpu_time_ns,
            rss_bytes: stat.rss_bytes,
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) struct ProcessObserver;

#[cfg(not(target_os = "linux"))]
impl ProcessObserver {
    pub(crate) fn new(_group: ProcessGroupIdentity) -> Result<Self> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn snapshot(&self, _owner: &str, _now: i64) -> Result<ProcessSnapshot> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn activity_snapshot(&self) -> ProcessActivitySnapshot {
        ProcessActivitySnapshot::UNKNOWN
    }
    pub(crate) fn register_pid(
        &self,
        _pid: u32,
        _role: &str,
        _owner: &str,
        _now: i64,
    ) -> Result<ProcessSample> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn refresh(&self, old: &ProcessSample, now: i64) -> ProcessSample {
        unknown_sample(old, now)
    }
    pub(crate) fn record_root_exit(&mut self, _code: Option<i32>) {}

    pub(crate) fn known_process_group_empty(&self) -> Result<bool> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "known process-group emptiness observation requires Linux",
        ))
    }
}

#[cfg(target_os = "linux")]
fn unknown_process_identity(action: &str, error: std::io::Error) -> Error {
    Error::new(
        ErrorCode::ProcessCustodyUnknown,
        format!("{action}: {error}; no signal was sent"),
    )
}

/// Ancestor depth bound for heavy attribution: the harness wrapper, driver
/// and compiler sit within a few levels; anything deeper is not one command.
#[cfg(target_os = "linux")]
const HEAVY_ANCESTOR_DEPTH: usize = 8;
/// Cap on one argv read: only the program plus its first tokens ever matter
/// downstream, and the full body never persists.
#[cfg(target_os = "linux")]
const MAX_HEAVY_ARGV_TOKENS: usize = 64;

/// Bounded argv for one Linux process from `/proc/<pid>/cmdline`
/// (`proc(5)`). Missing, unreadable, empty, overlong or exited processes
/// fail closed to None; the read itself is bounded to 64 KiB plus one probe
/// byte, so an oversized body is rejected before parsing instead of being
/// read in full and truncated afterwards.
#[cfg(target_os = "linux")]
fn proc_argv(pid: u32) -> Option<Vec<String>> {
    if pid == 0 {
        return None;
    }
    let file = fs::File::open(format!("/proc/{pid}/cmdline")).ok()?;
    let body = super::process_observation::read_bounded_cmdline(file)?;
    let mut args = eliot_core::split_unix_cmdline(&body);
    if args.is_empty() || args.len() > MAX_HEAVY_ARGV_TOKENS {
        return None;
    }
    if args.iter().any(|token| token.len() > 32_768) {
        return None;
    }
    args.truncate(MAX_HEAVY_ARGV_TOKENS);
    Some(args)
}

/// Parent pid for heavy attribution from `/proc/<pid>/stat` (`proc(5)`):
/// the comm field may hold spaces and parens, so the fields after the last
/// `)` are read and the ppid is the second one. Missing or unparsable
/// results fail closed to None.
#[cfg(target_os = "linux")]
fn proc_parent_pid(pid: u32) -> Option<u32> {
    if pid == 0 {
        return None;
    }
    let file = fs::File::open(format!("/proc/{pid}/stat")).ok()?;
    let body = super::process_observation::read_bounded_cmdline(file)?;
    let text = std::str::from_utf8(&body).ok()?;
    let after = text.rsplit(')').next()?;
    let mut fields = after.split_whitespace();
    let _state = fields.next()?;
    let ppid: u32 = fields.next()?.parse().ok()?;
    if ppid == 0 {
        return None;
    }
    Some(ppid)
}

/// Bounded program identity for one Linux process: its own argv plus
/// ancestors' argv (nearest first) resolve through harness plumbing (console
/// hosts, the shell wrapper) to the program that actually consumed the
/// resources, via `eliot_core::resolve_heavy_category`. Missing, unreadable
/// or exited processes fail closed to None; only the first 64 KiB of each
/// cmdline are ever read and full argv never persists.
#[cfg(target_os = "linux")]
pub(crate) fn resolve_heavy_category(pid: u32) -> Option<CommandClass> {
    let own = proc_argv(pid)?;
    let mut ancestors: Vec<Vec<String>> = Vec::new();
    let mut seen: Vec<u32> = vec![pid];
    let mut cursor = proc_parent_pid(pid);
    while let Some(ppid) = cursor {
        if ancestors.len() >= HEAVY_ANCESTOR_DEPTH || seen.contains(&ppid) || ppid == 0 {
            break;
        }
        seen.push(ppid);
        match proc_argv(ppid) {
            Some(argv) => {
                ancestors.push(argv);
                cursor = proc_parent_pid(ppid);
            }
            None => break,
        }
    }
    eliot_core::resolve_heavy_category(&own, &ancestors).map(|category| CommandClass {
        category,
        source: eliot_core::CATEGORY_SOURCE_CMDLINE,
    })
}

pub(crate) struct PinnedProcess;

/// Ticks since boot (`/proc/<pid>/stat` field 22) to Unix milliseconds using
/// `btime` from `/proc/stat` (whole seconds, so up to one second early).
#[cfg(target_os = "linux")]
pub(crate) fn process_start_unix_ms(start_ticks: u64) -> Option<i64> {
    let stat = fs::read_to_string("/proc/stat").ok()?;
    let btime: i64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()?;
    // SAFETY: sysconf only reads a process-independent numeric limit.
    #[allow(
        clippy::useless_conversion,
        reason = "c_long is i64 on 64-bit Unix and narrower on other targets"
    )]
    let ticks_per_second = i64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) })
        .ok()
        .filter(|n| *n > 0)?;
    let ticks = i64::try_from(start_ticks).ok()?;
    btime
        .checked_mul(1_000)?
        .checked_add(ticks.checked_mul(1_000)? / ticks_per_second)
}

/// Read logical byte counters from one birth-checked process. The two stat
/// reads bracket `/proc/<pid>/io` so PID reuse or exit races make coverage
/// incomplete instead of looking like inactivity.
#[cfg(target_os = "linux")]
fn process_io_bytes(pid: u32, start_ticks: u64, pgid: i32) -> Option<(u64, u64)> {
    let before = read_linux_process_stat(pid).ok()?;
    if before.start_ticks != start_ticks || before.pgid != pgid {
        return None;
    }
    let contents = fs::read_to_string(format!("/proc/{pid}/io")).ok()?;
    let mut read_bytes = None;
    let mut written_bytes = None;
    for line in contents.lines() {
        if let Some(value) = line.strip_prefix("rchar:") {
            read_bytes = value.trim().parse().ok();
        } else if let Some(value) = line.strip_prefix("wchar:") {
            written_bytes = value.trim().parse().ok();
        }
    }
    let after = read_linux_process_stat(pid).ok()?;
    if after.start_ticks != start_ticks || after.pgid != pgid {
        return None;
    }
    Some((read_bytes?, written_bytes?))
}

pub(crate) fn pin_process(_identity: &eliot_core::ProcessIdentity) -> Option<PinnedProcess> {
    None
}

impl PinnedProcess {
    pub(crate) fn poll_exit(&self) -> (eliot_core::ProcessState, Option<i32>) {
        (eliot_core::ProcessState::Unknown, None)
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn inspect_process_node(pid: u32, start_time: u64) -> Option<super::ProcessNodeInfo> {
    let stat = read_linux_process_stat(pid).ok()?;
    if stat.start_ticks != start_time || stat.state != ProcessState::Running {
        return None;
    }
    let parent_pid = (stat.parent != 0).then_some(stat.parent);
    let argv = proc_argv(pid).unwrap_or_default();
    let image_path = fs::read_link(format!("/proc/{pid}/exe"))
        .ok()
        .map(|path| path.to_string_lossy().into_owned());
    if parent_pid.is_none() && argv.is_empty() && image_path.is_none() {
        return None;
    }
    let command_line = (!argv.is_empty()).then(|| argv.join(" "));
    Some(super::ProcessNodeInfo {
        parent_pid,
        process_group: Some(stat.pgid),
        image_path,
        command_line,
        argv,
    })
}

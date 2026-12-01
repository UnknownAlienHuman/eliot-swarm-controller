#![allow(
    unsafe_code,
    reason = "Unix process custody requires process-group and signal FFI."
)]

use super::io_error;
use super::process_observation::unknown_sample;
#[cfg(target_os = "linux")]
use super::process_observation::{
    CommandClass, LinuxProcessStat, MAX_PROCESS_SAMPLES, SweepEntry, exited_sample,
    select_sweep_members,
};
use eliot_core::{Error, ProcessSample, ProcessSnapshot, Result};
#[cfg(target_os = "linux")]
use eliot_core::{ProcessIdentity, ProcessRecord, ProcessState};
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

pub(crate) fn check_execute_access(path: &Path) -> std::io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let native = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: native is a NUL-terminated C string valid for this call.
    if unsafe { libc::access(native.as_ptr(), libc::X_OK) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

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

/// The current account's home directory from the password database. The
/// process environment (`HOME`, `XDG_*`) cannot redirect it.
pub(crate) fn account_home() -> Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let mut buffer = vec![0_u8; 16 * 1024];
    // SAFETY: zeroed passwd is a valid out-parameter for getpwuid_r.
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    // SAFETY: all pointers are valid for the call; the buffer outlives `entry`.
    let status = unsafe {
        libc::getpwuid_r(
            libc::getuid(),
            &mut entry,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if status != 0 || result.is_null() || entry.pw_dir.is_null() {
        return Err(Error::new(
            "platform_io",
            "the account home directory is unavailable",
        ));
    }
    // SAFETY: getpwuid_r returned a NUL-terminated pw_dir inside `buffer`.
    let home = unsafe { std::ffi::CStr::from_ptr(entry.pw_dir) };
    let home = PathBuf::from(std::ffi::OsStr::from_bytes(home.to_bytes()));
    if !home.is_absolute() {
        return Err(Error::new(
            "platform_io",
            "the account home directory is not absolute",
        ));
    }
    Ok(home)
}

pub(crate) fn available_disk_space(path: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| Error::new("invalid", "Store directory contains NUL"))?;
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
    Ok(u64::try_from(bytes).unwrap_or(u64::MAX))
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
            "unsafe_private_file",
            "private data files must be regular files, not symlinks or devices",
        ));
    }
    require_current_owner(&metadata, "private data file")?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
        .map_err(|error| io_error("restrict private file", error))
}

pub(crate) fn validate_private_root(path: &Path) -> Result<()> {
    check_path_components(path)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_error("inspect existing data directory", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(Error::new(
            "unsafe_data_dir",
            "data directory must be a real directory, not a symlink or file",
        ));
    }
    require_current_owner(&metadata, "data directory")?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            "unsafe_data_dir",
            format!(
                "data directory {} grants access to group or other users (mode {:o}); run `chmod 700` on it, and on a filesystem without POSIX modes (WSL /mnt/c, vfat, some CIFS mounts) put the data directory on a native Linux filesystem",
                path.display(),
                metadata.permissions().mode() & 0o777
            ),
        ));
    }
    Ok(())
}

pub(crate) fn validate_private_file(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_error("inspect existing private file", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(Error::new(
            "unsafe_private_file",
            "private data files must be regular files, not symlinks or devices",
        ));
    }
    require_current_owner(&metadata, "private data file")?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            "unsafe_private_file",
            "private data file grants access to group or other users",
        ));
    }
    Ok(())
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
                "git_leaf_fence_unavailable",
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
            "git_leaf_fence_unavailable",
            "leaf process restrictions are not verified on this Unix platform",
        ))
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn restore_writer_custody(
    key: &str,
) -> std::io::Result<std::os::unix::net::UnixDatagram> {
    use std::os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixDatagram},
    };
    // This abstract socket never receives traffic. Its name stays occupied
    // until the last copy of the inherited writer descriptor closes.
    let name = format!("eliot-checkpoint-restore-{key}");
    UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(name.as_bytes())?)
}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "The owned Git leaf inherits its per-restore custody descriptor."
)]
pub(crate) fn inherit_restore_writer_custody(
    command: &mut tokio::process::Command,
    custody: &std::os::unix::net::UnixDatagram,
) {
    use std::{os::fd::AsRawFd, os::unix::process::CommandExt};
    let fd = custody.as_raw_fd();
    // SAFETY: the caller holds the socket across spawn. This only changes the
    // forked child's descriptor flags with an async-signal-safe syscall.
    unsafe {
        command.as_std_mut().pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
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

pub(crate) fn effective_uid() -> u32 {
    // SAFETY: geteuid has no pointer arguments or preconditions.
    unsafe { libc::geteuid() }
}

#[cfg(target_os = "linux")]
pub(crate) fn host_boot_id() -> Result<String> {
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map_err(|error| io_error("read host boot identity", error))?;
    let boot_id = boot_id.trim();
    if boot_id.is_empty() || boot_id.chars().any(char::is_control) {
        return Err(Error::new(
            "process_identity",
            "Linux host boot identity is malformed",
        ));
    }
    Ok(boot_id.to_owned())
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
        .map_err(|error| Error::new("process_identity", error.to_string()))?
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
    let close = stat
        .rfind(')')
        .ok_or_else(|| Error::new("process_identity", "Linux process stat record is malformed"))?;
    // The comm field may contain spaces and parentheses. Fields after its final
    // ')' begin with field 3; starttime is field 22 (index 19 in this suffix).
    let start_ticks = stat[close + 1..]
        .split_whitespace()
        .nth(19)
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::new("process_identity", "Linux process start time is invalid"))?;
    Ok(format!("linux-start-ticks:{start_ticks}"))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn current_process_birth() -> Result<String> {
    Err(Error::new(
        "process_identity_unsupported",
        "exact Unix process birth identity is currently implemented on Linux",
    ))
}

/// Exact identity captured for a spawned process-group leader.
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
                "process_identity",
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
                        "process_identity",
                        "Unix socket client ancestry is incomplete",
                    ));
                }
                let parent = read_linux_process_stat(stat.parent)
                    .map_err(|error| io_error("read Unix socket client ancestry", error))?;
                if parent.start_ticks > stat.start_ticks {
                    return Err(Error::new(
                        "process_identity",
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
                    "process_identity",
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
    let (pgid, start_ticks) = read_linux_process_identity(pid)
        .map_err(|error| unknown_process_identity("cannot read spawned process identity", error))?;
    let expected_pgid = i32::try_from(pid).map_err(|_| {
        Error::new(
            "process_custody_unknown",
            "spawned process ID cannot be represented as a process group",
        )
    })?;
    if pid == 0 || pgid != expected_pgid {
        return Err(Error::new(
            "process_custody_unknown",
            "spawned process is not the leader of its requested process group",
        ));
    }
    Ok(ProcessGroupIdentity {
        pid,
        pgid,
        start_ticks,
    })
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn capture_process_group_identity(_pid: u32) -> Result<ProcessGroupIdentity> {
    Err(Error::new(
        "process_identity_unsupported",
        "exact process-group leader identity is currently implemented on Linux",
    ))
}

pub(crate) fn terminate_process_group(identity: &ProcessGroupIdentity) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        validate_process_group_leader(identity)?;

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
            "process_custody_unknown",
            "no exact Unix process-group identity is available; no signal was sent",
        ))
    }
}

#[cfg(target_os = "linux")]
fn validate_process_group_leader(identity: &ProcessGroupIdentity) -> Result<()> {
    if !process_group_leader_matches(identity)? {
        return Err(Error::new(
            "process_custody_unknown",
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
            "process_custody_unknown",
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
    if !process_group_leader_exited_unreaped(identity)? {
        return Ok(false);
    }
    let entries = fs::read_dir("/proc")
        .map_err(|error| io_error("enumerate retained process group", error))?;
    for (index, entry) in entries.enumerate() {
        if index >= MAX_PROC_SCAN_ENTRIES {
            return Err(Error::new(
                "process_custody_unknown",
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
        if pid == identity.pid {
            validate_process_group_leader(identity)?;
            continue;
        }
        // Only live members retain the group: an unreaped zombie (a grandchild
        // adopted by an init that never reaps) is already dead, so it must not
        // pin custody closure after SIGKILL.
        match read_linux_process_stat(pid) {
            Ok(stat) if stat.pgid == identity.pgid && stat.state != ProcessState::Exited => {
                return Ok(false);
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
    validate_process_group_leader(identity)?;
    process_group_leader_exited_unreaped(identity)
}

#[cfg(target_os = "linux")]
fn read_linux_process_identity(pid: u32) -> std::io::Result<(i32, u64)> {
    let stat = read_linux_process_stat(pid)?;
    Ok((stat.pgid, stat.start_ticks))
}

/// Whether a process identity recorded by an earlier daemon is still that
/// running process. A zombie or a reused PID is not.
#[cfg(target_os = "linux")]
/// Handle deletion is unavailable off Windows: always keep a directory whose
/// daemon lock file is present.
pub(crate) fn lock_owner_process_alive(_pid: u32) -> bool {
    true
}

pub(crate) fn recorded_process_alive(pid: u32, start_ticks: u64) -> Result<bool> {
    match read_linux_process_stat(pid) {
        Ok(stat) => Ok(stat.start_ticks == start_ticks && stat.state != ProcessState::Exited),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            Ok(false)
        }
        Err(error) => Err(unknown_process_identity(
            "read recorded process identity",
            error,
        )),
    }
}

/// Group probe for a leader recorded by an earlier daemon, after
/// `recorded_process_alive` showed that leader is gone.
#[cfg(target_os = "linux")]
pub(crate) fn recorded_process_group_empty(leader: u32) -> Result<bool> {
    let pgid = i32::try_from(leader).map_err(|_| {
        Error::new(
            "process_custody_unknown",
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
            "process_custody_unknown",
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
fn read_linux_process_stat(pid: u32) -> std::io::Result<LinuxProcessStat> {
    if pid == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "PID must be positive",
        ));
    }
    // The record is read as bytes: a comm truncated mid-character is not
    // valid UTF-8, but only the ASCII fields around it are ever decoded.
    let stat = fs::read(format!("/proc/{pid}/stat"))?;
    parse_linux_process_stat_bytes(pid, &stat)
}

#[cfg(target_os = "linux")]
fn parse_linux_process_stat_bytes(pid: u32, stat: &[u8]) -> std::io::Result<LinuxProcessStat> {
    use std::io::{Error as IoError, ErrorKind};

    // The comm field may hold any bytes (spaces, parentheses, truncated
    // multibyte characters), so the PID is the ASCII run before the first
    // '(' and the fixed fields follow the last ')'.
    let open = stat
        .iter()
        .position(|byte| *byte == b'(')
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process stat"))?;
    let close = stat
        .iter()
        .rposition(|byte| *byte == b')')
        .filter(|close| *close > open)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process stat"))?;
    let reported_pid = std::str::from_utf8(&stat[..open])
        .ok()
        .and_then(|pid| pid.trim().parse::<u32>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process PID"))?;
    if reported_pid != pid {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            "process stat PID did not match requested PID",
        ));
    }
    // Fields after the final ')' start at field 3: pgrp is field 5 (index 2)
    // and starttime is field 22 (index 19). The comm field may contain spaces.
    let fields: Vec<_> = stat[close + 1..]
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|field| !field.is_empty())
        .collect();
    let field = |index: usize| {
        fields
            .get(index)
            .and_then(|value| std::str::from_utf8(value).ok())
    };
    let pgid = field(2)
        .and_then(|value| value.parse::<i32>().ok())
        // Generic procfs census includes tasks without a process group, which
        // Linux represents as PGID 0. Owned group capture applies its own
        // positive, birth-checked leader validation.
        .filter(|value| *value >= 0)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process PGID"))?;
    let parent = field(1)
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process parent PID"))?;
    let start_ticks = field(19)
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process start time"))?;
    let state = match field(0) {
        Some("Z" | "X" | "x") => ProcessState::Exited,
        Some(_) => ProcessState::Running,
        None => {
            return Err(IoError::new(
                ErrorKind::InvalidData,
                "missing process state",
            ));
        }
    };
    // SAFETY: sysconf only reads the two process-independent numeric limits.
    let ticks_per_second = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) })
        .ok()
        .filter(|n| *n > 0);
    let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|size| *size > 0);
    let cpu_time_ns = field(11)
        .and_then(|v| v.parse::<u64>().ok())
        .zip(field(12).and_then(|v| v.parse::<u64>().ok()))
        .and_then(|(user, system)| user.checked_add(system))
        .zip(ticks_per_second)
        .and_then(|(ticks, frequency)| {
            u64::try_from(u128::from(ticks) * 1_000_000_000 / u128::from(frequency)).ok()
        });
    let rss_bytes = field(21)
        .and_then(|v| v.parse::<u64>().ok())
        .zip(page_size)
        .and_then(|(pages, size)| pages.checked_mul(size));
    Ok(LinuxProcessStat {
        parent,
        pgid,
        start_ticks,
        state,
        cpu_time_ns,
        rss_bytes,
    })
}

#[cfg(target_os = "linux")]
pub(crate) struct ProcessObserver {
    group: ProcessGroupIdentity,
    root: ProcessIdentity,
    root_exit: Option<Option<i32>>,
}

#[cfg(target_os = "linux")]
impl ProcessObserver {
    pub(crate) fn new(group: ProcessGroupIdentity) -> Result<Self> {
        let current = read_linux_process_identity(group.pid)
            .map_err(|error| unknown_process_identity("verify observed group leader", error))?;
        if current != (group.pgid, group.start_ticks) {
            return Err(Error::new(
                "process_custody_unknown",
                "owned group leader identity changed",
            ));
        }
        Ok(Self {
            root: ProcessIdentity {
                host_boot_id: host_boot_id()?,
                pid: group.pid,
                start_time: group.start_ticks,
            },
            group,
            root_exit: None,
        })
    }

    pub(crate) fn group_is_current(&self) -> bool {
        read_linux_process_identity(self.group.pid).ok()
            == Some((self.group.pgid, self.group.start_ticks))
    }

    pub(crate) fn record_root_exit(&mut self, code: Option<i32>) {
        self.root_exit = Some(code);
    }

    pub(crate) fn known_process_group_empty(&self) -> Result<bool> {
        if self.root_exit.is_none() {
            return Err(Error::new(
                "process_custody_unknown",
                "known process-group emptiness requires recorded root exit",
            ));
        }
        // Only observe the captured group after reaping its leader.
        process_group_empty(self.group.pgid)
    }

    pub(crate) fn snapshot(&self, owner: &str, now: i64) -> Result<ProcessSnapshot> {
        self.snapshot_with(owner, now, enumerate_process_sweep)
    }

    /// Snapshot with the host enumeration injected: production passes
    /// [`enumerate_process_sweep`], while tests inject a refusing enumerator
    /// scoped to that snapshot instead of counting through a process global.
    fn snapshot_with<E>(&self, owner: &str, now: i64, enumerate: E) -> Result<ProcessSnapshot>
    where
        E: FnOnce() -> Result<LinuxProcessSweep>,
    {
        let leader_before = self.group_is_current();
        if !leader_before {
            // A dead group pays no host-wide scan. The empty sweep is unused
            // when the leader is gone; only the refreshed root is returned.
            let empty = LinuxProcessSweep {
                entries: Vec::new(),
                complete: false,
            };
            return Ok(self.snapshot_from_sweep(owner, now, &empty, false));
        }
        let sweep = enumerate()?;
        Ok(self.snapshot_from_sweep(owner, now, &sweep, true))
    }

    pub(crate) fn snapshot_from_sweep(
        &self,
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
        for (pid, stat) in members {
            snapshot
                .samples
                .push(self.sample(pid, stat, "child", owner, now));
        }
        if !self.group_is_current() {
            // The leader is no longer authority for newly discovered members.
            snapshot.samples.truncate(1);
            snapshot.complete = false;
        }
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
                "process_custody_unknown",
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
                "not_allowed",
                "registered process is not live in the owned process group",
            ));
        }
        let is_root = pid == self.root.pid && stat.start_ticks == self.root.start_time;
        if (role == "plugin") != is_root {
            return Err(Error::new(
                "invalid",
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
            "unsupported",
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn snapshot(&self, _owner: &str, _now: i64) -> Result<ProcessSnapshot> {
        Err(Error::new(
            "unsupported",
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn register_pid(
        &self,
        _pid: u32,
        _role: &str,
        _owner: &str,
        _now: i64,
    ) -> Result<ProcessSample> {
        Err(Error::new(
            "unsupported",
            "process observation requires Linux boot and birth identity",
        ))
    }
    pub(crate) fn refresh(&self, old: &ProcessSample, now: i64) -> ProcessSample {
        unknown_sample(old, now)
    }
    pub(crate) fn record_root_exit(&mut self, _code: Option<i32>) {}

    pub(crate) fn known_process_group_empty(&self) -> Result<bool> {
        Err(Error::new(
            "unsupported",
            "known process-group emptiness observation requires Linux",
        ))
    }
}

#[cfg(target_os = "linux")]
fn unknown_process_identity(action: &str, error: std::io::Error) -> Error {
    Error::new(
        "process_custody_unknown",
        format!("{action}: {error}; no signal was sent"),
    )
}

fn require_current_owner(metadata: &fs::Metadata, description: &str) -> Result<()> {
    if metadata.uid() == effective_uid() {
        Ok(())
    } else {
        Err(Error::new(
            "unsafe_data_dir",
            format!(
                "{description} is owned by another user (uid {}, current {}); a directory created with sudo or by another account is refused. Run `sudo chown -R \"$(id -un)\" <dir>` if it is yours, or choose another directory with --data-dir",
                metadata.uid(),
                effective_uid()
            ),
        ))
    }
}

fn check_path_components(path: &Path) -> Result<()> {
    let mut current = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => current.push(component.as_os_str()),
            Component::Normal(name) => current.push(name),
            Component::CurDir => continue,
            Component::ParentDir | Component::Prefix(_) => {
                return Err(Error::new(
                    "unsafe_data_dir",
                    "data directory path contains an unsupported component",
                ));
            }
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(Error::new(
                    "unsafe_data_dir",
                    format!(
                        "data directory path may not pass through a symlink: {} is a link; pass the resolved path (`realpath`) with --data-dir or ELIOT_HOME",
                        current.display()
                    ),
                ));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(Error::new(
                    "unsafe_data_dir",
                    "a data directory path component is not a directory",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(error) => return Err(io_error("inspect data directory path", error)),
        }
    }
    Ok(())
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

//! Directory-relative script I/O with pinned ancestors.
//! Windows: Microsoft Learn NtCreateFile/OBJECT_ATTRIBUTES and FILE_RENAME_INFORMATION.
//! Unix: existing libc openat/renameat; external namespace limits are in the spec.
#![allow(
    unsafe_code,
    reason = "Platform file identity and cleanup require this isolated native API boundary."
)]

use eliot_core::ErrorCode;
use std::fs::File;
use std::io::{Read, Seek, Write};
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
#[cfg(target_os = "linux")]
use std::{ffi::CStr, io};

use eliot_core::{Error, Result};

#[cfg(windows)]
mod hard_links;

fn refused() -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "script entry is unavailable, linked, busy or unsafe",
    )
}

fn io(error: std::io::Error) -> Error {
    Error::new(ErrorCode::Unavailable, format!("script file I/O: {error}"))
}

/// Linux handle-relative primitives for tagged-cache cleanup. Keep raw syscalls
/// inside this platform boundary; callers own traversal and policy.
#[cfg(target_os = "linux")]
pub(crate) fn linux_open_dir_at(parent: RawFd, name: &CStr) -> io::Result<File> {
    let fd = unsafe {
        libc::openat(
            parent,
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_open_file_at(parent: RawFd, name: &CStr) -> io::Result<File> {
    let fd = unsafe {
        libc::openat(
            parent,
            name.as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_stat_at(parent: RawFd, name: &CStr) -> io::Result<libc::stat> {
    let mut stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatat(parent, name.as_ptr(), &mut stat, libc::AT_SYMLINK_NOFOLLOW) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(stat)
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_unlink_at(parent: RawFd, name: &CStr, directory: bool) -> io::Result<()> {
    let flags = if directory { libc::AT_REMOVEDIR } else { 0 };
    if unsafe { libc::unlinkat(parent, name.as_ptr(), flags) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Atomically move a named cache entry into a private staging directory.
/// NOREPLACE ensures a collision can never destroy an earlier staged entry.
#[cfg(target_os = "linux")]
pub(crate) fn linux_capture_at(
    parent: RawFd,
    name: &CStr,
    stage: RawFd,
    staged: &CStr,
) -> io::Result<()> {
    if unsafe {
        libc::renameat2(
            parent,
            name.as_ptr(),
            stage,
            staged.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Restore a captured entry only if its original name remains vacant.
#[cfg(target_os = "linux")]
pub(crate) fn linux_restore_at(
    stage: RawFd,
    staged: &CStr,
    parent: RawFd,
    name: &CStr,
) -> io::Result<()> {
    if unsafe {
        libc::renameat2(
            stage,
            staged.as_ptr(),
            parent,
            name.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn require_private_staging_parent(parent: &File) -> io::Result<()> {
    let meta = parent.metadata()?;
    if meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o022 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cache staging parent is writable by another principal",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn private_linux_stage(directory: &File) -> io::Result<bool> {
    let metadata = directory.metadata()?;
    // mkdir inherits setgid from its parent. It grants no group access when
    // the directory's permission bits are still 0700.
    Ok(metadata.uid() == unsafe { libc::geteuid() }
        && matches!(metadata.mode() & 0o7777, 0o700 | 0o2700))
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_create_private_dir_at(parent: RawFd, name: &CStr) -> io::Result<File> {
    let parent_file = linux_open_dir_at(parent, c".")?;
    require_private_staging_parent(&parent_file)?;
    if unsafe { libc::mkdirat(parent, name.as_ptr(), 0o700) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let stage = linux_open_dir_at(parent, name)?;
    if !private_linux_stage(&stage)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cache staging directory is not private",
        ));
    }
    parent_file.sync_all()?;
    Ok(stage)
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_create_exclusive_file_at(parent: RawFd, name: &CStr) -> io::Result<File> {
    let fd = unsafe {
        libc::openat(
            parent,
            name.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
fn linux_create_stage(
    parent: RawFd,
    name: &CStr,
    captured_name: Option<&CStr>,
) -> io::Result<File> {
    let stage = linux_create_private_dir_at(parent, name)?;
    // Existing cache and cleanup readers treat this marker as a protected
    // boundary, so a crash cannot expose staged entries to older cleaners.
    let mut marker = linux_create_exclusive_file_at(stage.as_raw_fd(), c".eliot-stand.json")?;
    if let Some(captured_name) = captured_name {
        marker.write_all(captured_name.to_bytes())?;
    }
    marker.sync_all()?;
    stage.sync_all()?;
    Ok(stage)
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_remove_stage(parent: RawFd, name: &CStr, stage: &File) -> io::Result<()> {
    let actual = linux_open_dir_at(parent, name)?;
    let a = actual.metadata()?;
    let b = stage.metadata()?;
    if (a.dev(), a.ino()) != (b.dev(), b.ino()) || !private_linux_stage(&actual)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cache staging directory changed before final removal",
        ));
    }
    linux_unlink_at(parent, name, true)
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_clear_stage_fence(parent: RawFd, name: &CStr, stage: &File) -> io::Result<()> {
    let marker_name = c".eliot-stand.json";
    linux_unlink_at(stage.as_raw_fd(), marker_name, false)?;
    stage.sync_all()?;
    linux_remove_stage(parent, name, stage)?;
    linux_open_dir_at(parent, c".")?.sync_all()?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_removal_stage(
    parent: RawFd,
    original: &CStr,
) -> io::Result<(std::ffi::CString, File)> {
    let name = std::ffi::CString::new(format!(
        "{LINUX_CLEANUP_STAGE_PREFIX}{}",
        ulid::Ulid::generate()
    ))
    .expect("generated staging name has no nul");
    let stage = linux_create_stage(parent, &name, Some(original))?;
    Ok((name, stage))
}

/// Remove a directory entry only after atomically pinning the entry that was
/// actually present at its name and comparing it with the caller's open file.
/// If it is a different object, restore it without replacement; if that is
/// impossible, leave it in its staging directory for recovery.
#[cfg(target_os = "linux")]
pub(crate) fn linux_checked_unlink_at(
    parent: RawFd,
    name: &CStr,
    expected: &File,
    directory: bool,
    confirm_location: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<()> {
    let (stage_name, stage) = linux_removal_stage(parent, name)?;
    let staged_name = c"entry";
    let mut safe_to_clear_fence = true;
    let result = (|| {
        linux_capture_at(parent, name, stage.as_raw_fd(), staged_name)?;
        safe_to_clear_fence = false;
        // Persist the move into the fenced directory before any destructive
        // disposition. A crash before this point still leaves the durable
        // marker in place; a crash after it leaves the captured name durable.
        stage.sync_all()?;
        linux_open_dir_at(parent, c".")?.sync_all()?;
        let validation = (|| {
            let captured = linux_stat_at(stage.as_raw_fd(), staged_name)?;
            let pinned = expected.metadata()?;
            if u128::from(pinned.dev()) != u128::from(captured.st_dev)
                || u128::from(pinned.ino()) != u128::from(captured.st_ino)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "entry identity changed during staged removal",
                ));
            }
            if directory
                && linux_mount_id(expected)?
                    != linux_mount_id(&linux_open_dir_at(stage.as_raw_fd(), staged_name)?)?
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "directory mount changed during staged removal",
                ));
            }
            confirm_location(&stage)
        })();
        if let Err(error) = validation {
            linux_restore_at(stage.as_raw_fd(), staged_name, parent, name).map_err(|restore| {
                io::Error::other(format!(
                    "{error}; captured entry was retained for recovery: {restore}"
                ))
            })?;
            stage.sync_all()?;
            linux_open_dir_at(parent, c".")?.sync_all()?;
            safe_to_clear_fence = true;
            return Err(error);
        }
        linux_unlink_at(stage.as_raw_fd(), staged_name, directory)?;
        stage.sync_all()?;
        safe_to_clear_fence = true;
        Ok(())
    })();
    if safe_to_clear_fence
        && linux_stat_at(stage.as_raw_fd(), staged_name)
            .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    {
        let _ = linux_clear_stage_fence(parent, &stage_name, &stage);
    }
    result
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_mount_id(file: &File) -> io::Result<u64> {
    let mut stat = unsafe { std::mem::zeroed::<libc::statx>() };
    let empty = b"\0";
    let result = unsafe {
        libc::statx(
            file.as_raw_fd(),
            empty.as_ptr().cast(),
            libc::AT_EMPTY_PATH | libc::AT_SYMLINK_NOFOLLOW,
            libc::STATX_MNT_ID,
            &mut stat,
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    if stat.stx_mask & libc::STATX_MNT_ID == 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "kernel did not report mount identity",
        ));
    }
    Ok(stat.stx_mnt_id)
}

pub(crate) struct Directory {
    // Retain every ancestor, including the root. Windows denies directory
    // delete sharing, preventing ancestor rename/removal while held.
    chain: Vec<File>,
    pub(crate) path: PathBuf,
}

/// An exclusively created lockfile relative to a verified directory.
pub(crate) struct DirectoryLock {
    _file: File,
    #[cfg(target_os = "linux")]
    parent: File,
    #[cfg(target_os = "linux")]
    name: std::ffi::CString,
}

#[cfg(target_os = "linux")]
impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = release_linux_lock(&self.parent, &self.name, &self._file);
    }
}

#[cfg(target_os = "linux")]
fn linux_lock_record(parent: &File, name: &CStr, create: bool) -> io::Result<Option<File>> {
    let dir_name = c".eliot-cache-locks";
    require_private_staging_parent(parent)?;
    let directory = match linux_open_dir_at(parent.as_raw_fd(), dir_name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && create => {
            match linux_create_stage(parent.as_raw_fd(), dir_name, None) {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    linux_open_dir_at(parent.as_raw_fd(), dir_name)?
                }
                other => other?,
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    if !private_linux_stage(&directory)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid Git lock record root",
        ));
    }
    use std::os::unix::ffi::OsStrExt as _;
    let leaf = std::ffi::OsStr::from_bytes(name.to_bytes());
    let record = match native::open(&directory, leaf, false, false) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && create => {
            match native::open(&directory, leaf, false, true) {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    native::open(&directory, leaf, false, false)?
                }
                other => other?,
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    let metadata = record.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o7777 != 0o600
        || metadata.len() != 0
        || !(1..=2).contains(&metadata.nlink())
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid Git lock record",
        ));
    }
    // The same inode is both our crash witness and our advisory ownership
    // lock. The kernel releases the advisory lock when its holder exits.
    if unsafe { libc::flock(record.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if create {
        record.sync_all()?;
        directory.sync_all()?;
        parent.sync_all()?;
    }
    Ok(Some(record))
}

#[cfg(target_os = "linux")]
fn release_linux_lock(parent: &File, name: &CStr, record: &File) -> io::Result<()> {
    let current = match linux_stat_at(parent.as_raw_fd(), name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        other => other?,
    };
    let owned = record.metadata()?;
    if u128::from(owned.dev()) == u128::from(current.st_dev)
        && u128::from(owned.ino()) == u128::from(current.st_ino)
    {
        linux_checked_unlink_at(parent.as_raw_fd(), name, record, false, |_| Ok(()))?;
        parent.sync_all()?;
    }
    Ok(())
}

impl Directory {
    pub(crate) fn try_lock_file(&self, name: &str) -> Result<DirectoryLock> {
        plain(name)?;
        let lock_error = |error: std::io::Error| {
            let code = if matches!(
                error.kind(),
                std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::WouldBlock
            ) {
                ErrorCode::Busy
            } else {
                ErrorCode::Unavailable
            };
            Error::new(
                code,
                "cannot exclusively lock Git metadata for cache reclaim",
            )
        };
        #[cfg(windows)]
        {
            let file = native::open_lock(self.handle(), name.as_ref()).map_err(lock_error)?;
            Ok(DirectoryLock { _file: file })
        }
        #[cfg(target_os = "linux")]
        {
            let parent = self.handle().try_clone().map_err(lock_error)?;
            let name = std::ffi::CString::new(name).expect("verified leaf contains no nul");
            let file = linux_lock_record(&parent, &name, true)
                .map_err(lock_error)?
                .expect("create mode returns a lock record");
            release_linux_lock(&parent, &name, &file).map_err(lock_error)?;
            if file.metadata().map_err(lock_error)?.nlink() != 1 {
                return Err(lock_error(io::ErrorKind::WouldBlock.into()));
            }
            let source = std::ffi::CString::new(format!("/proc/self/fd/{}", file.as_raw_fd()))
                .expect("descriptor path contains no nul");
            // Publish the exact retained inode as Git's ordinary lockfile.
            // The hard link cannot replace a lock belonging to Git.
            if unsafe {
                libc::linkat(
                    libc::AT_FDCWD,
                    source.as_ptr(),
                    parent.as_raw_fd(),
                    name.as_ptr(),
                    libc::AT_SYMLINK_FOLLOW,
                )
            } != 0
            {
                return Err(lock_error(io::Error::last_os_error()));
            }
            Ok(DirectoryLock {
                _file: file,
                parent,
                name,
            })
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            Err(lock_error(std::io::ErrorKind::Unsupported.into()))
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn recover_lock_file(&self, name: &str) -> Result<()> {
        plain(name)?;
        let name = std::ffi::CString::new(name).expect("verified leaf contains no nul");
        let record = match linux_lock_record(self.handle(), &name, false) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            result => result.map_err(io)?,
        };
        if let Some(record) = record {
            release_linux_lock(self.handle(), &name, &record).map_err(io)?;
        }
        Ok(())
    }
}

/// Canonical cleanup location and the handles used to establish its ancestry.
pub(crate) struct CleanupPath {
    path: PathBuf,
    directory: Directory,
}

impl CleanupPath {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        if !path.is_absolute()
            || path
                .components()
                .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
        {
            return Err(refused());
        }
        for prefix in path.ancestors() {
            match std::fs::symlink_metadata(prefix) {
                Ok(_) => {
                    let mut directory = Directory::open(prefix)?;
                    let resolved = directory.canonical_path()?;
                    #[cfg(windows)]
                    if resolved.components().count() != prefix.components().count() {
                        // A substituted drive can start inside the volume. Pin its
                        // full canonical ancestry and verify the held object.
                        let canonical = Directory::open(&resolved)?;
                        if canonical.identity()? != directory.identity()? {
                            return Err(refused());
                        }
                        directory = canonical;
                    }
                    let suffix = path.strip_prefix(prefix).map_err(|_| refused())?;
                    // Joining an empty suffix adds a separator to the registry key.
                    let path = if suffix.as_os_str().is_empty() {
                        resolved.clone()
                    } else {
                        resolved.join(suffix)
                    };
                    directory.path = resolved;
                    return Ok(Self { path, directory });
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(refused()),
            }
        }
        Err(refused())
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn in_root(&self, root: &Path) -> Result<bool> {
        let Some(root) = open_cleanup_root(root)? else {
            return Ok(false);
        };
        // A present leaf is not its own ancestor. For a missing suffix, the
        // last held directory is still an ancestor of the requested path.
        let ancestors = self.directory.chain.len() - usize::from(self.path == self.directory.path);
        let Some(held) = self.directory.chain[..ancestors].get(root.chain.len() - 1) else {
            return Ok(false);
        };
        Ok(eliot_plugin::file_identity(held).map_err(io)?
            == eliot_plugin::file_identity(root.handle()).map_err(io)?)
    }

    pub(crate) fn require_identity(&self, expected: &str) -> Result<()> {
        if self.directory.path != self.path || self.directory.identity()? != expected {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "artifact directory changed",
            ));
        }
        Ok(())
    }

    pub(crate) fn creation_identity(&self) -> Result<String> {
        if self.directory.path != self.path {
            return Err(refused());
        }
        self.directory.creation_identity()
    }

    #[cfg(windows)]
    pub(crate) fn into_parent(self) -> Result<(Directory, PathBuf)> {
        if self.directory.path != self.path {
            return Err(refused());
        }
        self.directory.into_parent()
    }
}

fn open_cleanup_root(root: &Path) -> Result<Option<Directory>> {
    match std::fs::symlink_metadata(root) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(refused()),
        Ok(_) => {}
    }
    let directory = Directory::open(root).map_err(|_| unsafe_cleanup_root())?;
    let canonical = directory
        .canonical_path()
        .map_err(|_| unsafe_cleanup_root())?;
    if eliot_core::workspace_path_key(&root.to_string_lossy())
        != eliot_core::workspace_path_key(&canonical.to_string_lossy())
    {
        return Err(unsafe_cleanup_root());
    }
    Ok(Some(directory))
}

fn unsafe_cleanup_root() -> Error {
    Error::new(
        ErrorCode::UnsafeCleanupRoot,
        "cleanup root must be a plain directory at its canonical location",
    )
}

#[cfg(unix)]
const STAGED_FILE: &str = "data";

struct StagedFile {
    #[cfg(unix)]
    directory: File,
    name: String,
    file: File,
}

impl Directory {
    #[cfg(windows)]
    pub(crate) fn into_parent(mut self) -> Result<(Self, PathBuf)> {
        if self.chain.len() < 2 {
            return Err(refused());
        }
        let path = self.path.clone();
        // Release only the leaf read handle to permit the relative DELETE open.
        self.chain.pop();
        self.path.pop();
        Ok((self, path))
    }

    #[cfg(windows)]
    pub(crate) fn remove_empty(self) -> Result<()> {
        let expected = eliot_plugin::file_identity(self.handle()).map_err(io)?;
        let (parent, path) = self.into_parent()?;
        let name = path.file_name().ok_or_else(refused)?;
        let file = native::open_cleanup(parent.handle(), name, true).map_err(cleanup_open_error)?;
        check(&file, true)?;
        if eliot_plugin::file_identity(&file).map_err(io)? != expected {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "directory changed before removal",
            ));
        }
        // Directory disposition fails if any entry is still present.
        native::delete_handle(&file).map_err(|error| {
            Error::new(
                ErrorCode::Unknown,
                format!("remove empty directory: {error}"),
            )
        })
    }

    #[cfg(windows)]
    pub(crate) fn open_cleanup_file(&self, name: &std::ffi::OsStr) -> Result<Option<File>> {
        self.open_file_for_cleanup(name, |parent, name| {
            native::open_cleanup(parent, name, false)
        })
    }

    #[cfg(windows)]
    pub(crate) fn open_guarded_cleanup_file(&self, name: &std::ffi::OsStr) -> Result<Option<File>> {
        // The worktree write guard retains read handles that share DELETE.
        self.open_file_for_cleanup(name, native::open_cleanup_alias)
    }

    #[cfg(windows)]
    fn open_file_for_cleanup(
        &self,
        name: &std::ffi::OsStr,
        open: impl FnOnce(&File, &std::ffi::OsStr) -> std::io::Result<File>,
    ) -> Result<Option<File>> {
        plain(name.to_str().ok_or_else(refused)?)?;
        let file = match open(self.handle(), name) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(cleanup_open_error(error)),
        };
        cleanup_file_size(&file)?;
        require_single_cleanup_link(&file)?;
        Ok(Some(file))
    }

    pub(crate) fn direct_child_path(&self, child: &Path) -> std::io::Result<PathBuf> {
        let name = child
            .file_name()
            .filter(|_| child.parent() == Some(self.path.as_path()));
        let name = name.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "not a direct cleanup child",
            )
        })?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            Ok(PathBuf::from(format!("/proc/self/fd/{}", self.handle().as_raw_fd())).join(name))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(self.path.join(name))
        }
    }

    pub(crate) fn open(path: &Path) -> Result<Self> {
        Self::open_with_sharing(path, false)
    }

    /// Open a read-only discovery chain that allows concurrent reads, writes,
    /// and deletion. Used by cache previews that must not suspend live builds.
    pub(crate) fn open_shared(path: &Path) -> Result<Self> {
        Self::open_with_sharing(path, true)
    }

    fn open_with_sharing(path: &Path, shared: bool) -> Result<Self> {
        #[cfg(not(windows))]
        let _ = shared;
        if !path.is_absolute() {
            return Err(refused());
        }
        let mut anchor = PathBuf::new();
        let mut names = Vec::new();
        for part in path.components() {
            match part {
                Component::Prefix(prefix) => {
                    // Remote rename protocols cannot use our RootDirectory
                    // contract. Accept local drive paths only, never UNC/devices.
                    if !matches!(
                        prefix.kind(),
                        std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
                    ) {
                        return Err(refused());
                    }
                    anchor.push(part);
                }
                Component::RootDir => anchor.push(part),
                Component::Normal(name) => names.push(name.to_owned()),
                _ => return Err(refused()),
            }
        }
        #[cfg(windows)]
        let root = if shared {
            native::anchor_shared(&anchor)
        } else {
            native::anchor(&anchor)
        }
        .map_err(|_| refused())?;
        #[cfg(not(windows))]
        let root = native::anchor(&anchor).map_err(|_| refused())?;
        let mut chain = vec![root];
        for name in names {
            #[cfg(windows)]
            let file = if shared {
                native::open_measure(chain.last().unwrap(), &name, true)
            } else {
                native::open(chain.last().unwrap(), &name, true, false)
            }
            .map_err(|_| refused())?;
            #[cfg(not(windows))]
            let file =
                native::open(chain.last().unwrap(), &name, true, false).map_err(|_| refused())?;
            check(&file, true)?;
            chain.push(file);
        }
        check(chain.last().unwrap(), true)?;
        Ok(Self {
            chain,
            path: path.to_owned(),
        })
    }

    pub(crate) fn descend(mut self, relative: &str) -> Result<(Self, String)> {
        let mut parts: Vec<_> = relative.split('/').collect();
        let name = parts.pop().ok_or_else(refused)?;
        for part in parts {
            plain(part)?;
            let file =
                native::open(self.handle(), part.as_ref(), true, false).map_err(|_| refused())?;
            check(&file, true)?;
            self.chain.push(file);
            self.path.push(part);
        }
        plain(name)?;
        Ok((self, name.to_owned()))
    }

    pub(crate) fn handle(&self) -> &File {
        self.chain.last().unwrap()
    }

    fn canonical_path(&self) -> Result<PathBuf> {
        #[cfg(windows)]
        let path = eliot_plugin::file_final_path(self.handle());
        #[cfg(not(windows))]
        let path = self.path.canonicalize();
        path.map_err(|_| refused())
    }

    /// Enumerate the current no-follow directory while its chain stays open.
    pub(crate) fn entries(&self) -> std::io::Result<std::fs::ReadDir> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;

            // Linux permits renaming open ancestors. Resolve the directory
            // through its descriptor so enumeration uses the opened object.
            std::fs::read_dir(format!("/proc/self/fd/{}", self.handle().as_raw_fd()))
        }
        #[cfg(windows)]
        {
            std::fs::read_dir(&self.path)
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "no handle-relative directory enumeration on this platform",
        ))
    }

    pub(crate) fn entry_metadata(
        &self,
        entry: &std::fs::DirEntry,
    ) -> std::io::Result<std::fs::Metadata> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;

            // A saved iterator may have been opened through a different fd.
            // Use the currently pinned parent for each no-follow stat.
            let parent = format!("/proc/self/fd/{}", self.handle().as_raw_fd());
            std::fs::symlink_metadata(Path::new(&parent).join(entry.file_name()))
        }
        #[cfg(not(target_os = "linux"))]
        entry.metadata()
    }

    /// Identities from the current directory back to the measurement root.
    pub(crate) fn directory_identities(
        &self,
        depth: usize,
    ) -> std::io::Result<Vec<eliot_plugin::FileIdentity>> {
        self.chain
            .iter()
            .rev()
            .take(depth)
            .map(eliot_plugin::file_identity)
            .collect()
    }

    /// Open just this child relative to its existing parent handle. The
    /// entry name is one native component supplied by a directory iterator.
    pub(crate) fn push_entry_directory(&mut self, entry: &std::fs::DirEntry) -> Result<()> {
        let name = entry.file_name();
        let file = native::open(self.handle(), &name, true, false).map_err(io)?;
        check(&file, true)?;
        self.chain.push(file);
        self.path.push(name);
        Ok(())
    }

    pub(crate) fn push_entry_directory_shared(&mut self, entry: &std::fs::DirEntry) -> Result<()> {
        let name = entry.file_name();
        #[cfg(windows)]
        let file = native::open_measure(self.handle(), &name, true).map_err(io)?;
        #[cfg(not(windows))]
        let file = native::open(self.handle(), &name, true, false).map_err(io)?;
        check(&file, true)?;
        self.chain.push(file);
        self.path.push(name);
        Ok(())
    }

    pub(crate) fn pop_entry_directory(&mut self) {
        self.chain.pop();
        self.path.pop();
    }

    pub(crate) fn file(&self, name: &str) -> Result<File> {
        plain(name)?;
        let file =
            native::open(self.handle(), name.as_ref(), false, false).map_err(|_| refused())?;
        check(&file, false)?;
        Ok(file)
    }

    pub(crate) fn shared_file(&self, name: &str) -> Result<File> {
        plain(name)?;
        #[cfg(windows)]
        let file =
            native::open_measure_file(self.handle(), name.as_ref()).map_err(|_| refused())?;
        #[cfg(not(windows))]
        let file =
            native::open(self.handle(), name.as_ref(), false, false).map_err(|_| refused())?;
        check(&file, false)?;
        Ok(file)
    }

    /// Resolve an existing relative Git hint through the pinned root. Missing
    /// paths and unusual spellings use the caller's ordinary normalization.
    #[cfg(windows)]
    pub(crate) fn canonical_edit_hint(&self, hint: &str) -> Result<Option<String>> {
        let mut relative = PathBuf::new();
        for component in Path::new(hint).components() {
            match component {
                Component::Normal(name) if name.to_str().is_some_and(|n| plain(n).is_ok()) => {
                    relative.push(name);
                }
                Component::CurDir => {}
                _ => return Ok(None),
            }
        }
        if relative.as_os_str().is_empty() {
            return Ok(None);
        }
        let file = match native::open_hint(self.handle(), relative.as_os_str()) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "hint path cannot be inspected",
                ));
            }
        };
        if crate::platform::is_reparse_point(&file.metadata().map_err(io)?) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "workspace path contains a symlink or reparse point",
            ));
        }
        let resolved = eliot_plugin::file_final_path(&file).map_err(io)?;
        // Both the handle's final path and the canonical worktree root use
        // verbatim DOS paths. Case-sensitive component matching fails closed.
        let relative = resolved.strip_prefix(&self.path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "file-change hint escapes its worktree",
            )
        })?;
        let text = relative
            .to_str()
            .ok_or_else(|| Error::new(ErrorCode::Unavailable, "hint path is not UTF-8"))?;
        Ok(Some(text.replace('\\', "/")))
    }

    /// Create a new directory relative to the pinned parent. Never adopt an
    /// existing directory as an Agent ownership root.
    pub(crate) fn create_directory(&self, name: &str) -> Result<Self> {
        plain(name)?;
        let file = native::open(self.handle(), name.as_ref(), true, true).map_err(io)?;
        check(&file, true)?;
        let mut chain = self
            .chain
            .iter()
            .map(File::try_clone)
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(io)?;
        chain.push(file);
        Ok(Self {
            chain,
            path: self.path.join(name),
        })
    }

    pub(crate) fn identity(&self) -> Result<String> {
        serde_json::to_string(&eliot_plugin::file_identity(self.handle()).map_err(io)?)
            .map_err(|_| refused())
    }

    /// Durable authorization identity for a newly created directory. The
    /// creation timestamp comes from the same pinned handle as the object ID;
    /// filesystems without a creation time cannot authorize later reclamation.
    pub(crate) fn creation_identity(&self) -> Result<String> {
        let created = self
            .handle()
            .metadata()
            .map_err(io)?
            .created()
            .map_err(io)?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| refused())?;
        Ok(format!("{}:{}", self.identity()?, created.as_nanos()))
    }

    fn stage_file(&self) -> Result<StagedFile> {
        #[cfg(unix)]
        {
            let name = format!(".{}.stage", ulid::Ulid::generate());
            let directory = native::open(self.handle(), name.as_ref(), true, true).map_err(io)?;
            // Another writer can substitute a directory between mkdir and open.
            // Verify that it is private and owned before staging any bytes.
            if !native::stage_is_private(&directory).map_err(io)? {
                native::remove_stage_dir(self.handle(), &directory, &name);
                return Err(refused());
            }
            let file = match native::open(&directory, STAGED_FILE.as_ref(), false, true) {
                Ok(file) => file,
                Err(error) => {
                    native::remove_stage_dir(self.handle(), &directory, &name);
                    return Err(io(error));
                }
            };
            Ok(StagedFile {
                directory,
                name,
                file,
            })
        }
        #[cfg(not(unix))]
        {
            let name = format!(".{}.tmp", ulid::Ulid::generate());
            let file = native::open(self.handle(), name.as_ref(), false, true).map_err(io)?;
            Ok(StagedFile { name, file })
        }
    }

    fn clean_stage(&self, stage: &StagedFile, discard: bool) {
        #[cfg(unix)]
        if discard {
            native::remove_staged(self.handle(), &stage.directory, &stage.name, STAGED_FILE);
        } else {
            native::remove_stage_dir(self.handle(), &stage.directory, &stage.name);
        }
        #[cfg(not(unix))]
        if discard {
            native::remove(self.handle(), &stage.file, &stage.name);
        }
    }

    /// Temp write/sync precedes the final handle identity/revision recheck.
    /// Caller holds the daemon save mutex through this entire operation.
    pub(crate) fn replace(
        &self,
        name: &str,
        original: &File,
        expected: &[u8],
        bytes: &[u8],
    ) -> Result<()> {
        #[cfg(unix)]
        let original_metadata = original.metadata().map_err(io)?;
        #[cfg(unix)]
        let original_owner = (original_metadata.uid(), original_metadata.gid());
        #[cfg(unix)]
        let preserved = original_metadata.mode() & 0o777;
        let mut stage = self.stage_file()?;
        let mut replaced = false;
        let result = (|| {
            stage.file.write_all(bytes).map_err(io)?;
            stage.file.sync_all().map_err(io)?;
            let mut current = self.file(name).map_err(|_| conflict())?;
            if !native::same(original, &current).map_err(io)? || read(&mut current)? != expected {
                return Err(conflict());
            }
            #[cfg(unix)]
            {
                let current = current.metadata().map_err(io)?;
                if (current.uid(), current.gid()) != original_owner
                    || current.mode() & 0o7777 != original_metadata.mode() & 0o7777
                {
                    return Err(conflict());
                }
                let staged = stage.file.metadata().map_err(io)?;
                if (staged.uid(), staged.gid()) != original_owner {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "script save would change the original owner or group",
                    ));
                }
                // Widen permissions only after the final conflict and owner
                // checks, while the replacement is still private.
                native::apply_mode(&stage.file, preserved).map_err(io)?;
                stage.file.sync_all().map_err(io)?;
            }
            // Directory handle + single leaf name: never follows an ancestor.
            // The staging directory lives in the same parent, so the rename
            // stays on one filesystem.
            #[cfg(unix)]
            native::replace_staged(self.handle(), &stage.directory, STAGED_FILE, name).map_err(
                |error| Error::new(ErrorCode::Unavailable, format!("script rename: {error}")),
            )?;
            #[cfg(not(unix))]
            native::replace(self.handle(), &stage.file, &stage.name, name).map_err(|error| {
                Error::new(ErrorCode::Unavailable, format!("script rename: {error}"))
            })?;
            replaced = true;
            #[cfg(unix)]
            {
                // POSIX renameat names its source instead of consuming the
                // open inode. Do not report success for a substituted source.
                // All 0o7777 bits are compared so an unexpected set-user-ID,
                // set-group-ID or sticky bit on the installed entry is
                // unknown, never success.
                let verify = || -> Result<()> {
                    let mut installed = self.file(name)?;
                    let metadata = installed.metadata().map_err(io)?;
                    if !native::same(&stage.file, &installed).map_err(io)?
                        || read(&mut installed)? != bytes
                        || (metadata.uid(), metadata.gid()) != original_owner
                        || metadata.mode() & 0o7777 != preserved
                    {
                        return Err(conflict());
                    }
                    Ok(())
                };
                verify().map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "script replacement identity, bytes, ownership or mode could not be verified",
                    )
                })?;
            }
            native::sync(self.handle()).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "script replaced but directory sync failed",
                )
            })
        })();
        self.clean_stage(&stage, result.is_err() && !replaced);
        result
    }

    /// Atomically publish a new leaf without replacing an existing entry.
    pub(crate) fn publish_new(&self, name: &str, bytes: &[u8]) -> Result<()> {
        plain(name)?;
        let mut stage = self.stage_file()?;
        let mut published = false;
        let result = (|| {
            stage.file.write_all(bytes).map_err(io)?;
            stage.file.sync_all().map_err(io)?;
            #[cfg(unix)]
            {
                if let Err(error) =
                    native::publish_staged(self.handle(), &stage.directory, STAGED_FILE, name)
                {
                    if self.file(name).is_ok_and(|installed| {
                        native::same(&stage.file, &installed).unwrap_or(false)
                    }) {
                        published = true;
                        return Err(Error::new(
                            ErrorCode::Unknown,
                            "rule file published but staging cleanup failed",
                        ));
                    }
                    if self.file(name).is_ok() {
                        return Err(conflict());
                    }
                    return Err(io(error));
                }
            }
            #[cfg(not(unix))]
            {
                if let Err(error) = native::publish_new(self.handle(), &stage.file, name) {
                    if self.file(name).is_ok() {
                        return Err(conflict());
                    }
                    return Err(io(error));
                }
            }
            published = true;
            // Windows renames the exact open handle. Unix publishes a name,
            // so verify it still identifies the staged bytes.
            #[cfg(unix)]
            {
                let verify = || -> Result<()> {
                    let mut installed = self.file(name)?;
                    if !native::same(&stage.file, &installed).map_err(io)?
                        || read(&mut installed)? != bytes
                    {
                        return Err(conflict());
                    }
                    Ok(())
                };
                verify().map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "new rule file identity or bytes could not be verified",
                    )
                })?;
            }
            native::sync(self.handle()).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "rule file published but directory sync failed",
                )
            })
        })();

        self.clean_stage(&stage, result.is_err() && !published);
        result
    }

    /// Remove one file only while the current bytes still equal the caller's revision.
    pub(crate) fn remove_file(&self, name: &str, expected: &[u8]) -> Result<()> {
        plain(name)?;
        let mut first = self.file(name).map_err(|_| conflict())?;
        if native::links(&first).map_err(io)? != 1 || read(&mut first)? != expected {
            return Err(conflict());
        }
        drop(first);

        #[cfg(windows)]
        {
            let mut current = native::open_cleanup(self.handle(), name.as_ref(), false)
                .map_err(|_| conflict())?;
            check_cleanup_file(&current)?;
            if native::links(&current).map_err(io)? != 1 || read(&mut current)? != expected {
                return Err(conflict());
            }
            native::delete_handle(&current).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "rule file deletion could not be confirmed",
                )
            })?;
            drop(current);
        }
        #[cfg(unix)]
        {
            let mut current = self.file(name).map_err(|_| conflict())?;
            if native::links(&current).map_err(io)? != 1 || read(&mut current)? != expected {
                return Err(conflict());
            }
            native::unlink_file(self.handle(), name).map_err(|_| {
                Error::new(ErrorCode::Conflict, "rule file changed before deletion")
            })?;
            drop(current);
        }
        native::sync(self.handle()).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "rule file deleted but directory sync failed",
            )
        })?;
        Ok(())
    }

    /// Delete the exact verified image without clearing attributes by path.
    /// The updater owns the transition lock and the directory pin.
    pub(crate) fn remove_update_image(
        &self,
        name: &str,
        expected_digest: Option<&str>,
    ) -> Result<bool> {
        plain(name)?;
        #[cfg(windows)]
        let mut file = {
            let file = native::open_cleanup(self.handle(), name.as_ref(), false)
                .map_err(cleanup_open_error)?;
            cleanup_file_size(&file)?;
            file
        };
        #[cfg(unix)]
        let mut file = self.file(name)?;
        if native::links(&file).map_err(io)? != 1 {
            return Err(Error::new(
                ErrorCode::ExternalHardLink,
                "staged image has another link",
            ));
        }
        if let Some(expected) = expected_digest
            && super::binary_reader_sha256(&mut file)? != expected
        {
            return Ok(false);
        }
        #[cfg(windows)]
        {
            require_single_cleanup_link(&file)?;
            native::delete_cleanup_entry(&file).map_err(cleanup_open_error)?;
        }
        #[cfg(unix)]
        {
            let current = self.file(name)?;
            if eliot_plugin::file_identity(&file).map_err(io)?
                != eliot_plugin::file_identity(&current).map_err(io)?
                || native::links(&current).map_err(io)? != 1
            {
                return Err(conflict());
            }
            native::unlink_file(self.handle(), name).map_err(io)?;
        }
        Ok(true)
    }
}

fn conflict() -> Error {
    Error::new(
        ErrorCode::Conflict,
        "script changed before replacement; read it again",
    )
}

/// A complete bounded tree, pinned before the first delete.
/// Ancestors cannot be renamed and leaves are opened relative to held parents.
/// No pathname unlink fallback is available on Unix.
#[cfg(windows)]
pub(crate) struct CleanupTree {
    _parent: std::sync::Arc<Directory>,
    entries: Vec<CleanupEntry>,
    scanned: usize,
    cache: bool,
    measure: bool,
    pub(crate) identity: String,
    pub(crate) bytes: u64,
    pub(crate) contains_daemon_lock: bool,
}

#[cfg(windows)]
const MAX_CLEANUP_TREE_ENTRIES: usize = 262_144;

#[cfg(windows)]
enum CleanupEntry {
    Plain(File, u64),
    CargoLinks(hard_links::Group, u64),
    CacheRoot {
        tag: File,
        tag_bytes: u64,
        directory: File,
    },
}

#[cfg(windows)]
struct StandTreeScan<'a> {
    identity: String,
    expected_marker: Option<eliot_plugin::FileIdentity>,
    scratch_git: Option<&'a str>,
    offline: Option<super::data_dir::DaemonLock>,
    daemon_lock: Option<File>,
    marker: Option<File>,
}

#[cfg(windows)]
impl CleanupTree {
    pub(crate) fn open(
        parent: std::sync::Arc<Directory>,
        path: &Path,
        deadline: std::time::Instant,
        cargo_links: bool,
    ) -> Result<Self> {
        Self::open_tree(parent, path, deadline, cargo_links, None, false, false)
    }

    pub(crate) fn open_cache(
        parent: std::sync::Arc<Directory>,
        path: &Path,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        Self::open_tree(parent, path, deadline, true, None, true, false)
    }

    pub(crate) fn open_stand(
        directory: Directory,
        expected_marker: Option<eliot_plugin::FileIdentity>,
        scratch_git: Option<&str>,
        offline: Option<super::data_dir::DaemonLock>,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        let identity = directory.identity()?;
        let (parent, path) = directory.into_parent()?;
        let mut stand = StandTreeScan {
            identity,
            expected_marker,
            scratch_git,
            offline,
            daemon_lock: None,
            marker: None,
        };
        Self::open_tree(
            std::sync::Arc::new(parent),
            &path,
            deadline,
            false,
            Some(&mut stand),
            false,
            false,
        )
    }

    pub(crate) fn measure_cache(
        parent: std::sync::Arc<Directory>,
        path: &Path,
        expected_identity: &str,
        deadline: std::time::Instant,
    ) -> Result<u64> {
        let tree = Self::open_tree(parent, path, deadline, true, None, true, true)?;
        if tree.identity != expected_identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "cache directory changed during measurement",
            ));
        }
        if tree.contains_daemon_lock {
            return Err(Error::new(
                ErrorCode::NestedDaemonLock,
                "cache contains a daemon lock or stand marker",
            ));
        }
        Ok(tree.bytes)
    }

    fn open_tree(
        parent: std::sync::Arc<Directory>,
        path: &Path,
        deadline: std::time::Instant,
        cargo_links: bool,
        mut stand: Option<&mut StandTreeScan<'_>>,
        cache: bool,
        measure: bool,
    ) -> Result<Self> {
        if stand.is_none()
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            cleanup_name(name)?;
        }
        if path.parent() != Some(parent.path.as_path()) {
            return Err(refused());
        }
        let name = path.file_name().ok_or_else(refused)?;
        let root = open_tree_entry(parent.handle(), name, true, measure).map_err(|error| {
            if stand.is_some() && error.kind() == std::io::ErrorKind::NotFound {
                return stand_identity_changed();
            }
            cleanup_open_error(error)
        })?;
        check(&root, true)?;
        let identity = serde_json::to_string(&eliot_plugin::file_identity(&root).map_err(io)?)
            .map_err(|_| refused())?;
        if stand
            .as_ref()
            .is_some_and(|stand| stand.identity != identity)
        {
            return Err(stand_identity_changed());
        }
        let cache_tag = if cache {
            let mut tag = if measure {
                native::open_measure_file(&root, std::ffi::OsStr::new(CACHE_TAG_NAME))
            } else {
                native::open_cleanup(&root, std::ffi::OsStr::new(CACHE_TAG_NAME), false)
            }
            .map_err(cleanup_open_error)?;
            if !valid_cache_tag(&mut tag) {
                return Err(Error::new(ErrorCode::IdentityChanged, "cache tag changed"));
            }
            Some((check_cleanup_file(&tag)?, tag))
        } else {
            None
        };
        let mut tree = Self {
            _parent: parent,
            entries: Vec::new(),
            scanned: 1,
            cache,
            measure,
            identity,
            bytes: cache_tag.as_ref().map_or(0, |(bytes, _)| *bytes),
            contains_daemon_lock: false,
        };
        let mut links = cargo_links
            .then(|| hard_links::Scan::new(&root, path, measure))
            .transpose()?;
        tree.visit(
            &root,
            Path::new(""),
            0,
            deadline,
            links.as_mut(),
            stand.as_deref_mut(),
        )?;
        if let Some(links) = links {
            links.finish()?;
        }
        if let Some(stand) = stand {
            if stand.scratch_git.is_some()
                || stand.offline.is_some()
                || (stand.expected_marker.is_some() && stand.marker.is_none())
            {
                return Err(stand_identity_changed());
            }
            // Keep startup fenced during disposition and leave the recovery
            // marker until the rest of the contents have been removed.
            tree.entries.extend(
                stand
                    .daemon_lock
                    .take()
                    .map(|file| CleanupEntry::Plain(file, 0)),
            );
            tree.entries
                .extend(stand.marker.take().map(|file| CleanupEntry::Plain(file, 0)));
        }
        tree.entries.push(match cache_tag {
            Some((tag_bytes, tag)) => CleanupEntry::CacheRoot {
                tag,
                tag_bytes,
                directory: root,
            },
            None => CleanupEntry::Plain(root, 0),
        });
        Ok(tree)
    }

    fn visit(
        &mut self,
        directory: &File,
        relative: &Path,
        depth: usize,
        deadline: std::time::Instant,
        mut links: Option<&mut hard_links::Scan<'_>>,
        mut stand: Option<&mut StandTreeScan<'_>>,
    ) -> Result<()> {
        if depth >= 64 {
            return Err(Error::new(ErrorCode::Unavailable, "cleanup depth bound"));
        }
        let children = native::children(directory, deadline).map_err(io)?;
        let has = |expected: &str| {
            children
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case(expected))
        };
        if stand.is_some()
            && depth != 0
            && (has(STAND_MARKER) || (has("owner.token") && has("daemon.lock")))
        {
            return Err(Error::new(
                ErrorCode::NestedDaemonLock,
                "stand contains another daemon data directory",
            ));
        }
        // A registry-bound stand owns its private configuration and scratch Git
        // data. Ordinary artifacts cannot remove repository or configuration entries.
        if stand.is_none() && ["HEAD", "objects", "refs"].into_iter().all(has) {
            return Err(Error::new(
                ErrorCode::ProtectedContent,
                "repository root is protected",
            ));
        }
        for (name, is_dir) in children {
            self.scanned += 1;
            if self.scanned > MAX_CLEANUP_TREE_ENTRIES || std::time::Instant::now() >= deadline {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "cleanup tree exceeds scan bound",
                ));
            }
            let text = name.to_str().ok_or_else(refused)?;
            if self.cache && depth == 0 && text.eq_ignore_ascii_case(CACHE_TAG_NAME) {
                continue;
            }
            plain(text)?;
            if stand.is_none() {
                cleanup_name(text)?;
            }
            if text.eq_ignore_ascii_case("daemon.lock") || text.eq_ignore_ascii_case(STAND_MARKER) {
                self.contains_daemon_lock = true;
            }
            let child_relative = (links.is_some() || stand.is_some()).then(|| relative.join(&name));
            if let Some((links, relative)) = links.as_deref_mut().zip(child_relative.as_deref())
                && links.visited(relative)
            {
                if is_dir {
                    return Err(hard_links::unverified());
                }
                continue;
            }
            let daemon_lock = depth == 0 && text.eq_ignore_ascii_case("daemon.lock");
            let lock_identity = if daemon_lock {
                // Save the identity, then close the offline handle before
                // reopening the file for exclusive DELETE access. The
                // start/removal event spans this gap and final disposition.
                stand
                    .as_deref_mut()
                    .and_then(|stand| stand.offline.take())
                    .map(|lock| lock.file_identity())
                    .transpose()?
            } else {
                None
            };
            let child = open_tree_entry(directory, &name, is_dir, self.measure)
                .map_err(cleanup_open_error)?;
            if let Some(stand) = stand.as_deref_mut() {
                if child_relative.as_deref() == Some(Path::new("repo/.git"))
                    && let Some(expected) = stand.scratch_git.take()
                {
                    let identity =
                        serde_json::to_string(&eliot_plugin::file_identity(&child).map_err(io)?)
                            .map_err(|_| refused())?;
                    if !is_dir || identity != expected {
                        return Err(stand_identity_changed());
                    }
                }
                let marker = depth == 0 && text.eq_ignore_ascii_case(STAND_MARKER);
                if daemon_lock || marker {
                    let len = cleanup_file_size(&child)?;
                    require_single_cleanup_link(&child)?;
                    let (slot, expected) = if daemon_lock {
                        (&mut stand.daemon_lock, lock_identity)
                    } else {
                        (&mut stand.marker, stand.expected_marker)
                    };
                    if let Some(expected) = expected
                        && eliot_plugin::file_identity(&child).map_err(io)? != expected
                    {
                        return Err(stand_identity_changed());
                    }
                    *slot = Some(child);
                    self.bytes = self.bytes.checked_add(len).ok_or_else(refused)?;
                    continue;
                }
            }
            if is_dir {
                check(&child, true)?;
                self.visit(
                    &child,
                    child_relative.as_deref().unwrap_or(relative),
                    depth + 1,
                    deadline,
                    links.as_deref_mut(),
                    stand.as_deref_mut(),
                )?;
                self.entries.push(CleanupEntry::Plain(child, 0));
            } else {
                let len = cleanup_file_size(&child)?;
                let count = native::links(&child).map_err(cleanup_open_error)?;
                let entry = if count == 1 {
                    CleanupEntry::Plain(child, len)
                } else if let Some((links, relative)) =
                    links.as_deref_mut().zip(child_relative.as_deref())
                {
                    CleanupEntry::CargoLinks(
                        links.pin(child, relative, count, self.scanned, deadline)?,
                        len,
                    )
                } else {
                    return Err(hard_links::refuse_multiple_links());
                };
                self.bytes = self.bytes.checked_add(len).ok_or_else(refused)?;
                self.entries.push(entry);
            }
        }
        Ok(())
    }

    /// Every error after the first attempted disposition is unknown. No retry.
    pub(crate) fn remove(self, cancelled: impl Fn() -> bool) -> Result<u64> {
        let expected_bytes = self.bytes;
        self.remove_inner(cancelled, Some(expected_bytes))
            .map_err(|(error, _)| *error)
    }

    /// Cache reclamation can stop partway through its bounded removal window.
    /// Report only bytes whose names were successfully disposed.
    pub(crate) fn remove_cache(
        self,
        exhausted: impl Fn() -> bool,
    ) -> std::result::Result<u64, (Box<Error>, u64)> {
        if !self.cache {
            return Err((Box::new(refused()), 0));
        }
        self.remove_inner(exhausted, None)
    }

    fn remove_inner(
        mut self,
        exhausted: impl Fn() -> bool,
        success_bytes: Option<u64>,
    ) -> std::result::Result<u64, (Box<Error>, u64)> {
        let mut removed = 0u64;
        for entry in &self.entries {
            if let CleanupEntry::CargoLinks(group, _) = entry
                && let Err(error) = group.validate()
            {
                return Err((Box::new(error), removed));
            }
        }
        for (index, entry) in self.entries.drain(..).enumerate() {
            if exhausted() {
                return Err((
                    Box::new(if index == 0 {
                        Error::new(
                            ErrorCode::Interrupted,
                            "forced shutdown interrupted cleanup before deletion",
                        )
                    } else {
                        Error::new(
                            ErrorCode::Unknown,
                            "forced shutdown interrupted a partial cleanup",
                        )
                    }),
                    removed,
                ));
            }
            match entry {
                CleanupEntry::CargoLinks(group, bytes) => {
                    if let Err(error) = group.remove(&exhausted) {
                        return Err((Box::new(error), removed));
                    }
                    removed = match removed.checked_add(bytes) {
                        Some(total) => total,
                        None => return Err((Box::new(refused()), removed)),
                    };
                }
                CleanupEntry::CacheRoot {
                    tag,
                    tag_bytes,
                    directory,
                } => {
                    if native::delete_cleanup_entry(&tag).is_err() {
                        return Err((
                            Box::new(Error::new(
                                ErrorCode::Unknown,
                                "cache tag could not be removed",
                            )),
                            removed,
                        ));
                    }
                    drop(tag);
                    removed = match removed.checked_add(tag_bytes) {
                        Some(total) => total,
                        None => return Err((Box::new(refused()), removed)),
                    };
                    if directory.metadata().is_err() {
                        return Err((
                            Box::new(Error::new(ErrorCode::Unknown, "partial cleanup; no replay")),
                            removed,
                        ));
                    }
                    if let Err(error) = native::delete_cleanup_entry(&directory) {
                        return Err((
                            Box::new(Error::new(
                                ErrorCode::Unknown,
                                format!("cache root could not be removed: {error}"),
                            )),
                            removed,
                        ));
                    }
                    drop(directory);
                }
                CleanupEntry::Plain(file, bytes) => {
                    let metadata = match file.metadata() {
                        Ok(metadata) => metadata,
                        Err(_) => {
                            return Err((
                                Box::new(Error::new(
                                    ErrorCode::Unknown,
                                    "cleanup validation failed after reservation; no replay",
                                )),
                                removed,
                            ));
                        }
                    };
                    if metadata.is_file() {
                        let links = match native::links(&file) {
                            Ok(links) => links,
                            Err(_) => {
                                return Err((
                                    Box::new(Error::new(
                                        ErrorCode::Unknown,
                                        "cleanup validation failed after reservation; no replay",
                                    )),
                                    removed,
                                ));
                            }
                        };
                        if links != 1 {
                            return Err((
                                Box::new(Error::new(
                                    ErrorCode::Unknown,
                                    "link count changed after preflight; no replay",
                                )),
                                removed,
                            ));
                        }
                    }
                    if let Err(error) = native::delete_cleanup_entry(&file) {
                        return Err((
                            Box::new(Error::new(
                                ErrorCode::Unknown,
                                format!("partial cleanup; no replay: {error}"),
                            )),
                            removed,
                        ));
                    }
                    drop(file);
                    removed = match removed.checked_add(bytes) {
                        Some(total) => total,
                        None => return Err((Box::new(refused()), removed)),
                    };
                }
            }
        }
        Ok(success_bytes.unwrap_or(removed))
    }
}

#[cfg(windows)]
fn open_tree_entry(
    parent: &File,
    name: &std::ffi::OsStr,
    directory: bool,
    measure: bool,
) -> std::io::Result<File> {
    if measure {
        native::open_measure(parent, name, directory)
    } else {
        native::open_cleanup(parent, name, directory)
    }
}

#[cfg(windows)]
fn stand_identity_changed() -> Error {
    Error::new(
        ErrorCode::IdentityChanged,
        "stand directory or ownership entry changed",
    )
}

#[cfg(windows)]
pub(crate) fn remove_cleanup_file(file: File) -> Result<()> {
    require_single_cleanup_link(&file)?;
    native::delete_cleanup_entry(&file)
        .map_err(|error| Error::new(ErrorCode::Unknown, format!("remove pinned file: {error}")))
}

#[cfg(windows)]
pub(crate) fn remove_guarded_cleanup_file(file: File) -> Result<()> {
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
        FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    require_single_cleanup_link(&file)?;
    // Unlink this name on close even while the write guard retains its reader.
    native::delete_with_flags(
        &file,
        FILE_DISPOSITION_FLAG_DELETE
            | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS
            | FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
    )
    .map_err(|error| {
        Error::new(
            ErrorCode::Unknown,
            format!("remove guarded scratch file: {error}"),
        )
    })
}

#[cfg(windows)]
fn cleanup_open_error(error: std::io::Error) -> Error {
    use windows_sys::Win32::Foundation::{ERROR_LOCK_VIOLATION, ERROR_SHARING_VIOLATION};
    if error.raw_os_error().is_some_and(|code| {
        code == ERROR_SHARING_VIOLATION as i32 || code == ERROR_LOCK_VIOLATION as i32
    }) {
        Error::new(
            ErrorCode::Busy,
            "artifact tree has a conflicting Windows handle",
        )
    } else {
        refused()
    }
}

/// Existing directory identity with every ancestor pinned and no links followed.
pub(crate) fn directory_identity(path: &Path) -> Result<String> {
    let directory = Directory::open(path)?;
    serde_json::to_string(&eliot_plugin::file_identity(directory.handle()).map_err(io)?)
        .map_err(|_| refused())
}

fn plain(name: &str) -> Result<()> {
    if name.is_empty()
        || matches!(name, "." | "..")
        || name.ends_with(['.', ' '])
        || name.contains(['/', '\\', ':', '\0'])
        || name.chars().any(char::is_control)
    {
        return Err(refused());
    }
    Ok(())
}

fn check(file: &File, directory: bool) -> Result<()> {
    let metadata = file.metadata().map_err(|_| refused())?;
    if crate::platform::is_reparse_point(&metadata)
        || (directory && !metadata.is_dir())
        || (!directory && !metadata.is_file())
        || (!directory && native::links(file).map_err(|_| refused())? != 1)
    {
        return Err(refused());
    }
    Ok(())
}

#[cfg(windows)]
fn cleanup_name(name: &str) -> Result<()> {
    if protected_cleanup_name(name) {
        return Err(Error::new(
            ErrorCode::ProtectedContent,
            "repository or configuration entry is protected",
        ));
    }
    Ok(())
}

pub const STAND_MARKER: &str = ".eliot-stand.json";
pub(crate) const LINUX_CLEANUP_STAGE_PREFIX: &str = ".eliot-entry-remove-";

pub(crate) fn protected_cleanup_name(name: &str) -> bool {
    if name.starts_with(LINUX_CLEANUP_STAGE_PREFIX) {
        return true;
    }
    [".git", ".config", ".ssh"]
        .into_iter()
        .chain(
            crate::harness_capabilities::profile_environments()
                .flat_map(|native| native.protected_cleanup_names.iter().copied()),
        )
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

#[cfg(windows)]
fn check_cleanup_file(file: &File) -> Result<u64> {
    let len = cleanup_file_size(file)?;
    if file
        .metadata()
        .map_err(|_| refused())?
        .permissions()
        .readonly()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "cleanup refuses read-only files",
        ));
    }
    require_single_cleanup_link(file)?;
    Ok(len)
}

#[cfg(windows)]
fn cleanup_file_size(file: &File) -> Result<u64> {
    let metadata = file.metadata().map_err(|_| refused())?;
    if crate::platform::is_reparse_point(&metadata) || !metadata.is_file() {
        return Err(refused());
    }
    Ok(metadata.len())
}

#[cfg(windows)]
fn require_single_cleanup_link(file: &File) -> Result<()> {
    if native::links(file).map_err(|_| refused())? != 1 {
        return Err(hard_links::refuse_multiple_links());
    }
    Ok(())
}

const MAX_VERIFIED_FILE_BYTES: usize = 256 * 1024;

pub(crate) const CACHE_TAG_NAME: &str = "CACHEDIR.TAG";

pub(crate) fn valid_cache_tag(file: &mut File) -> bool {
    const SIGNATURE: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55";
    let Ok(bytes) = read(file) else {
        return false;
    };
    let newline = bytes.iter().position(|byte| *byte == b'\n');
    let mut first_line = &bytes[..newline.unwrap_or(bytes.len())];
    if newline.is_some() {
        first_line = first_line.strip_suffix(b"\r").unwrap_or(first_line);
    }
    first_line == SIGNATURE
}

/// Bound the read to the verified file handle.
pub(crate) fn read(file: &mut File) -> Result<Vec<u8>> {
    check(file, false)?;
    let before = file.metadata().map_err(io)?;
    file.rewind().map_err(io)?;
    let mut bytes = Vec::new();
    file.take((MAX_VERIFIED_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    let after = file.metadata().map_err(io)?;
    check(file, false)?;
    if bytes.len() > MAX_VERIFIED_FILE_BYTES {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "verified file exceeds 256 KiB read limit",
        ));
    }
    if before.len() != bytes.len() as u64
        || after.len() != before.len()
        || after.modified().ok() != before.modified().ok()
    {
        return Err(conflict());
    }
    Ok(bytes)
}

#[cfg(windows)]
mod native {
    use std::ffi::OsStr;
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle},
    };
    use std::path::Path;
    use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
    use windows_sys::Wdk::Storage::FileSystem::{
        FILE_CREATE, FILE_DELETE_ON_CLOSE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN,
        FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT, NtCreateFile,
    };
    use windows_sys::Win32::Foundation::{
        GENERIC_READ, GENERIC_WRITE, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, UNICODE_STRING,
    };
    use windows_sys::Win32::Storage::FileSystem::*;
    use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

    pub(super) const CLEANUP_SHARE_MODE: u32 = 0;

    pub(super) fn anchor(path: &Path) -> io::Result<File> {
        // GetDriveTypeW return value from Microsoft Learn; the binding's named
        // constant lives in an otherwise unneeded WindowsProgramming feature.
        const DRIVE_REMOTE: u32 = 4;
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        if unsafe { GetDriveTypeW(wide.as_ptr()) } == DRIVE_REMOTE {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "remote script roots are unsupported",
            ));
        }
        OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES | FILE_TRAVERSE | SYNCHRONIZE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    pub(super) fn anchor_shared(path: &Path) -> io::Result<File> {
        const DRIVE_REMOTE: u32 = 4;
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        if unsafe { GetDriveTypeW(wide.as_ptr()) } == DRIVE_REMOTE {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "remote script roots are unsupported",
            ));
        }
        OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES | FILE_TRAVERSE | SYNCHRONIZE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    pub(super) fn open(
        parent: &File,
        name: &OsStr,
        directory: bool,
        create: bool,
    ) -> io::Result<File> {
        open_mode(parent, name, directory, create, false, false)
    }

    pub(super) fn open_cleanup(parent: &File, name: &OsStr, directory: bool) -> io::Result<File> {
        open_mode(parent, name, directory, false, true, false)
    }

    pub(super) fn open_lock(parent: &File, name: &OsStr) -> io::Result<File> {
        open_relative(
            parent,
            name,
            DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            0,
            FILE_CREATE,
            FILE_SYNCHRONOUS_IO_NONALERT
                | FILE_NON_DIRECTORY_FILE
                | FILE_OPEN_REPARSE_POINT
                | FILE_DELETE_ON_CLOSE,
        )
    }

    pub(super) fn open_measure(parent: &File, name: &OsStr, directory: bool) -> io::Result<File> {
        open_mode(parent, name, directory, false, false, true)
    }

    pub(super) fn open_measure_file(parent: &File, name: &OsStr) -> io::Result<File> {
        open_relative(
            parent,
            name,
            GENERIC_READ | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_OPEN,
            FILE_SYNCHRONOUS_IO_NONALERT | FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT,
        )
    }

    pub(super) fn open_cleanup_alias(parent: &File, name: &OsStr) -> io::Result<File> {
        // The exclusive primary guards data access. NTFS allows a delete-only
        // open on a different link when it shares the primary's read access.
        // Omitting delete sharing pins this name against rename and deletion.
        open_relative(
            parent,
            name,
            DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ,
            FILE_OPEN,
            FILE_SYNCHRONOUS_IO_NONALERT | FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT,
        )
    }

    pub(super) fn open_measure_alias(parent: &File, name: &OsStr) -> io::Result<File> {
        open_relative(
            parent,
            name,
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_OPEN,
            FILE_SYNCHRONOUS_IO_NONALERT | FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT,
        )
    }

    pub(super) fn open_hint(parent: &File, path: &OsStr) -> io::Result<File> {
        // The full relative path is resolved by the kernel without reparsing
        // any intermediate component. The caller checks the opened leaf.
        open_relative(
            parent,
            path,
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_OPEN,
            FILE_SYNCHRONOUS_IO_NONALERT | FILE_OPEN_REPARSE_POINT,
        )
    }

    fn open_mode(
        parent: &File,
        name: &OsStr,
        directory: bool,
        create: bool,
        cleanup: bool,
        measure: bool,
    ) -> io::Result<File> {
        let access = if cleanup {
            GENERIC_READ | DELETE | SYNCHRONIZE
        } else if measure {
            if directory {
                FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | FILE_TRAVERSE | SYNCHRONIZE
            } else {
                FILE_READ_ATTRIBUTES | SYNCHRONIZE
            }
        } else if directory {
            FILE_READ_ATTRIBUTES | FILE_TRAVERSE | SYNCHRONIZE
        } else if create {
            GENERIC_READ | GENERIC_WRITE | DELETE | SYNCHRONIZE
        } else {
            GENERIC_READ | SYNCHRONIZE
        };
        // Deny ordinary file writes while read/revision handles remain open;
        // delete sharing is necessary for atomic replacement of an open entry.
        // Cleanup excludes rename/delete and writes until disposition/close.
        let share = if cleanup {
            CLEANUP_SHARE_MODE
        } else if measure {
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE
        } else if directory {
            FILE_SHARE_READ | FILE_SHARE_WRITE
        } else {
            FILE_SHARE_READ | FILE_SHARE_DELETE
        };
        let options = FILE_SYNCHRONOUS_IO_NONALERT
            | FILE_OPEN_REPARSE_POINT
            | if directory {
                FILE_DIRECTORY_FILE
            } else {
                FILE_NON_DIRECTORY_FILE
            };
        open_relative(
            parent,
            name,
            access,
            share,
            if create { FILE_CREATE } else { FILE_OPEN },
            options,
        )
    }

    fn open_relative(
        parent: &File,
        name: &OsStr,
        access: u32,
        share: u32,
        disposition: u32,
        options: u32,
    ) -> io::Result<File> {
        let mut wide: Vec<u16> = name.encode_wide().collect();
        let length =
            u16::try_from(wide.len() * 2).map_err(|_| io::Error::other("name too long"))?;
        let mut string = UNICODE_STRING {
            Length: length,
            MaximumLength: length,
            Buffer: wide.as_mut_ptr(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: parent.as_raw_handle(),
            ObjectName: &mut string,
            Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
            SecurityDescriptor: std::ptr::null_mut(),
            SecurityQualityOfService: std::ptr::null_mut(),
        };
        let mut handle = std::ptr::null_mut();
        let mut status_block: IO_STATUS_BLOCK = unsafe { std::mem::zeroed() };
        // SAFETY: all buffers live through the synchronous call; returned handle
        // has one owner and is converted to File only on NT_SUCCESS.
        let status = unsafe {
            NtCreateFile(
                &mut handle,
                access,
                &attributes,
                &mut status_block,
                std::ptr::null(),
                FILE_ATTRIBUTE_NORMAL,
                share,
                disposition,
                options,
                std::ptr::null(),
                0,
            )
        };
        if status < 0 {
            use windows_sys::Win32::Foundation::{
                STATUS_FILE_LOCK_CONFLICT, STATUS_LOCK_NOT_GRANTED, STATUS_OBJECT_NAME_NOT_FOUND,
                STATUS_OBJECT_PATH_NOT_FOUND,
            };
            if matches!(
                status,
                STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND
            ) {
                return Err(io::Error::from(io::ErrorKind::NotFound));
            }
            if status == windows_sys::Win32::Foundation::STATUS_SHARING_VIOLATION {
                return Err(io::Error::from_raw_os_error(
                    windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32,
                ));
            }
            if matches!(status, STATUS_FILE_LOCK_CONFLICT | STATUS_LOCK_NOT_GRANTED) {
                return Err(io::Error::from_raw_os_error(
                    windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION as i32,
                ));
            }
            return Err(io::Error::other(format!("NtCreateFile status {status:#x}")));
        }
        Ok(unsafe { File::from_raw_handle(handle) })
    }

    fn info(file: &File) -> io::Result<BY_HANDLE_FILE_INFORMATION> {
        let mut info = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(info)
    }
    pub(super) fn links(file: &File) -> io::Result<u64> {
        Ok(info(file)?.nNumberOfLinks as u64)
    }
    pub(super) fn same(a: &File, b: &File) -> io::Result<bool> {
        let a = info(a)?;
        let b = info(b)?;
        Ok((a.dwVolumeSerialNumber, a.nFileIndexHigh, a.nFileIndexLow)
            == (b.dwVolumeSerialNumber, b.nFileIndexHigh, b.nFileIndexLow))
    }
    pub(super) fn replace(parent: &File, temp: &File, _: &str, name: &str) -> io::Result<()> {
        use windows_sys::Wdk::Storage::FileSystem::FILE_RENAME_REPLACE_IF_EXISTS;
        rename_relative(parent, temp, name, FILE_RENAME_REPLACE_IF_EXISTS)
    }
    pub(super) fn publish_new(parent: &File, temp: &File, name: &str) -> io::Result<()> {
        rename_relative(parent, temp, name, 0)
    }
    fn rename_relative(parent: &File, temp: &File, name: &str, flags: u32) -> io::Result<()> {
        use windows_sys::Wdk::Storage::FileSystem::{
            FILE_RENAME_INFORMATION, FILE_RENAME_POSIX_SEMANTICS, FileRenameInformationEx,
            NtSetInformationFile,
        };
        let wide: Vec<u16> = name.encode_utf16().collect();
        let length = std::mem::size_of::<FILE_RENAME_INFORMATION>() + wide.len() * 2;
        // usize backing provides the alignment required by FILE_RENAME_INFORMATION.
        let mut buffer = vec![0usize; length.div_ceil(std::mem::size_of::<usize>())];
        let rename = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        unsafe {
            (*rename).Anonymous.Flags = flags | FILE_RENAME_POSIX_SEMANTICS;
            (*rename).RootDirectory = parent.as_raw_handle();
            (*rename).FileNameLength = (wide.len() * 2) as u32;
            std::ptr::copy_nonoverlapping(
                wide.as_ptr(),
                (*rename).FileName.as_mut_ptr(),
                wide.len(),
            );
            // Use the documented native rename form: the Win32 wrapper on
            // supported hosts can reject a non-null RootDirectory (error 87).
            // There is no pathname fallback.
            let mut status_block: IO_STATUS_BLOCK = std::mem::zeroed();
            let status = NtSetInformationFile(
                temp.as_raw_handle(),
                &mut status_block,
                rename.cast(),
                length as u32,
                FileRenameInformationEx,
            );
            if status < 0 {
                return Err(io::Error::other(format!(
                    "NtSetInformationFile status {status:#x}"
                )));
            }
        }
        Ok(())
    }
    pub(super) fn remove(_: &File, temp: &File, _: &str) {
        let info = FILE_DISPOSITION_INFO { DeleteFile: 1 };
        unsafe {
            SetFileInformationByHandle(
                temp.as_raw_handle(),
                FileDispositionInfo,
                (&info as *const FILE_DISPOSITION_INFO).cast(),
                std::mem::size_of_val(&info) as u32,
            );
        }
    }
    pub(super) fn delete_handle(file: &File) -> io::Result<()> {
        let info = FILE_DISPOSITION_INFO { DeleteFile: 1 };
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileDispositionInfo,
                (&info as *const FILE_DISPOSITION_INFO).cast(),
                std::mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub(super) fn delete_cleanup_entry(file: &File) -> io::Result<()> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || !metadata.permissions().readonly() {
            return delete_handle(file);
        }
        // Apply only to the pinned, owned file being removed. Do not modify
        // persistent attributes during preflight or before disposition.
        delete_with_flags(
            file,
            FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
        )
    }

    pub(super) fn delete_with_flags(
        file: &File,
        flags: FILE_DISPOSITION_INFO_EX_FLAGS,
    ) -> io::Result<()> {
        let info = FILE_DISPOSITION_INFO_EX { Flags: flags };
        // SAFETY: file owns the verified handle and info lives through the call.
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileDispositionInfoEx,
                (&info as *const FILE_DISPOSITION_INFO_EX).cast(),
                std::mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn children(
        file: &File,
        deadline: std::time::Instant,
    ) -> io::Result<Vec<(std::ffi::OsString, bool)>> {
        let mut result = Vec::new();
        let mut restart = true;
        loop {
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::other(
                    "cleanup directory enumeration exceeded its deadline",
                ));
            }
            let mut buffer = vec![0u64; 8192];
            let class = if restart {
                FileIdBothDirectoryRestartInfo
            } else {
                FileIdBothDirectoryInfo
            };
            restart = false;
            if unsafe {
                GetFileInformationByHandleEx(
                    file.as_raw_handle(),
                    class,
                    buffer.as_mut_ptr().cast(),
                    (buffer.len() * 8) as u32,
                )
            } == 0
            {
                let error = io::Error::last_os_error();
                if error.raw_os_error()
                    == Some(windows_sys::Win32::Foundation::ERROR_NO_MORE_FILES as i32)
                {
                    break;
                }
                return Err(error);
            }
            let mut offset = 0usize;
            loop {
                let prefix = std::mem::offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
                if offset + prefix > buffer.len() * 8 {
                    return Err(io::Error::other("directory entry truncated"));
                }
                let entry = unsafe {
                    &*buffer
                        .as_ptr()
                        .cast::<u8>()
                        .add(offset)
                        .cast::<FILE_ID_BOTH_DIR_INFO>()
                };
                let length = entry.FileNameLength as usize;
                if !length.is_multiple_of(2) || offset + prefix + length > buffer.len() * 8 {
                    return Err(io::Error::other("directory name truncated"));
                }
                let name = std::ffi::OsString::from_wide(unsafe {
                    std::slice::from_raw_parts(entry.FileName.as_ptr(), length / 2)
                });
                if name != "." && name != ".." {
                    if entry.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
                        || result.len() >= super::MAX_CLEANUP_TREE_ENTRIES
                    {
                        return Err(io::Error::other("linked or oversized cleanup tree"));
                    }
                    result.push((name, entry.FileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0));
                }
                if entry.NextEntryOffset == 0 {
                    break;
                }
                if entry.NextEntryOffset as usize <= prefix {
                    return Err(io::Error::other("invalid directory entry"));
                }
                offset += entry.NextEntryOffset as usize;
            }
        }
        Ok(result)
    }
    pub(super) fn sync(_: &File) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(unix)]
mod native {
    use std::{
        ffi::{CString, OsStr},
        fs::{File, OpenOptions},
        io,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::{
                ffi::OsStrExt,
                fs::{MetadataExt, OpenOptionsExt},
            },
        },
        path::Path,
    };
    pub(super) fn anchor(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)
    }
    fn name(name: &OsStr) -> io::Result<CString> {
        CString::new(name.as_bytes()).map_err(io::Error::other)
    }
    pub(super) fn open(
        parent: &File,
        raw: &OsStr,
        directory: bool,
        create: bool,
    ) -> io::Result<File> {
        let name = name(raw)?;
        if directory
            && create
            && unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) } != 0
        {
            return Err(io::Error::last_os_error());
        }
        let flags = libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | if directory {
                libc::O_RDONLY | libc::O_DIRECTORY
            } else if create {
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL
            } else {
                libc::O_RDONLY
            };
        let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags, 0o600) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    pub(super) fn links(file: &File) -> io::Result<u64> {
        Ok(file.metadata()?.nlink())
    }
    pub(super) fn same(a: &File, b: &File) -> io::Result<bool> {
        let a = a.metadata()?;
        let b = b.metadata()?;
        Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
    }
    /// Rename a staged replacement out of its private staging directory into
    /// the parent. Both directories live on the same filesystem (the stage
    /// is a child of the parent), so the rename stays atomic.
    pub(super) fn replace_staged(
        parent: &File,
        stage: &File,
        temp: &str,
        target: &str,
    ) -> io::Result<()> {
        let a = name(OsStr::new(temp))?;
        let b = name(OsStr::new(target))?;
        if unsafe {
            libc::renameat(
                stage.as_raw_fd(),
                a.as_ptr(),
                parent.as_raw_fd(),
                b.as_ptr(),
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn publish_staged(
        parent: &File,
        stage: &File,
        temp: &str,
        target: &str,
    ) -> io::Result<()> {
        let source = name(OsStr::new(temp))?;
        let destination = name(OsStr::new(target))?;
        if unsafe {
            libc::linkat(
                stage.as_raw_fd(),
                source.as_ptr(),
                parent.as_raw_fd(),
                destination.as_ptr(),
                0,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::unlinkat(stage.as_raw_fd(), source.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn unlink_file(parent: &File, target: &str) -> io::Result<()> {
        let target = name(OsStr::new(target))?;
        if unsafe { libc::unlinkat(parent.as_raw_fd(), target.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn apply_mode(file: &File, mode: u32) -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(mode))
    }
    /// True when the held staging directory is a private directory owned by
    /// this process: a real directory substituted by another writer between
    /// the staging mkdir and the open (or with widened mode) fails this
    /// check and is never written into. The caller verifies before creating
    /// the staged file inside it.
    pub(super) fn stage_is_private(stage: &File) -> io::Result<bool> {
        let meta = stage.metadata()?;
        Ok(meta.file_type().is_dir()
            && meta.uid() == unsafe { libc::geteuid() }
            && matches!(meta.mode() & 0o7777, 0o700 | 0o2700))
    }
    /// True when `stage_name` under `parent` still names the held staging
    /// directory: same device and inode, still a directory owned by this
    /// process. Call only when the parent is controlled by that owner.
    fn stage_matches(parent: &File, stage_name: &str, stage: &File) -> bool {
        let expected = match stage.metadata() {
            Ok(meta) => meta,
            Err(_) => return false,
        };
        let name = match name(OsStr::new(stage_name)) {
            Ok(name) => name,
            Err(_) => return false,
        };
        let flags = libc::O_RDONLY
            | libc::O_DIRECTORY
            | libc::O_NOFOLLOW
            | libc::O_CLOEXEC
            | libc::O_NONBLOCK;
        let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags, 0) };
        if fd < 0 {
            return false;
        }
        let current = unsafe { File::from_raw_fd(fd) };
        let actual = match current.metadata() {
            Ok(meta) => meta,
            Err(_) => return false,
        };
        actual.file_type().is_dir()
            && actual.dev() == expected.dev()
            && actual.ino() == expected.ino()
            && actual.uid() == unsafe { libc::geteuid() }
    }
    /// Remove a failed staged replacement. Unlinking the staged file through
    /// the held private directory handle is safe even in a shared parent.
    pub(super) fn remove_staged(parent: &File, stage: &File, stage_name: &str, temp: &str) {
        if let Ok(temp_name) = name(OsStr::new(temp)) {
            unsafe {
                libc::unlinkat(stage.as_raw_fd(), temp_name.as_ptr(), 0);
            }
        }
        remove_stage_dir(parent, stage, stage_name);
    }
    /// Remove the (now empty) staging directory after a successful rename,
    /// or an unusable staging directory before any write. A shared parent
    /// can race the identity check and unlink, so leave its empty stage for
    /// owner cleanup.
    pub(super) fn remove_stage_dir(parent: &File, stage: &File, stage_name: &str) {
        let Ok(metadata) = parent.metadata() else {
            return;
        };
        if metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & 0o022 != 0
            || !stage_matches(parent, stage_name, stage)
        {
            return;
        }
        if let Ok(dir_name) = name(OsStr::new(stage_name)) {
            unsafe {
                libc::unlinkat(parent.as_raw_fd(), dir_name.as_ptr(), libc::AT_REMOVEDIR);
            }
        }
    }
    pub(super) fn sync(parent: &File) -> io::Result<()> {
        parent.sync_all()
    }
}

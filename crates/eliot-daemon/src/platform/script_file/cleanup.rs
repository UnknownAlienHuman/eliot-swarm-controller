//! Recursive removal under a pinned directory.

use super::Directory;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const CLEANUP_PLAN_MAX_PREFLIGHT: Duration = Duration::from_secs(15);

/// Runtime scratch can contain independent Git worktrees. Screen it with
/// read-only handles before preparing any removal. The exclusive scan still
/// rejects a protected entry introduced between the two observations.
#[cfg(windows)]
pub(crate) fn runtime_temp_protected(
    parent: std::sync::Arc<Directory>,
    name: &str,
) -> eliot_core::Result<bool> {
    let path = parent.path.join(name);
    if std::fs::symlink_metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
        return Ok(false);
    }
    match super::CleanupTree::open_tree(
        parent,
        &path,
        std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
        true,
        None,
        false,
        super::CleanupTreeAccess::Measure,
        None,
    ) {
        Ok(_) => Ok(false),
        Err(error) if error.code == eliot_core::ErrorCode::ProtectedContent => Ok(true),
        Err(error) => Err(error),
    }
}

/// Pin the whole tree before entering the operator transition. The removal
/// uses only those handles and the remainder of the original scan budget.
#[cfg(windows)]
pub(crate) fn prepare_runtime_temp_removal(
    parent: std::sync::Arc<Directory>,
    name: &str,
    identity: &str,
) -> eliot_core::Result<impl FnOnce() -> eliot_core::Result<()>> {
    use eliot_core::{Error, ErrorCode};
    use std::time::Instant;

    let path = parent.path.join(name);
    let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let absent = |path: &Path| match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) => Err(Error::new(
            ErrorCode::Unavailable,
            "Runtime temporary directory could not be inspected",
        )),
    };
    let tree = if absent(&path)? {
        None
    } else {
        let tree = super::CleanupTree::open(parent, &path, deadline, true)?;
        if tree.creation_identity()? != identity || tree.contains_daemon_lock {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Runtime temporary directory custody changed",
            ));
        }
        Some(tree)
    };
    Ok(move || {
        if let Some(tree) = tree {
            tree.remove(|| Instant::now() >= deadline)?;
        } else if !absent(&path)? {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Runtime temporary directory reappeared",
            ));
        }
        Ok(())
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "Recursive directory removal is centralized in daemon cleanup."
)]
pub(crate) fn remove_dir_all(parent: &Directory, path: &Path) -> std::io::Result<()> {
    let path = parent.direct_child_path(path)?;
    let metadata = std::fs::symlink_metadata(&path)?;
    if !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || crate::platform::is_reparse_point(&metadata)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "recursive cleanup requires a plain directory inside its pinned parent",
        ));
    }
    // The standard recursive remover opens children without following links.
    // Its absolute ancestors are pinned on Windows, and Linux uses the directory fd.
    #[cfg(target_os = "linux")]
    refuse_mount_at_or_under(&path)?;
    std::fs::remove_dir_all(path)
}

/// The standard remover descends into mounted directories and empties them.
/// Refuse a target that is or contains a mount point and leave it in place.
/// A mount made between this read and the removal is outside this check.
#[cfg(target_os = "linux")]
fn refuse_mount_at_or_under(pinned: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStringExt;

    let (Some(parent), Some(name)) = (pinned.parent(), pinned.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    // The pinned parent's current location, in the namespace mountinfo uses.
    let target = std::fs::read_link(parent)?.join(name);
    for line in std::fs::read("/proc/self/mountinfo")?.split(|byte| *byte == b'\n') {
        let Some(field) = line.split(|byte| *byte == b' ').nth(4) else {
            continue;
        };
        let point = PathBuf::from(std::ffi::OsString::from_vec(unescape_mountinfo(field)));
        if point.starts_with(&target) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!(
                    "{} is or contains the mount point {}; recursive removal refused",
                    target.display(),
                    point.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Decode the kernel's octal escapes (`\040` for a space) in a mountinfo path.
#[cfg(target_os = "linux")]
fn unescape_mountinfo(field: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut index = 0;
    while index < field.len() {
        let octal = field
            .get(index + 1..index + 4)
            .filter(|_| field[index] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                decoded.push(byte);
                index += 4;
            }
            None => {
                decoded.push(field[index]);
                index += 1;
            }
        }
    }
    decoded
}

/// Do not treat a checkout, credential store or nested daemon as disposable cache.
#[cfg(target_os = "linux")]
pub(super) fn check_cache_name(name: &std::ffi::OsStr) -> std::io::Result<()> {
    let safe = name.to_str().is_some_and(|name| {
        ["HEAD", "daemon.lock", "owner.token", super::STAND_MARKER]
            .into_iter()
            .all(|protected| !name.eq_ignore_ascii_case(protected))
            && !super::protected_cleanup_name(name)
    });
    if !safe {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "protected cache entry",
        ));
    }
    Ok(())
}

/// Only for an already-qualified cache with no retained writer. A partial
/// removal is safe for cache contents, but is not recorded as complete.
#[cfg(target_os = "linux")]
pub(crate) fn remove_check_cache(
    parent: &Directory,
    key: &str,
    identity: &str,
    deadline: std::time::Instant,
) -> eliot_core::Result<()> {
    let root = parent.local_child(key)?;
    if root.identity()? != identity {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::IdentityChanged,
            "Cargo check target changed before cleanup",
        ));
    }
    let mut remaining = super::measurement::CLEANUP_PREVIEW_ENTRIES;
    remove_cache_children(root.handle(), deadline, &mut remaining, 0).map_err(super::io)?;
    unlink_cache_directory(parent.handle(), key.as_ref(), root.handle(), deadline)
        .map_err(super::io)
}

#[cfg(target_os = "linux")]
fn within_cache_budget(deadline: std::time::Instant) -> std::io::Result<()> {
    if std::time::Instant::now() >= deadline {
        return Err(std::io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn unlink_cache_directory(
    parent: &std::fs::File,
    leaf: &std::ffi::OsStr,
    opened: &std::fs::File,
    deadline: std::time::Instant,
) -> std::io::Result<()> {
    use super::native;
    within_cache_budget(deadline)?;
    let current = native::open_local_directory(parent, leaf)?;
    if !native::same(&current, opened)? {
        return Err(std::io::Error::other("Cargo check cache directory changed"));
    }
    native::unlink_cache_entry(parent, leaf, true)
}

#[cfg(target_os = "linux")]
fn remove_cache_children(
    parent: &std::fs::File,
    deadline: std::time::Instant,
    remaining: &mut usize,
    depth: usize,
) -> std::io::Result<()> {
    use super::native;
    use std::os::fd::AsRawFd;
    within_cache_budget(deadline)?;
    if depth >= super::measurement::MAX_SCAN_DEPTH {
        return Err(std::io::Error::other(
            "Cargo check cache exceeds depth bound",
        ));
    }
    for item in std::fs::read_dir(format!("/proc/self/fd/{}", parent.as_raw_fd()))? {
        within_cache_budget(deadline)?;
        *remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| std::io::Error::other("Cargo check cache exceeds entry bound"))?;
        let item = item?;
        let name = item.file_name();
        check_cache_name(&name)?;
        let kind = item.file_type()?;
        if kind.is_dir() {
            let child = native::open_local_directory(parent, &name)?;
            remove_cache_children(&child, deadline, remaining, depth + 1)?;
            unlink_cache_directory(parent, &name, &child, deadline)?;
        } else if kind.is_file() || kind.is_symlink() {
            native::unlink_cache_entry(parent, &name, false)?;
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "unsupported Cargo check cache entry",
            ));
        }
    }
    Ok(())
}

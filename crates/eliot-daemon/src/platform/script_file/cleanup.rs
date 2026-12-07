//! Recursive removal under a pinned directory.

use super::Directory;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const CLEANUP_PLAN_MAX_PREFLIGHT: Duration = Duration::from_secs(15);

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

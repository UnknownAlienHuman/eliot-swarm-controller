#![allow(
    unsafe_code,
    reason = "Unix private path verification reads the effective UID and account home."
)]
use crate::io_error;
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

/// Resolve the account home independently of the process environment.
pub fn account_home() -> Result<PathBuf> {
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
            ErrorCode::PlatformIo,
            "the account home directory is unavailable",
        ));
    }
    // SAFETY: getpwuid_r returned a NUL-terminated pw_dir inside `buffer`.
    let home = unsafe { std::ffi::CStr::from_ptr(entry.pw_dir) };
    let home = PathBuf::from(std::ffi::OsStr::from_bytes(home.to_bytes()));
    if !home.is_absolute() {
        return Err(Error::new(
            ErrorCode::PlatformIo,
            "the account home directory is not absolute",
        ));
    }
    Ok(home)
}

pub fn effective_uid() -> u32 {
    // SAFETY: geteuid has no pointer arguments or preconditions.
    unsafe { libc::geteuid() }
}

pub fn validate_private_root(path: &Path) -> Result<()> {
    check_path_components(path)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_error("inspect existing data directory", error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
            "data directory must be a real directory, not a symlink or file",
        ));
    }
    require_current_owner(&metadata, "data directory")?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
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
            ErrorCode::UnsafePrivateFile,
            "private data files must be regular files, not symlinks or devices",
        ));
    }
    require_current_owner(&metadata, "private data file")?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            "private data file grants access to group or other users",
        ));
    }
    Ok(())
}

pub fn require_current_owner(metadata: &fs::Metadata, description: &str) -> Result<()> {
    if metadata.uid() == effective_uid() {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::UnsafeDataDir,
            format!(
                "{description} is owned by another user (uid {}, current {}); a directory created with sudo or by another account is refused. Run `sudo chown -R \"$(id -un)\" <dir>` if it is yours, or choose another directory with --data-dir",
                metadata.uid(),
                effective_uid()
            ),
        ))
    }
}

pub fn check_path_components(path: &Path) -> Result<()> {
    let mut current = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => current.push(component.as_os_str()),
            Component::Normal(name) => current.push(name),
            Component::CurDir => continue,
            Component::ParentDir | Component::Prefix(_) => {
                return Err(Error::new(
                    ErrorCode::UnsafeDataDir,
                    "data directory path contains an unsupported component",
                ));
            }
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(Error::new(
                    ErrorCode::UnsafeDataDir,
                    format!(
                        "data directory path may not pass through a symlink: {} is a link; pass the resolved path (`realpath`) with --data-dir or ELIOT_HOME",
                        current.display()
                    ),
                ));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(Error::new(
                    ErrorCode::UnsafeDataDir,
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

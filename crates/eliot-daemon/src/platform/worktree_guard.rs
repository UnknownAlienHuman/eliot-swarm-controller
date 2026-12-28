//! Restore legacy Workspace ACL journals before Git readback. No new fences are created.

#[cfg(not(windows))]
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::path::Path;

#[cfg(windows)]
use crate::common::OrJsonError;

#[cfg(windows)]
#[allow(
    unsafe_code,
    reason = "Windows legacy ACL recovery requires this narrowly scoped handle API."
)]
mod windows {
    use super::*;
    use eliot_core::ErrorCode;
    use eliot_store::MAX_WORKTREE_ACL_JOURNAL_BYTES;
    use serde::Deserialize;
    use std::{
        collections::HashSet,
        fs::{self, File, OpenOptions},
        os::windows::fs::OpenOptionsExt,
        path::{Component, PathBuf},
    };
    use windows_sys::Win32::{
        Foundation::{HLOCAL, LocalFree},
        Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT, SetSecurityInfo},
        Security::{
            DACL_SECURITY_INFORMATION, GetSecurityDescriptorControl, GetSecurityDescriptorDacl,
            IsValidAcl, PROTECTED_DACL_SECURITY_INFORMATION, SE_DACL_PROTECTED,
            UNPROTECTED_DACL_SECURITY_INFORMATION,
        },
        Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_LIST_DIRECTORY,
            FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, READ_CONTROL, SYNCHRONIZE,
            WRITE_DAC,
        },
    };

    const MAX_ENTRIES: usize = 20_000;
    #[derive(Deserialize)]
    struct Journal {
        version: u8,
        root_identity: String,
        acls: Vec<JournalAcl>,
        entries: Vec<JournalEntry>,
    }

    #[derive(Deserialize)]
    struct JournalAcl {
        original_acl: String,
        original_protected: bool,
        fenced_acl: String,
    }

    #[derive(Deserialize)]
    struct JournalEntry {
        relative_path: String,
        identity: String,
        acl_index: usize,
    }

    /// Restore a journal left by restart. Missing entries were removed.
    pub(crate) fn recover(path: &Path, value: &serde_json::Value) -> Result<()> {
        let journal: Journal = serde_json::from_value(value.clone()).or_json_error(
            ErrorCode::SourceIntegrity,
            "worktree ACL journal is invalid",
        )?;
        if serde_json::to_vec(value)
            .map_err(|_| refused("could not serialize the retained ACL journal"))?
            .len()
            > MAX_WORKTREE_ACL_JOURNAL_BYTES
            || journal.version != 1
            || journal.entries.len() > MAX_ENTRIES
            || journal.acls.len() > MAX_ENTRIES
            || journal
                .entries
                .iter()
                .filter(|entry| entry.relative_path == ".")
                .count()
                != 1
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "worktree ACL journal is invalid",
            ));
        }
        if path_is_missing(path) {
            return Ok(());
        }
        let _root = crate::platform::script_file::Directory::open(path)?;
        let mut seen = HashSet::new();
        for entry in &journal.entries {
            if !seen.insert(entry.relative_path.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "worktree ACL journal repeats a directory",
                ));
            }
            let directory = journal_directory(path, &entry.relative_path)?;
            let _directory = match crate::platform::script_file::Directory::open(&directory) {
                Ok(guard) => guard,
                Err(_) if path_is_missing(&directory) => continue,
                Err(error) => return Err(error),
            };
            let handle = match open_directory(&directory) {
                Ok(handle) => handle,
                Err(_) if path_is_missing(&directory) => continue,
                Err(error) => return Err(error),
            };
            if identity(&handle)? != entry.identity
                || (entry.relative_path == "." && entry.identity != journal.root_identity)
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "worktree directory was substituted",
                ));
            }
            let acl = journal.acls.get(entry.acl_index).ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "worktree ACL journal index is invalid",
                )
            })?;
            let original = unhex(&acl.original_acl)?;
            let fenced = unhex(&acl.fenced_acl)?;
            let current = read_acl(&handle)?;
            if current == (original.clone(), acl.original_protected) {
                continue;
            }
            if current == (fenced, acl.original_protected) {
                set_acl(&handle, &original, acl.original_protected)?;
                if read_acl(&handle)? != (original, acl.original_protected) {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "worktree ACL restoration failed",
                    ));
                }
            } else {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "worktree ACL changed unexpectedly",
                ));
            }
        }
        Ok(())
    }

    fn journal_directory(root: &Path, relative: &str) -> Result<PathBuf> {
        if relative == "." {
            return Ok(root.to_owned());
        }
        let mut path = root.to_owned();
        for component in Path::new(relative).components() {
            match component {
                Component::Normal(name) => path.push(name),
                _ => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "worktree ACL path is invalid",
                    ));
                }
            }
        }
        if path.starts_with(root) {
            Ok(path)
        } else {
            Err(Error::new(
                ErrorCode::SourceIntegrity,
                "worktree ACL path escaped root",
            ))
        }
    }

    fn path_is_missing(path: &Path) -> bool {
        matches!(fs::symlink_metadata(path), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
    }

    fn open_directory(path: &Path) -> Result<File> {
        let handle = OpenOptions::new()
            .access_mode(
                FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE | READ_CONTROL | WRITE_DAC,
            )
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|error| io_refused("open directory", error))?;
        let metadata = handle
            .metadata()
            .map_err(|error| io_refused("inspect directory handle", error))?;
        if !metadata.is_dir() || crate::platform::is_reparse_point(&metadata) {
            return Err(refused("directory is a reparse point or has changed type"));
        }
        Ok(handle)
    }

    fn identity(handle: &File) -> Result<String> {
        let identity = eliot_plugin::file_identity(handle)
            .map_err(|error| io_refused("read file identity", error))?;
        serde_json::to_string(&identity).map_err(|_| refused("could not encode file identity"))
    }

    fn read_acl(handle: &File) -> Result<(Vec<u8>, bool)> {
        let mut dacl = std::ptr::null_mut();
        let mut descriptor = std::ptr::null_mut();
        // SAFETY: handle is live and all output pointers refer to writable locals.
        let status = unsafe {
            GetSecurityInfo(
                std::os::windows::io::AsRawHandle::as_raw_handle(handle).cast(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut descriptor,
            )
        };
        if status != 0 {
            return Err(refused(&format!(
                "GetSecurityInfo failed (Win32 error {status})"
            )));
        }
        let result = (|| {
            if dacl.is_null() {
                return Err(refused("directory has a null DACL"));
            }
            let mut present = 0;
            let mut defaulted = 0;
            let mut pointer = std::ptr::null_mut();
            // SAFETY: descriptor and output pointers remain valid for the call.
            if unsafe {
                GetSecurityDescriptorDacl(descriptor, &mut present, &mut pointer, &mut defaulted)
            } == 0
                || present == 0
                || pointer.is_null()
            {
                return Err(refused(
                    "directory security descriptor provided no readable DACL",
                ));
            }
            // SAFETY: pointer is the DACL within the live security descriptor.
            let length = usize::from(unsafe { (*pointer).AclSize });
            if !(8..=u16::MAX as usize).contains(&length) || unsafe { IsValidAcl(pointer) } == 0 {
                return Err(refused("directory DACL is invalid"));
            }
            // SAFETY: IsValidAcl validated the ACL and AclSize bounds the slice.
            let bytes =
                unsafe { std::slice::from_raw_parts(pointer.cast::<u8>(), length).to_vec() };
            let mut control = 0u16;
            let mut revision = 0u32;
            // SAFETY: descriptor is live and control/revision are writable outputs.
            if unsafe { GetSecurityDescriptorControl(descriptor, &mut control, &mut revision) } == 0
            {
                return Err(io_refused(
                    "read security descriptor control flags",
                    std::io::Error::last_os_error(),
                ));
            }
            Ok((bytes, control & SE_DACL_PROTECTED != 0))
        })();
        // SAFETY: descriptor was allocated by GetSecurityInfo above.
        unsafe {
            LocalFree(descriptor as HLOCAL);
        }
        result
    }

    fn set_acl(handle: &File, bytes: &[u8], protected: bool) -> Result<()> {
        let storage = aligned_acl(bytes)?;
        let flags = DACL_SECURITY_INFORMATION
            | if protected {
                PROTECTED_DACL_SECURITY_INFORMATION
            } else {
                UNPROTECTED_DACL_SECURITY_INFORMATION
            };
        // SAFETY: handle is live and storage contains an aligned ACL of matching size.
        let status = unsafe {
            SetSecurityInfo(
                std::os::windows::io::AsRawHandle::as_raw_handle(handle).cast(),
                SE_FILE_OBJECT,
                flags,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                storage.as_ptr().cast(),
                std::ptr::null_mut(),
            )
        };
        if status == 0 {
            Ok(())
        } else {
            Err(refused(&format!(
                "SetSecurityInfo failed (Win32 error {status})"
            )))
        }
    }

    fn aligned_acl(bytes: &[u8]) -> Result<Vec<u32>> {
        if bytes.len() < 8
            || bytes.len() > u16::MAX as usize
            || !bytes.len().is_multiple_of(4)
            || usize::from(u16::from_le_bytes([bytes[2], bytes[3]])) != bytes.len()
        {
            return Err(refused("ACL byte length or alignment is invalid"));
        }
        let words: Vec<u32> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| u32::from_ne_bytes(*chunk))
            .collect();
        // SAFETY: words are 4-byte aligned and the ACL size was validated above.
        if unsafe { IsValidAcl(words.as_ptr().cast()) } == 0 {
            return Err(refused("ACL failed validation before writing"));
        }
        Ok(words)
    }

    fn unhex(text: &str) -> Result<Vec<u8>> {
        if !text.len().is_multiple_of(2) || text.len() > u16::MAX as usize * 2 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "worktree ACL journal is invalid",
            ));
        }
        text.as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| {
                match (
                    (pair[0] as char).to_digit(16),
                    (pair[1] as char).to_digit(16),
                ) {
                    (Some(a), Some(b)) => Ok(((a << 4) | b) as u8),
                    _ => Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "worktree ACL journal is invalid",
                    )),
                }
            })
            .collect()
    }

    fn refused(condition: &str) -> Error {
        Error::new(
            ErrorCode::Busy,
            format!("worktree write fence: {condition}"),
        )
    }

    fn io_refused(operation: &str, error: std::io::Error) -> Error {
        refused(&format!("{operation}: {error}"))
    }
}

#[cfg(windows)]
pub(crate) use windows::recover;

#[cfg(not(windows))]
pub(crate) fn recover(_path: &Path, _value: &serde_json::Value) -> Result<()> {
    Err(Error::new(
        ErrorCode::Unsupported,
        "worktree ACL recovery is unavailable",
    ))
}

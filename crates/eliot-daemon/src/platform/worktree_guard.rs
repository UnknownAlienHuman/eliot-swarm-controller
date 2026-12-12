//! Temporary Windows write fencing for managed worktree removal.

#[cfg(not(windows))]
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::path::Path;

#[cfg(windows)]
use crate::common::OrJsonError;

#[cfg(windows)]
#[allow(
    unsafe_code,
    reason = "Windows worktree admission requires this narrowly scoped handle API."
)]
mod windows {
    use super::*;
    use eliot_core::ErrorCode;
    use eliot_store::MAX_WORKTREE_ACL_JOURNAL_BYTES;
    use serde::{Deserialize, Serialize};
    use std::{
        collections::{BTreeMap, HashSet},
        fs::{self, File, OpenOptions},
        os::windows::fs::OpenOptionsExt,
        path::{Component, PathBuf},
        time::{Duration, Instant},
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
            FILE_ADD_FILE, FILE_ADD_SUBDIRECTORY, FILE_FLAG_BACKUP_SEMANTICS,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES,
            FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, READ_CONTROL, SYNCHRONIZE,
            WRITE_DAC,
        },
    };

    const MAX_ENTRIES: usize = 20_000;
    const MAX_DEPTH: usize = 64;
    const FENCE_TIME: Duration = Duration::from_secs(10);
    const DENY_CREATE_MASK: u32 = FILE_ADD_FILE | FILE_ADD_SUBDIRECTORY;
    const WORLD_DENY_ACE: [u8; 20] = [
        1,
        0,
        20,
        0,
        DENY_CREATE_MASK as u8,
        (DENY_CREATE_MASK >> 8) as u8,
        (DENY_CREATE_MASK >> 16) as u8,
        (DENY_CREATE_MASK >> 24) as u8,
        1,
        1,
        0,
        0,
        0,
        0,
        0,
        1, // SECURITY_WORLD_SID_AUTHORITY, one subauthority
        0,
        0,
        0,
        0, // SECURITY_WORLD_RID
    ];

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct Journal {
        version: u8,
        root_identity: String,
        acls: Vec<JournalAcl>,
        entries: Vec<JournalEntry>,
    }

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct JournalAcl {
        original_acl: String,
        original_protected: bool,
        fenced_acl: String,
    }

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct JournalEntry {
        relative_path: String,
        identity: String,
        acl_index: usize,
    }

    struct DirectoryEntry {
        relative_path: String,
        path: PathBuf,
        handle: File,
        identity: String,
        original_acl: Vec<u8>,
        original_protected: bool,
        fenced_acl: Vec<u8>,
    }

    pub(crate) struct WorktreeWriteGuard {
        root: PathBuf,
        root_identity: String,
        _ancestors: crate::platform::script_file::Directory,
        _parent: File,
        directories: Vec<DirectoryEntry>,
        _files: Vec<File>,
        inventory: Vec<(String, String)>,
        restored: bool,
    }

    impl WorktreeWriteGuard {
        /// Open and snapshot without changing ACLs. Persist journal() before activate().
        pub(crate) fn prepare(path: &Path) -> Result<Self> {
            let deadline = Instant::now() + FENCE_TIME;
            // Pin the original ancestry and open the leaf without following
            // a replacement reparse point.
            let root = path.to_path_buf();
            let parent_path = root
                .parent()
                .ok_or_else(|| refused("worktree has no parent directory"))?;
            let ancestors = crate::platform::script_file::Directory::open(parent_path)?;
            let parent = open_directory(parent_path, false)?;
            let mut guard = Self {
                root: root.clone(),
                root_identity: String::new(),
                _ancestors: ancestors,
                _parent: parent,
                directories: Vec::new(),
                _files: Vec::new(),
                inventory: Vec::new(),
                restored: true,
            };
            guard.visit(&root, String::new(), 0, deadline)?;
            guard.inventory.sort();
            guard.root_identity = guard
                .directories
                .first()
                .ok_or_else(|| refused("worktree root was not captured"))?
                .identity
                .clone();
            Ok(guard)
        }

        pub(crate) fn require_creation_identity(&self, expected: &str) -> Result<()> {
            let root = self
                .directories
                .first()
                .ok_or_else(|| refused("worktree root was not captured"))?;
            let actual =
                crate::platform::script_file::creation_identity(&root.handle, &root.identity)?;
            if actual != expected {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "directory is not the originally created worktree",
                ));
            }
            Ok(())
        }

        /// Bounded snapshot to store in the existing workspace removal outcome.
        pub(crate) fn journal(&self, write_limit: usize) -> Result<serde_json::Value> {
            let mut acl_indexes = BTreeMap::new();
            let mut acls = Vec::new();
            let mut entries = Vec::with_capacity(self.directories.len());
            for entry in &self.directories {
                let key = (entry.original_acl.clone(), entry.original_protected);
                let index = *acl_indexes.entry(key.clone()).or_insert_with(|| {
                    let index = acls.len();
                    acls.push(JournalAcl {
                        original_acl: hex(&key.0),
                        original_protected: key.1,
                        fenced_acl: hex(&entry.fenced_acl),
                    });
                    index
                });
                entries.push(JournalEntry {
                    relative_path: entry.relative_path.clone(),
                    identity: entry.identity.clone(),
                    acl_index: index,
                });
            }
            let journal = Journal {
                version: 1,
                root_identity: self.root_identity.clone(),
                acls,
                entries,
            };
            let value = serde_json::to_value(journal)
                .or_json_error(ErrorCode::Internal, "worktree ACL journal encoding failed")?;
            if serde_json::to_vec(&value)
                .map_err(|_| refused("could not serialize the ACL journal"))?
                .len()
                > write_limit
            {
                return Err(refused(&format!(
                    "ACL journal exceeds {} KiB",
                    write_limit / 1024
                )));
            }
            Ok(value)
        }

        /// Apply deny ACEs only after the caller durably stored journal().
        pub(crate) fn activate(&mut self) -> Result<()> {
            let deadline = Instant::now() + FENCE_TIME;
            for entry in &mut self.directories {
                if Instant::now() >= deadline {
                    return Err(refused("ACL activation exceeded 10 seconds"));
                }
                if identity(&entry.handle)? != entry.identity {
                    return Err(refused("directory identity changed before ACL activation"));
                }
                if read_acl(&entry.handle)?
                    != (entry.original_acl.clone(), entry.original_protected)
                {
                    return Err(refused("directory ACL changed before activation"));
                }
                self.restored = false;
                set_acl(&entry.handle, &entry.fenced_acl, entry.original_protected)?;
                if read_acl(&entry.handle)? != (entry.fenced_acl.clone(), entry.original_protected)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "worktree ACL fence could not be verified",
                    ));
                }
            }
            self.require_same_inventory(deadline)
        }

        pub(crate) fn restore(mut self) -> Result<()> {
            if !self.restored {
                self.restore_all()?;
                self.restored = true;
            }
            Ok(())
        }

        pub(crate) fn require_entry_identity(&self, relative: &str, file: &File) -> Result<()> {
            let actual = identity(file)?;
            if let Ok(index) = self
                .inventory
                .binary_search_by(|(path, _)| path.as_str().cmp(relative))
                && self.inventory[index].1 == actual
            {
                return Ok(());
            }
            Err(Error::new(
                ErrorCode::IdentityChanged,
                "guarded worktree entry changed",
            ))
        }

        /// Keep the live deny ACL until explicit settlement or restart recovery.
        pub(crate) fn leave_active(&mut self) {
            self.restored = true;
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
            let mut handles = Vec::new();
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
                let handle = match open_directory(&directory, true) {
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
                    handles.push(handle);
                } else if current == (fenced, acl.original_protected) {
                    set_acl(&handle, &original, acl.original_protected)?;
                    if read_acl(&handle)? != (original, acl.original_protected) {
                        return Err(Error::new(
                            ErrorCode::Unknown,
                            "worktree ACL restoration failed",
                        ));
                    }
                    handles.push(handle);
                } else {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "worktree ACL changed unexpectedly",
                    ));
                }
            }
            drop(handles);
            Ok(())
        }

        fn visit(
            &mut self,
            directory: &Path,
            relative: String,
            depth: usize,
            deadline: Instant,
        ) -> Result<()> {
            require_inventory_budget(depth, self.inventory.len(), deadline, "preparation")?;
            let handle = open_directory(directory, true)?;
            let object_id = identity(&handle)?;
            let (original_acl, original_protected) = read_acl(&handle)?;
            let fenced_acl = deny_create_acl(&original_acl)?;
            self.inventory.push((relative.clone(), object_id.clone()));
            self.directories.push(DirectoryEntry {
                relative_path: if relative.is_empty() {
                    ".".to_owned()
                } else {
                    relative.clone()
                },
                path: directory.to_owned(),
                handle,
                identity: object_id,
                original_acl,
                original_protected,
                fenced_acl,
            });
            for child in
                fs::read_dir(directory).map_err(|error| io_refused("enumerate directory", error))?
            {
                require_inventory_budget(depth, self.inventory.len(), deadline, "preparation")?;
                let child = child.map_err(|error| io_refused("read directory entry", error))?;
                let name = child
                    .file_name()
                    .into_string()
                    .map_err(|_| refused("directory entry name is not Unicode"))?;
                let child_path = child.path();
                let child_relative = if relative.is_empty() {
                    name
                } else {
                    format!("{relative}/{name}")
                };
                let kind = child
                    .file_type()
                    .map_err(|error| io_refused("read entry type", error))?;
                if kind.is_symlink() {
                    return Err(refused("symbolic link inside the worktree"));
                }
                if kind.is_dir() {
                    self.visit(&child_path, child_relative, depth + 1, deadline)?;
                } else if kind.is_file() {
                    let file = open_file(&child_path)?;
                    self.inventory.push((child_relative, identity(&file)?));
                    self._files.push(file);
                } else {
                    return Err(refused("entry is neither a regular file nor a directory"));
                }
            }
            Ok(())
        }

        fn require_same_inventory(&self, deadline: Instant) -> Result<()> {
            let mut found = Vec::new();
            walk_inventory(&self.root, String::new(), 0, deadline, &mut found)?;
            found.sort();
            if found != self.inventory {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "worktree entries changed while write fencing was installed",
                ));
            }
            Ok(())
        }

        fn restore_all(&mut self) -> Result<()> {
            for entry in self.directories.iter_mut().rev() {
                if path_is_missing(&entry.path) {
                    continue;
                }
                if identity(&entry.handle)? != entry.identity {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "worktree directory was substituted",
                    ));
                }
                let current = read_acl(&entry.handle)?;
                if current == (entry.original_acl.clone(), entry.original_protected) {
                } else if current == (entry.fenced_acl.clone(), entry.original_protected) {
                    set_acl(&entry.handle, &entry.original_acl, entry.original_protected)?;
                    if read_acl(&entry.handle)?
                        != (entry.original_acl.clone(), entry.original_protected)
                    {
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
    }

    impl Drop for WorktreeWriteGuard {
        fn drop(&mut self) {
            if !self.restored {
                let _ = self.restore_all();
            }
        }
    }

    fn walk_inventory(
        directory: &Path,
        relative: String,
        depth: usize,
        deadline: Instant,
        output: &mut Vec<(String, String)>,
    ) -> Result<()> {
        require_inventory_budget(depth, output.len(), deadline, "recheck")?;
        let handle = open_inventory_directory(directory)?;
        output.push((relative.clone(), identity(&handle)?));
        for child in fs::read_dir(directory)
            .map_err(|error| io_refused("enumerate directory for recheck", error))?
        {
            require_inventory_budget(depth, output.len(), deadline, "recheck")?;
            let child =
                child.map_err(|error| io_refused("read directory entry for recheck", error))?;
            let name = child
                .file_name()
                .into_string()
                .map_err(|_| refused("directory entry name is not Unicode"))?;
            let path = child.path();
            let child_relative = if relative.is_empty() {
                name
            } else {
                format!("{relative}/{name}")
            };
            let kind = child
                .file_type()
                .map_err(|error| io_refused("read entry type for recheck", error))?;
            if kind.is_symlink() {
                return Err(refused("symbolic link inside the worktree"));
            }
            if kind.is_dir() {
                walk_inventory(&path, child_relative, depth + 1, deadline, output)?;
            } else if kind.is_file() {
                let file = open_file(&path)?;
                output.push((child_relative, identity(&file)?));
            } else {
                return Err(refused("entry is neither a regular file nor a directory"));
            }
        }
        Ok(())
    }

    fn require_inventory_budget(
        depth: usize,
        entries: usize,
        deadline: Instant,
        phase: &str,
    ) -> Result<()> {
        if depth >= MAX_DEPTH {
            return Err(refused(&format!(
                "{phase} reached directory depth {MAX_DEPTH}"
            )));
        }
        if entries >= MAX_ENTRIES {
            return Err(refused(&format!(
                "{phase} exceeded {MAX_ENTRIES} inventory entries"
            )));
        }
        if Instant::now() >= deadline {
            return Err(refused(&format!(
                "{phase} exceeded the 10-second fence budget"
            )));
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

    fn open_directory(path: &Path, in_tree: bool) -> Result<File> {
        let share = if in_tree {
            FILE_SHARE_READ | FILE_SHARE_DELETE
        } else {
            FILE_SHARE_READ
        };
        let access = FILE_LIST_DIRECTORY
            | FILE_READ_ATTRIBUTES
            | SYNCHRONIZE
            | if in_tree { READ_CONTROL | WRITE_DAC } else { 0 };
        let handle = OpenOptions::new()
            .access_mode(access)
            .share_mode(share)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|error| {
                io_refused(
                    if in_tree {
                        "open directory"
                    } else {
                        "pin parent directory"
                    },
                    error,
                )
            })?;
        let metadata = handle
            .metadata()
            .map_err(|error| io_refused("inspect directory handle", error))?;
        if !metadata.is_dir() || crate::platform::is_reparse_point(&metadata) {
            return Err(refused("directory is a reparse point or has changed type"));
        }
        Ok(handle)
    }

    fn open_inventory_directory(path: &Path) -> Result<File> {
        let handle = OpenOptions::new()
            .access_mode(FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|error| io_refused("open directory for recheck", error))?;
        let metadata = handle
            .metadata()
            .map_err(|error| io_refused("inspect directory handle for recheck", error))?;
        if !metadata.is_dir() || crate::platform::is_reparse_point(&metadata) {
            return Err(refused("directory is a reparse point or has changed type"));
        }
        Ok(handle)
    }

    fn open_file(path: &Path) -> Result<File> {
        let handle = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|error| io_refused("open file without sharing writes", error))?;
        let metadata = handle
            .metadata()
            .map_err(|error| io_refused("inspect file handle", error))?;
        if !metadata.is_file() || crate::platform::is_reparse_point(&metadata) {
            return Err(refused("file is a reparse point or has changed type"));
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

    fn deny_create_acl(old: &[u8]) -> Result<Vec<u8>> {
        if old.len() < 8
            || old
                .len()
                .checked_add(WORLD_DENY_ACE.len())
                .is_none_or(|len| len > u16::MAX as usize)
        {
            return Err(refused("directory DACL cannot fit a deny ACE"));
        }
        let old_size = u16::from_le_bytes([old[2], old[3]]) as usize;
        let old_count = u16::from_le_bytes([old[4], old[5]]);
        if old_size != old.len() || old_count == u16::MAX {
            return Err(refused("directory DACL header cannot accept another ACE"));
        }
        let mut result = Vec::with_capacity(old.len() + WORLD_DENY_ACE.len());
        result.extend_from_slice(&old[..2]);
        result.extend_from_slice(&((old.len() + WORLD_DENY_ACE.len()) as u16).to_le_bytes());
        result.extend_from_slice(&(old_count + 1).to_le_bytes());
        result.extend_from_slice(&old[6..8]);
        result.extend_from_slice(&WORLD_DENY_ACE);
        result.extend_from_slice(&old[8..]);
        Ok(result)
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

    fn hex(bytes: &[u8]) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            out.push(DIGITS[(byte >> 4) as usize] as char);
            out.push(DIGITS[(byte & 15) as usize] as char);
        }
        out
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
pub(crate) use windows::WorktreeWriteGuard;

#[cfg(not(windows))]
pub(crate) struct WorktreeWriteGuard;

#[cfg(not(windows))]
impl WorktreeWriteGuard {
    pub(crate) fn prepare(_path: &Path) -> Result<Self> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "worktree write fencing is unavailable",
        ))
    }

    pub(crate) fn journal(&self, _write_limit: usize) -> Result<serde_json::Value> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "worktree ACL journaling is unavailable",
        ))
    }

    pub(crate) fn activate(&mut self) -> Result<()> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "worktree write fencing is unavailable",
        ))
    }

    pub(crate) fn leave_active(&mut self) {}

    pub(crate) fn restore(self) -> Result<()> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "worktree ACL restoration is unavailable",
        ))
    }

    pub(crate) fn recover(_path: &Path, _value: &serde_json::Value) -> Result<()> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "worktree ACL recovery is unavailable",
        ))
    }
}

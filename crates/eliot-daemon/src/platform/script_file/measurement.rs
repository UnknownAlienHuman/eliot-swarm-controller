//! Bounded directory measurement with identity checks and resumable cursors.

use super::Directory;
use crate::platform::is_reparse_point;
use eliot_plugin::FileIdentity;
#[cfg(unix)]
use std::collections::HashMap;
use std::{
    fs::{self, ReadDir},
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Instant,
};

pub(super) const MAX_SCAN_DEPTH: usize = 128;
pub(super) const CLEANUP_PREVIEW_ENTRIES: usize = 500_000;

pub(crate) fn disk_directory_bytes(
    path: &Path,
    expected_identity: &str,
    deadline: Instant,
) -> Result<u64, &'static str> {
    DirectoryWalk::new(path.to_path_buf())
        .advance(
            Some(expected_identity),
            Some(deadline),
            CLEANUP_PREVIEW_ENTRIES,
        )?
        .ok_or("busy")
}

#[cfg(target_os = "linux")]
pub(crate) fn check_cache_directory_bytes(
    directory: Directory,
    identity: &str,
    deadline: Instant,
) -> Result<u64, &'static str> {
    DirectoryWalk::new(directory.path.clone())
        .advance_inner(
            Some(identity),
            Some(deadline),
            CLEANUP_PREVIEW_ENTRIES,
            Some(directory),
        )?
        .ok_or("busy")
}

pub(crate) fn advisory_directory_bytes(path: &Path, identity: &str) -> Result<u64, &'static str> {
    DirectoryWalk::new(path.to_path_buf())
        .advance(Some(identity), None, CLEANUP_PREVIEW_ENTRIES)?
        .ok_or("busy")
}

pub(crate) struct DirectoryWalk {
    path: PathBuf,
    cursors: Vec<ReadDir>,
    paused_identities: Vec<FileIdentity>,
    bytes: u64,
    #[cfg(unix)]
    root_device: Option<u64>,
    #[cfg(unix)]
    regular_files: HashMap<(u64, u64), (u64, u64, u64)>,
}

impl DirectoryWalk {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            cursors: Vec::new(),
            paused_identities: Vec::new(),
            bytes: 0,
            #[cfg(unix)]
            root_device: None,
            #[cfg(unix)]
            regular_files: HashMap::new(),
        }
    }

    pub(crate) fn advance(
        &mut self,
        expected_identity: Option<&str>,
        deadline: Option<Instant>,
        remaining: usize,
    ) -> Result<Option<u64>, &'static str> {
        self.advance_inner(expected_identity, deadline, remaining, None)
    }

    fn advance_inner(
        &mut self,
        expected_identity: Option<&str>,
        deadline: Option<Instant>,
        mut remaining: usize,
        pinned_cache: Option<Directory>,
    ) -> Result<Option<u64>, &'static str> {
        let check_cache = pinned_cache.is_some();
        if self.cursors.is_empty() {
            let metadata = match &pinned_cache {
                Some(directory) => directory.handle().metadata(),
                None => fs::symlink_metadata(&self.path),
            };
            match metadata {
                Ok(meta) if meta.file_type().is_symlink() || is_reparse_point(&meta) => {
                    return Err("unsafe_path");
                }
                Ok(meta) if !meta.is_dir() => return Err("not_directory"),
                Ok(meta) => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        self.root_device = Some(meta.dev());
                    }
                    #[cfg(not(unix))]
                    let _ = meta;
                }
                Err(error)
                    if error.kind() == ErrorKind::NotFound && expected_identity.is_none() =>
                {
                    return Ok(Some(0));
                }
                Err(_) => return Err("unavailable"),
            }
        }
        let mut directory = match pinned_cache {
            Some(directory) => Ok(directory),
            None if deadline.is_none() => Directory::open_for_measurement(&self.path),
            None => Directory::open(&self.path),
        }
        .map_err(|_| "unavailable")?;
        if self.cursors.is_empty() {
            if let Some(expected) = expected_identity
                && directory.identity().map_err(|_| "unavailable")? != expected
            {
                return Err("identity_changed");
            }
            self.cursors
                .push(directory.entries().map_err(|_| "unavailable")?);
        } else if directory
            .directory_identities(self.cursors.len())
            .map_err(|_| "unavailable")?
            != self.paused_identities
        {
            return Err("unavailable");
        }

        while let Some(entries) = self.cursors.last_mut() {
            if remaining == 0 || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                if expected_identity.is_none() {
                    // Hold iterator cursors between slices and release the ancestor pins.
                    // Resume only if the opened directory chain still has the same identities.
                    self.path.clone_from(&directory.path);
                    self.paused_identities = directory
                        .directory_identities(self.cursors.len())
                        .map_err(|_| "unavailable")?;
                }
                return Ok(None);
            }
            let Some(entry) = entries.next().transpose().map_err(|_| "unavailable")? else {
                self.cursors.pop();
                if !self.cursors.is_empty() {
                    directory.pop_entry_directory();
                }
                continue;
            };
            remaining -= 1;
            #[cfg(target_os = "linux")]
            if check_cache {
                super::cleanup::check_cache_name(&entry.file_name())
                    .map_err(|_| "protected_content")?;
            }
            let metadata = directory
                .entry_metadata(&entry)
                .map_err(|_| "unavailable")?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if Some(metadata.dev()) != self.root_device {
                    if check_cache {
                        return Err("mount_boundary");
                    }
                    continue;
                }
                #[cfg(target_os = "linux")]
                if check_cache
                    && !(metadata.is_dir() || metadata.is_file() || metadata.is_symlink())
                {
                    return Err("protected_content");
                }
            }
            if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && !is_reparse_point(&metadata)
            {
                if (expected_identity.is_none() || check_cache)
                    && self.cursors.len() >= MAX_SCAN_DEPTH
                {
                    return Err("depth_limit");
                }
                #[cfg(windows)]
                let opened = if deadline.is_none() {
                    directory.push_entry_directory_shared(&entry)
                } else {
                    directory.push_entry_directory(&entry)
                };
                #[cfg(target_os = "linux")]
                if check_cache {
                    let name = entry.file_name();
                    let file = super::native::open_local_directory(directory.handle(), &name)
                        .map_err(|_| "unsafe_path")?;
                    directory.chain.push(file);
                    directory.path.push(name);
                    self.cursors
                        .push(directory.entries().map_err(|_| "unavailable")?);
                    continue;
                }
                #[cfg(not(windows))]
                let opened = directory.push_entry_directory(&entry);
                opened.map_err(|_| "unavailable")?;
                self.cursors
                    .push(directory.entries().map_err(|_| "unavailable")?);
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if metadata.is_file() {
                        let key = (metadata.dev(), metadata.ino());
                        let record = self.regular_files.entry(key).or_insert((
                            0,
                            metadata.nlink(),
                            metadata.len(),
                        ));
                        record.0 = record.0.checked_add(1).ok_or("overflow")?;
                    } else {
                        self.bytes = self.bytes.checked_add(metadata.len()).ok_or("overflow")?;
                    }
                }
                #[cfg(not(unix))]
                {
                    self.bytes = self.bytes.checked_add(metadata.len()).ok_or("overflow")?;
                }
            }
        }
        if expected_identity.is_some()
            && deadline.is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Ok(None);
        }
        #[cfg(unix)]
        let bytes =
            self.regular_files
                .values()
                .try_fold(self.bytes, |sum, (seen, links, len)| {
                    if seen == links {
                        sum.checked_add(*len).ok_or("overflow")
                    } else {
                        Ok(sum)
                    }
                })?;
        #[cfg(not(unix))]
        let bytes = self.bytes;
        Ok(Some(bytes))
    }
}

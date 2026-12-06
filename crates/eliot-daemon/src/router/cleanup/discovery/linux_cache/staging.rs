//! Durable, bounded journal for interrupted Linux cache reclamation.
use super::*;
use crate::platform::script_file::{linux_removal_stage, require_private_staging_parent};
use eliot_core::ExecutionScope;
use serde::{Deserialize, Serialize};
use std::ffi::{CStr, CString, OsStr};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;

const ROOT_NAME: &[u8] = b".eliot-entry-remove-caches";
const RECORD_NAME: &CStr = c".eliot-stand.json";
const READY_NAME: &CStr = c"READY";
const MAX_RECORD: usize = 64 * 1024;
const MAX_STAGES: usize = 32;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StageRecord {
    pub(super) checkout: Vec<u8>,
    pub(super) cache: Vec<u8>,
    pub(super) owner: ExecutionScope,
    pub(super) worktree_identity: String,
    pub(super) parent_identity: String,
    pub(super) cache_identity: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VersionedRecord {
    version: u32,
    record: StageRecord,
}

pub(super) struct StageRoot {
    directory: File,
    path: PathBuf,
    identity: String,
    device: u64,
    mount: u64,
}

pub(super) struct Stage {
    pub(super) directory: File,
    pub(super) path: PathBuf,
    pub(super) record: StageRecord,
    root: File,
    root_path: PathBuf,
    name: CString,
    root_identity: String,
    device: u64,
    mount: u64,
}

impl StageRoot {
    pub(super) fn open(worktrees: &Path, create: bool) -> Result<Option<Self>, Error> {
        if !worktrees.is_absolute() {
            return Err(refused("managed worktrees root must be absolute"));
        }
        let parent = match open_absolute(worktrees) {
            Err(error) if error.code == ErrorCode::NotFound && !create => return Ok(None),
            result => result?,
        };
        if !descriptor_at(&parent, worktrees) {
            return Err(refused("managed worktrees root moved during open"));
        }
        require_private_staging_parent(&parent).map_err(io_error)?;
        let (device, mount) = mount_boundary(&parent)?;
        let name = c_name(ROOT_NAME)?;
        let child = match open_dir_at(parent.as_raw_fd(), &name) {
            Ok(child) => child,
            Err(error) if error.code == ErrorCode::NotFound && !create => return Ok(None),
            Err(error) if error.code == ErrorCode::NotFound => {
                crate::platform::script_file::linux_create_private_dir_at(parent.as_raw_fd(), &name)
                    .map_err(io_error)?
            }
            Err(error) => return Err(error),
        };
        ensure_same_mount(&child, device, mount)?;
        if !crate::platform::script_file::private_linux_stage(&child).map_err(io_error)? {
            return Err(refused("cache staging root is not private"));
        }
        child.sync_all().map_err(io_error)?;
        let path = worktrees.join(OsStr::from_bytes(ROOT_NAME));
        if descriptor_path(&child).map_err(io_error)? != path {
            return Err(refused("cache staging root moved during open"));
        }
        Ok(Some(Self {
            identity: identity(&child)?,
            directory: child,
            path,
            device,
            mount,
        }))
    }

    pub(super) fn create(&self, record: StageRecord) -> Result<Stage, Error> {
        validate_record(&record)?;
        self.confirm_root()?;
        if self.entries()?.len() >= MAX_STAGES {
            return Err(refused("cache recovery journal is full"));
        }
        let bytes = encode(&record)?;
        let serialized = CString::new(bytes).map_err(|_| refused("invalid cache stage record"))?;
        let (name, directory) =
            linux_removal_stage(self.directory.as_raw_fd(), &serialized).map_err(io_error)?;
        ensure_same_mount(&directory, self.device, self.mount)?;
        let path = self.path.join(OsStr::from_bytes(name.as_bytes()));
        let stage = Stage {
            directory,
            path,
            record,
            root: self.directory.try_clone().map_err(io_error)?,
            root_path: self.path.clone(),
            name,
            root_identity: self.identity.clone(),
            device: self.device,
            mount: self.mount,
        };
        stage.confirm_location()?;
        Ok(stage)
    }

    pub(super) fn entries(&self) -> Result<Vec<CString>, Error> {
        self.confirm_root()?;
        let mut names = Vec::new();
        for entry in entries_at(&self.directory)? {
            let entry = entry.map_err(io_error)?;
            let raw = entry.file_name().into_vec();
            if !valid_stage_name(&raw) {
                return Err(refused("cache staging root contains an unknown entry"));
            }
            names.push(c_name(&raw)?);
            if names.len() > MAX_STAGES {
                return Err(refused("cache recovery journal exceeds its bound"));
            }
        }
        names.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        Ok(names)
    }

    pub(super) fn read(&self, name: &CStr) -> Result<Stage, Error> {
        self.confirm_root()?;
        if !valid_stage_name(name.to_bytes()) {
            return Err(refused("invalid cache stage name"));
        }
        let directory = open_dir_at(self.directory.as_raw_fd(), name)?;
        ensure_same_mount(&directory, self.device, self.mount)?;
        if !private_linux_stage(&directory).map_err(io_error)? {
            return Err(refused("cache recovery stage is not private"));
        }
        let stage_path = self.path.join(OsStr::from_bytes(name.to_bytes()));
        if descriptor_path(&directory).map_err(io_error)? != stage_path {
            return Err(refused("cache stage moved during read"));
        }
        let raw = read_at(&directory, RECORD_NAME, MAX_RECORD)?;
        let envelope: VersionedRecord =
            serde_json::from_slice(&raw).map_err(|_| refused("cache stage record is malformed"))?;
        if envelope.version != 1 {
            return Err(refused("unsupported cache stage record version"));
        }
        validate_record(&envelope.record)?;
        let stage = Stage {
            directory,
            path: stage_path,
            record: envelope.record,
            root: self.directory.try_clone().map_err(io_error)?,
            root_path: self.path.clone(),
            name: CString::new(name.to_bytes()).map_err(|_| refused("invalid cache stage name"))?,
            root_identity: self.identity.clone(),
            device: self.device,
            mount: self.mount,
        };
        stage.confirm_location()?;
        Ok(stage)
    }

    pub(super) fn clear_abandoned_reservation(&self, name: &CStr) -> Result<bool, Error> {
        self.confirm_root()?;
        if !valid_stage_name(name.to_bytes()) {
            return Ok(false);
        }
        let directory = open_dir_at(self.directory.as_raw_fd(), name)?;
        ensure_same_mount(&directory, self.device, self.mount)?;
        if !private_linux_stage(&directory).map_err(io_error)?
            || !descriptor_at(
                &directory,
                &self.path.join(OsStr::from_bytes(name.to_bytes())),
            )
            || entries_at(&directory)?.next().is_some()
        {
            return Ok(false);
        }
        linux_remove_stage(self.directory.as_raw_fd(), name, &directory).map_err(io_error)?;
        self.directory.sync_all().map_err(io_error)?;
        Ok(true)
    }

    fn confirm_root(&self) -> Result<(), Error> {
        if identity(&self.directory)? != self.identity
            || descriptor_path(&self.directory).map_err(io_error)? != self.path
        {
            return Err(refused("cache staging root changed"));
        }
        ensure_same_mount(&self.directory, self.device, self.mount)
    }
}

impl Stage {
    pub(super) fn confirm_location(&self) -> Result<(), Error> {
        if identity(&self.root).map_err(|_| refused("cache staging root changed"))?
            != self.root_identity
            || descriptor_path(&self.root).map_err(io_error)? != self.root_path
            || descriptor_path(&self.directory).map_err(io_error)? != self.path
        {
            return Err(refused("cache stage moved from its recorded location"));
        }
        ensure_same_mount(&self.directory, self.device, self.mount)
    }

    pub(super) fn seal(&self) -> Result<(), Error> {
        self.confirm_location()?;
        let ready = crate::platform::script_file::linux_create_exclusive_file_at(
            self.directory.as_raw_fd(),
            READY_NAME,
        )
        .map_err(io_error)?;
        ready.sync_all().map_err(io_error)?;
        self.directory.sync_all().map_err(io_error)?;
        self.confirm_location()
    }

    pub(super) fn sealed(&self) -> Result<bool, Error> {
        self.confirm_location()?;
        match read_at(&self.directory, READY_NAME, 16) {
            Ok(bytes) if bytes.is_empty() => Ok(true),
            Ok(_) => Err(refused("cache stage seal is unknown")),
            Err(error) if error.code == ErrorCode::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn clear(&self) -> Result<(), Error> {
        self.confirm_location()?;
        match super::stat_at_raw(self.directory.as_raw_fd(), c"entry") {
            Ok(_) => return Err(refused("cache stage still contains an entry")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error(error)),
        }
        if read_at(&self.directory, RECORD_NAME, MAX_RECORD)? != encode(&self.record)? {
            return Err(refused("cache stage journal record changed"));
        }
        for child in entries_at(&self.directory)? {
            let child = child.map_err(io_error)?;
            let name = child.file_name();
            let raw = name.as_bytes();
            if raw != RECORD_NAME.to_bytes() && raw != READY_NAME.to_bytes() && raw != b"entry" {
                return Err(refused("cache stage contains an unknown entry"));
            }
            if raw == b"entry" {
                return Err(refused("cache stage still contains an entry"));
            }
        }
        // Only remove the journal's known files. Any unknown child makes rmdir fail and is preserved.
        match super::stat_at_raw(self.directory.as_raw_fd(), READY_NAME) {
            Ok(_) if read_at(&self.directory, READY_NAME, 16)?.is_empty() => {
                crate::platform::script_file::linux_unlink_at(
                    self.directory.as_raw_fd(),
                    READY_NAME,
                    false,
                )
                .map_err(io_error)?;
            }
            Ok(_) => return Err(refused("cache stage seal is unknown")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error(error)),
        }
        self.directory.sync_all().map_err(io_error)?;
        crate::platform::script_file::linux_clear_stage_fence(
            self.root.as_raw_fd(),
            &self.name,
            &self.directory,
        )
        .map_err(io_error)
    }
}

fn encode(record: &StageRecord) -> Result<Vec<u8>, Error> {
    let bytes = serde_json::to_vec(&VersionedRecord {
        version: 1,
        record: record.clone(),
    })
    .map_err(|_| refused("cache stage record cannot be encoded"))?;
    if bytes.len() > MAX_RECORD {
        return Err(refused("cache stage record exceeds its bound"));
    }
    Ok(bytes)
}

fn validate_record(record: &StageRecord) -> Result<(), Error> {
    for path in [&record.checkout, &record.cache] {
        if path.is_empty()
            || path.len() > 16 * 1024
            || path.contains(&0)
            || path[0] == b'/'
            || path.split(|b| *b == b'/').any(|part| {
                part.is_empty()
                    || part == b"."
                    || part == b".."
                    || part.starts_with(
                        crate::platform::script_file::LINUX_CLEANUP_STAGE_PREFIX.as_bytes(),
                    )
            })
        {
            return Err(refused(
                "cache stage record contains an unsafe relative path",
            ));
        }
    }
    record
        .owner
        .validate()
        .map_err(|_| refused("cache stage owner is invalid"))?;
    for identity in [
        &record.worktree_identity,
        &record.parent_identity,
        &record.cache_identity,
    ] {
        if identity.is_empty() || identity.len() > 4096 {
            return Err(refused("cache stage identity is invalid"));
        }
    }
    Ok(())
}

fn read_at(directory: &File, name: &CStr, limit: usize) -> Result<Vec<u8>, Error> {
    let file = crate::platform::script_file::linux_open_file_at(directory.as_raw_fd(), name)
        .map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    let (device, mount) = mount_boundary(directory)?;
    ensure_same_mount(&file, device, mount)?;
    if !metadata.is_file()
        || metadata.nlink() != 1
        || metadata.mode() & 0o7777 != 0o600
        || metadata.uid() != directory.metadata().map_err(io_error)?.uid()
        || metadata.len() > limit as u64
    {
        return Err(refused("cache stage journal file is invalid"));
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() > limit {
        return Err(refused("cache stage journal file exceeds its bound"));
    }
    Ok(bytes)
}

fn entries_at(directory: &File) -> Result<std::fs::ReadDir, Error> {
    std::fs::read_dir(format!("/proc/self/fd/{}", directory.as_raw_fd())).map_err(io_error)
}

pub(super) fn valid_stage_name(name: &[u8]) -> bool {
    name.strip_prefix(crate::platform::script_file::LINUX_CLEANUP_STAGE_PREFIX.as_bytes())
        .and_then(|suffix| std::str::from_utf8(suffix).ok())
        .and_then(|suffix| suffix.parse::<ulid::Ulid>().ok().map(|id| (suffix, id)))
        .is_some_and(|(suffix, id)| id.to_string() == suffix)
}

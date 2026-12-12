//! One receipt plus an existing OS file lock per exact extension config.

use super::instance::Receipt;
use eliot_client::data_dir::{read_private_bytes, validate_private_file, validate_private_root};
use eliot_core::{Error, ErrorCode, Result};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Write},
    path::{Path, PathBuf},
};

const RECEIPT_LIMIT: usize = 32 * 1024;

pub struct State {
    root: PathBuf,
    receipt: PathBuf,
    _lock: File,
}

fn io_failure(action: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

fn uncertain() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "local model receipt is uncertain; read it before another launch",
    )
}

#[cfg(unix)]
fn private_new(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
}

#[cfg(windows)]
fn private_new(path: &Path) -> io::Result<File> {
    eliot_client::platform::windows::create_private_file_new(path)
}

fn read_receipt(path: &Path) -> Result<Option<Receipt>> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_failure("inspect local model receipt", error)),
        Ok(_) => serde_json::from_slice(&read_private_bytes(path, RECEIPT_LIMIT)?)
            .map_err(|_| uncertain()),
    }
}

impl State {
    pub fn lock(owner_root: &Path, config: &Path) -> Result<Self> {
        if !owner_root.is_absolute()
            || !config.is_absolute()
            || !eliot_client::inherited_local_owner_context()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "local model ownership requires a local Owner and explicit paths",
            ));
        }
        let root = eliot_client::DataDir::open_existing(owner_root)?.into_path();
        let config = config
            .canonicalize()
            .map_err(|e| io_failure("resolve local model config", e))?;
        let scope = eliot_client::identity_data_scope(&config);
        let lock_path = root.join(format!("local-model-{scope}.lock"));
        let file = match private_new(&lock_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                validate_private_file(&lock_path)?;
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&lock_path)
                    .map_err(|e| io_failure("open local model lock", e))?
            }
            Err(e) => return Err(io_failure("create local model lock", e)),
        };
        validate_private_file(&lock_path)?;
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Error::new(
                ErrorCode::Busy,
                "another local model operation holds this config",
            ),
            TryLockError::Error(e) => io_failure("lock local model config", e),
        })?;
        let receipt = root.join(format!("local-model-{scope}.json"));
        Ok(Self {
            root,
            receipt,
            _lock: file,
        })
    }

    pub fn read(&self) -> Result<Option<Receipt>> {
        read_receipt(&self.receipt)
    }

    /// Keep the lock through filesystem publication and the ensuing OS action.
    /// A write error after replacement is never "unchanged".
    pub fn replace(&self, expected: Option<&Receipt>, next: Option<&Receipt>) -> Result<()> {
        validate_private_root(&self.root)?;
        if self.read()?.as_ref() != expected {
            return Err(uncertain());
        }
        let data = serde_json::to_vec(&next).map_err(|_| uncertain())?;
        if data.len() > RECEIPT_LIMIT {
            return Err(Error::new(
                ErrorCode::Invalid,
                "local model receipt exceeds its stored size bound",
            ));
        }
        let path = self
            .root
            .join(format!(".local-model-{}.tmp", ulid::Ulid::generate()));
        let mut temporary =
            private_new(&path).map_err(|e| io_failure("create local model receipt", e))?;
        let prepare = validate_private_file(&path).and_then(|()| {
            temporary
                .write_all(&data)
                .and_then(|()| temporary.sync_all())
                .map_err(|e| io_failure("sync local model receipt", e))
        });
        drop(temporary);
        if let Err(error) = prepare {
            let _ = fs::remove_file(path);
            return Err(error);
        }
        #[cfg(windows)]
        let replaced = eliot_client::platform::windows::replace_file_once(&path, &self.receipt);
        #[cfg(unix)]
        let replaced = fs::rename(&path, &self.receipt);
        if replaced.is_err() {
            let _ = fs::remove_file(path);
            return Err(uncertain());
        }
        #[cfg(unix)]
        File::open(&self.root)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| uncertain())?;
        validate_private_file(&self.receipt).map_err(|_| uncertain())
    }
}

/// A diagnostic snapshot only. No lock file is created and no lifecycle
/// authority is gained from log contents or an unconfirmed receipt.
pub fn owned_log_tail(
    root: &Path,
    config: &Path,
    log_dir: &Path,
    lines: usize,
) -> Result<Option<String>> {
    use std::io::{Read, Seek, SeekFrom};
    if !root.is_absolute()
        || !config.is_absolute()
        || !eliot_client::inherited_local_owner_context()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "local model log requires the Owner's explicit paths",
        ));
    }
    let root = eliot_client::DataDir::open_existing(root)?;
    let canonical = config
        .canonicalize()
        .map_err(|e| io_failure("resolve local model config", e))?;
    let name = format!(
        "local-model-{}.json",
        eliot_client::identity_data_scope(&canonical)
    );
    let receipt = root.path().join(name);
    let Some(record) = read_receipt(&receipt)? else {
        return Ok(None);
    };
    validate_private_root(log_dir)?;
    let log = log_dir.join(format!("serve-{}.log", record.launch()?));
    validate_private_file(&log)?;
    let mut file = File::open(&log).map_err(|e| io_failure("open owned Basalt log", e))?;
    let len = file
        .metadata()
        .map_err(|e| io_failure("inspect owned Basalt log", e))?
        .len();
    let mut data = Vec::new();
    const LIMIT: u64 = 16 * 1024;
    file.seek(SeekFrom::Start(len.saturating_sub(LIMIT)))
        .and_then(|_| file.take(LIMIT).read_to_end(&mut data))
        .map_err(|e| io_failure("read bounded Basalt log tail", e))?;
    let text = String::from_utf8_lossy(&data);
    let rows = text.lines().collect::<Vec<_>>();
    Ok(Some(
        rows[rows.len().saturating_sub(lines.min(200))..].join("\n"),
    ))
}

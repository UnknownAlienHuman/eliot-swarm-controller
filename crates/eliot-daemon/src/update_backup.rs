//! The updater owns one offline SQLite copy. Daemon startup never opens it.
use crate::platform::data_dir::{
    DataDir, read_private_bytes, replace_file_atomically, sync_directory, validate_private_file,
};
use eliot_client::data_dir::SUPERVISOR_IMAGE;
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::Store;
use std::{
    fs,
    path::{Path, PathBuf},
};

pub const BACKUP: &str = "eliot.db.backup";

pub fn backup_store(root: &Path) -> Result<()> {
    let _lock = crate::operator::lock_offline(root)?;
    copy_update_store(root, &root.join(BACKUP))
}

pub fn copy_update_store(root: &Path, backup: &Path) -> Result<()> {
    if backup.exists() {
        validate_private_file(backup)?;
    } else {
        crate::platform::data_dir::create_new_private_file(backup)
            .map_err(|e| Error::new(ErrorCode::PlatformIo, format!("create Store backup: {e}")))?;
    }
    Store::copy_database(&root.join("eliot.db"), backup)
}

pub fn restore_store(root: &Path) -> Result<()> {
    let _lock = crate::operator::lock_offline(root)?;
    Store::copy_database(&root.join(BACKUP), &root.join("eliot.db"))
}

pub fn check_update_store_copy(path: &Path) -> Result<()> {
    if !path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(".eliot.db.update-") && name.ends_with(".tmp"))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Expected a disposable Store copy",
        ));
    }
    validate_private_file(path)?;
    let store = Store::open(path)?;
    store.high_water()?;
    store.list_agents(None, 1)?;
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SupervisorImage {
    pub id: String,
    pub binary: PathBuf,
    pub sha256: String,
}

impl DataDir {
    pub fn supervisor_installed(&self) -> Result<bool> {
        self.path()
            .join(SUPERVISOR_IMAGE)
            .try_exists()
            .map_err(|e| Error::new(ErrorCode::PlatformIo, e.to_string()))
    }

    pub fn select_supervisor_image(&self, binary: &Path, sha256: &str) -> Result<()> {
        let image = SupervisorImage {
            id: ulid::Ulid::generate().to_string(),
            binary: binary.into(),
            sha256: sha256.into(),
        };
        let bytes = serde_json::to_vec(&image)
            .map_err(|e| Error::new(ErrorCode::Invalid, e.to_string()))?;
        replace_file_atomically(self.path(), SUPERVISOR_IMAGE, &bytes, true)
    }

    pub fn remove_supervisor_image(&self) -> Result<()> {
        if self.supervisor_installed()? {
            fs::remove_file(self.path().join(SUPERVISOR_IMAGE))
                .map_err(|error| Error::new(ErrorCode::PlatformIo, error.to_string()))?;
            sync_directory(self.path())?;
        }
        Ok(())
    }

    pub fn supervisor_image(&self) -> Result<SupervisorImage> {
        let root = self.path();
        let bytes = read_private_bytes(&root.join(SUPERVISOR_IMAGE), 128 * 1024)?;
        let image: SupervisorImage = serde_json::from_slice(&bytes)
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid supervisor image selection"))?;
        eliot_core::parse_mutation_id(&image.id)?;
        if !image.binary.is_absolute()
            || image.binary.parent().is_none()
            || !eliot_core::is_lowercase_hex(&image.sha256, 64)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid supervised release identity",
            ));
        }
        Ok(image)
    }
}

//! Stand directories are temporary private data roots, not retained artifacts.

use crate::platform::script_file::cleanup::remove_dir_all;
use eliot_core::{Error, ErrorCode, Result};
use std::fs;
use std::path::Path;

use crate::platform::script_file::STAND_MARKER;

pub fn check_stand(root: &Path) -> Result<()> {
    crate::platform::data_dir::check_directory_chain(root)?;
    let marker = root.join(STAND_MARKER);
    let meta = marker.symlink_metadata().map_err(io_error)?;
    if meta.is_file()
        && !crate::platform::is_reparse_point(&meta)
        && let Ok(record) =
            serde_json::from_slice::<serde_json::Value>(&fs::read(marker).map_err(io_error)?)
        && let Some(path) = record["root"].as_str()
        && eliot_client::identity_data_dirs_equal(root, Path::new(path))
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::NotAllowed,
        "not a Swarm stand directory",
    ))
}

/// Remove the marked private directory without traversing links.
pub fn remove_stand(root: &Path) -> Result<()> {
    check_stand(root)?;
    let parent = root
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "missing stand parent"))?;
    remove_dir_all(parent, root).map_err(io_error)
}

fn io_error(error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("remove stand: {error}"))
}

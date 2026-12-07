//! Private data directory initialization.

use eliot_core::Result;
use std::path::{Path, PathBuf};

/// Explicitly create or validate a user-selected private data directory.
///
/// Passing a fresh path is the safe remedy for an unsafe default root. This
/// never repairs, copies, or weakens the checks on an existing directory.
pub fn ensure_private_data_dir(path: impl AsRef<Path>) -> Result<PathBuf> {
    crate::platform::data_dir::ensure_private_data_dir(path)
}

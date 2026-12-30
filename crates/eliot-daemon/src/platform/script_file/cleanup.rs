//! Filesystem cleanup beneath an owned Swarm directory.

use std::path::Path;

/// Descend only through plain directories. Do not canonicalize through links.
#[expect(
    clippy::disallowed_methods,
    reason = "Recursive removal is centralized here and std does not follow child links."
)]
pub(crate) fn remove_dir_all(root: impl AsRef<Path>, path: &Path) -> std::io::Result<()> {
    let root = root.as_ref();
    let denied = || std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    let relative = path.strip_prefix(root).map_err(|_| denied())?;
    let mut cursor = root.to_path_buf();
    let plain = |p: &Path| -> std::io::Result<()> {
        let metadata = p.symlink_metadata()?;
        if !metadata.is_dir() || crate::platform::is_reparse_point(&metadata) {
            return Err(denied());
        }
        Ok(())
    };
    for ancestor in root.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        plain(ancestor)?;
    }
    if relative.as_os_str().is_empty() {
        return Err(denied());
    }
    for part in relative.components() {
        let std::path::Component::Normal(name) = part else {
            return Err(denied());
        };
        cursor.push(name);
        plain(&cursor)?;
    }
    std::fs::remove_dir_all(path)
}

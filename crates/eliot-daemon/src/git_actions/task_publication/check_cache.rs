//! Private check checkout cache maintenance.
use super::*;

fn check_cargo_root(root: &Path) -> Result<PathBuf> {
    let root = canonical_root(
        root.to_str()
            .ok_or_else(|| not_allowed("Check data directory is not UTF-8"))?,
    )?;
    Ok(root.join("task-check-target"))
}

pub(crate) fn check_cargo_target(root: &Path, key: &str) -> Result<PathBuf> {
    if !eliot_core::is_lowercase_hex(key, 64) {
        return Err(not_allowed("Cargo check target key is invalid"));
    }
    Ok(check_cargo_root(root)?.join(key))
}

pub(crate) fn prepare_check_cargo_target(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .expect("the check Cargo target is a child of its cache root");
    ensure_private_root(parent)?;
    ensure_private_root(path)
}

pub(crate) fn cleanup_check_checkout(root: &Path, job_id: &str) -> Result<()> {
    let path = private_view_path(root, job_id)?;
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(unavailable(
                "Check scratch directory identity is unavailable",
            ));
        }
        Ok(_) => {}
    }
    let parent = path.parent().expect("the check job has an owned parent");
    validate_private_root(parent)?;
    validate_private_root(&path)?;
    remove_dir_all(&Directory::open(parent)?, &path)
        .map_err(|_| unavailable("Check checkout and temporary directory could not be removed"))
}

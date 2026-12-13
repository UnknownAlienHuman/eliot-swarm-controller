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

/// Resume direct-entry discovery for explicit maintenance. This cursor is
/// advisory only; every mutation reopens and qualifies its root independently.
#[cfg(any(windows, target_os = "linux"))]
#[derive(Default)]
pub(crate) struct CheckCargoTargets {
    cursor: Option<(String, fs::ReadDir)>,
}

#[cfg(any(windows, target_os = "linux"))]
impl CheckCargoTargets {
    pub(crate) fn next(
        &mut self,
        root: &Path,
        deadline: std::time::Instant,
        remaining: &mut usize,
    ) -> Result<Option<(String, String)>> {
        let root = check_cargo_root(root)?;
        match fs::symlink_metadata(&root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.cursor = None;
                return Ok(None);
            }
            Err(_) => return Err(unavailable("Cargo check cache root is unavailable")),
            Ok(_) => validate_private_root(&root)?,
        }
        #[cfg(windows)]
        let root = Directory::open_for_measurement(&root)?;
        #[cfg(target_os = "linux")]
        let root = open_linux_check_cargo_root(&root)?;
        let identity = root.identity()?;
        if self
            .cursor
            .as_ref()
            .is_none_or(|(prior, _)| *prior != identity)
        {
            let entries = root
                .entries()
                .map_err(|_| unavailable("Cargo check cache inventory is unavailable"))?;
            self.cursor = Some((identity.clone(), entries));
        }
        let (_, entries) = self.cursor.as_mut().expect("Cargo cache inventory is open");
        while *remaining > 0 && std::time::Instant::now() < deadline {
            let Some(entry) = entries.next() else {
                self.cursor = None;
                break;
            };
            *remaining -= 1;
            let Ok(entry) = entry else { continue };
            if let Ok(key) = entry.file_name().into_string()
                && eliot_core::is_lowercase_hex(&key, 64)
            {
                return Ok(Some((key, identity)));
            }
        }
        Ok(None)
    }
}

pub(crate) fn prepare_check_cargo_target(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .expect("the check Cargo target is a child of its cache root");
    ensure_private_root(parent)?;
    ensure_private_root(path)
}

#[cfg(target_os = "linux")]
fn open_linux_check_cargo_root(root: &Path) -> Result<Directory> {
    let parent = root.parent().expect("cache root has its data directory");
    Directory::open(parent)?.local_child("task-check-target")
}

/// Called under exclusive cache custody, with no unsettled CheckRun writer.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn maintain_check_cargo_target(
    path: &Path,
    expected_root: &str,
    deadline: std::time::Instant,
) -> Result<()> {
    if std::time::Instant::now() >= deadline {
        return Ok(());
    }
    let parent = path
        .parent()
        .expect("the check Cargo target is a child of its cache root");
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable("Cargo check target identity is unavailable")),
        Ok(_) => {
            validate_private_root(parent)?;
            validate_private_root(path)?;
        }
    }
    #[cfg(target_os = "linux")]
    let parent = open_linux_check_cargo_root(parent)?;
    #[cfg(windows)]
    let parent = Directory::open(parent)?;
    if parent.identity()? != expected_root {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Cargo check cache root changed",
        ));
    }
    #[cfg(target_os = "linux")]
    let key = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|key| eliot_core::is_lowercase_hex(key, 64))
        .ok_or_else(|| not_allowed("Cargo check target key is invalid"))?;
    #[cfg(windows)]
    let path = parent.direct_child_path(path).map_err(|_| {
        Error::new(
            ErrorCode::NotAllowed,
            "Cargo check target is outside its owned root",
        )
    })?;
    #[cfg(windows)]
    let identity = directory_identity(&path)?;
    #[cfg(target_os = "linux")]
    let cache = parent.local_child(key)?;
    #[cfg(target_os = "linux")]
    let identity = cache.identity()?;
    let deadline = deadline.min(std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT);
    #[cfg(windows)]
    let measured = disk_directory_bytes(&path, &identity, deadline);
    #[cfg(target_os = "linux")]
    let measured = check_cache_directory_bytes(cache, &identity, deadline);
    let bytes = measured.map_err(|reason| {
        Error::new(
            ErrorCode::Unavailable,
            format!("Cargo check target size is unavailable: {reason}"),
        )
    })?;
    if bytes <= CHECK_CARGO_TARGET_CAP {
        return Ok(());
    }
    #[cfg(windows)]
    {
        let tree = CleanupTree::open(Arc::new(parent), &path, deadline, true)?;
        if tree.identity != identity || tree.contains_daemon_lock {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Cargo check target custody changed before cleanup",
            ));
        }
        tree.remove(|| std::time::Instant::now() >= deadline)?;
        Ok(())
    }
    #[cfg(target_os = "linux")]
    remove_check_cache(&parent, key, &identity, deadline)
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

pub(crate) fn cleanup(root: &Path, id: &str) {
    if let Ok(view) = private_view_path(root, id) {
        cleanup_after_settlement(root, &view);
    }
}

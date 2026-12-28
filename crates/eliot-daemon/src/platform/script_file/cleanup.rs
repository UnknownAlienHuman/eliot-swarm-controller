//! Recursive removal under a pinned directory.

use super::{Directory, refused};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::protocol::MODEL_READER_DIR;
use eliot_store::ModelCatalogueArtifact;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::time::Duration;

pub(crate) const CLEANUP_PLAN_MAX_PREFLIGHT: Duration = Duration::from_secs(15);

pub(crate) fn catalogue_identity(dir: &Directory) -> Result<String> {
    #[cfg(windows)]
    return dir.creation_identity();
    #[cfg(not(windows))]
    dir.stand_chat_identity()?
        .map_or_else(|| dir.identity(), Ok)
}

fn catalogue_parent(row: &ModelCatalogueArtifact) -> Result<Directory> {
    let path = Path::new(&row.path);
    let instance = path.parent().ok_or_else(refused)?;
    if path.file_name() != Some(MODEL_READER_DIR.as_ref()) {
        return Err(catalogue_changed());
    }
    let parent = Directory::open(instance)?;
    if catalogue_identity(&parent)? != row.instance_identity {
        return Err(catalogue_changed());
    }
    Ok(parent)
}

fn catalogue_changed() -> Error {
    Error::new(
        ErrorCode::IdentityChanged,
        "model catalogue ownership changed",
    )
}

// Release 883fb4d4 could leave a catalogue under this private name.
// Never create a new stage or infer ownership from the name alone.
#[cfg(target_os = "linux")]
fn legacy_catalogue_stage(parent: &Directory) -> Result<Option<(String, Directory)>> {
    let hash = eliot_core::api::inference::sha256_hex(MODEL_READER_DIR.as_bytes());
    let name = format!(".eliot-stand-cleanup-{hash}");
    let Some(stage) = parent.open_chat_child(&name)? else {
        return Ok(None);
    };
    if !super::native::stage_is_private(stage.handle()).map_err(super::io)? {
        return Err(refused());
    }
    Ok(Some((name, stage)))
}

/// The removing receipt was committed after family exit. Read the source
/// before attempting an effect, including on recovery from a lost reply.
pub(crate) fn remove_model_catalogue_dir(row: &ModelCatalogueArtifact) -> Result<()> {
    let parent = catalogue_parent(row)?;
    #[cfg(windows)]
    remove_exact_directory(parent, Path::new(&row.path), &row.identity)?;
    #[cfg(target_os = "linux")]
    {
        use super::{io, native};
        if let Some((name, stage)) = legacy_catalogue_stage(&parent)? {
            if let Some(child) = stage.open_chat_child("directory")? {
                if child.stand_chat_identity()?.as_deref() != Some(&row.identity) {
                    return Err(refused());
                }
                // RENAME_NOREPLACE leaves a replacement at the public name intact.
                native::move_cleanup_entry(
                    stage.handle(),
                    "directory".as_ref(),
                    parent.handle(),
                    MODEL_READER_DIR.as_ref(),
                )
                .map_err(io)?;
                native::sync(stage.handle()).map_err(io)?;
                native::sync(parent.handle()).map_err(io)?;
            }
            native::remove_stage_dir(parent.handle(), stage.handle(), &name);
        }
        if parent.open_chat_child(MODEL_READER_DIR)?.is_none() {
            return Ok(());
        }
        // Never upgrade an inode-only observation to durable delete authority.
        let child = parent.local_child(MODEL_READER_DIR)?;
        if child.stand_chat_identity()?.as_deref() != Some(&row.identity) {
            return Err(refused());
        }
        remove_dir_all(&parent, &child.path).map_err(io)?;
        native::sync(parent.handle()).map_err(io)?;
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    let _ = parent;
    Ok(())
}

#[cfg(windows)]
fn remove_exact_directory(parent: Directory, path: &Path, identity: &str) -> Result<()> {
    use std::time::Instant;
    if absent(path) {
        return Ok(());
    }
    let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let tree = super::CleanupTree::open(std::sync::Arc::new(parent), path, deadline, false)?;
    // A plain tree stores its pinned root last. Use the same object identity
    // and creation time as at creation, without reopening the root.
    let Some(super::CleanupEntry::Plain(root, _)) = tree.entries.last() else {
        return Err(refused());
    };
    if super::creation_identity(root, &tree.identity)? != identity || tree.contains_daemon_lock {
        return Err(refused());
    }
    tree.remove(|| Instant::now() >= deadline)?;
    Ok(())
}

#[cfg(windows)]
pub(crate) fn remove_task_instance(
    path: &Path,
    parent_identity: &str,
    instance_identity: &str,
) -> Result<()> {
    let parent = Directory::open(path.parent().ok_or_else(refused)?)?;
    if parent.creation_identity()? != parent_identity {
        return Err(refused());
    }
    let leaf = path.file_name().ok_or_else(refused)?;
    let path = parent.path.join(leaf);
    remove_exact_directory(parent, &path, instance_identity)
}

/// Reap one Task native home (`<attempt>-g<gen>-agy`) after its Attempt
/// generation is closed. The plugin populates this sibling once native work
/// runs, so its empty-only drop cannot remove it. Only an exact `-agy`
/// leaf directly under the pinned plugins root is removed, and a daemon
/// lock inside refuses the removal.
#[cfg(windows)]
pub(crate) fn remove_task_native_home(path: &Path) -> Result<()> {
    use std::time::Instant;
    if absent(path) {
        return Ok(());
    }
    let leaf = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| name.ends_with("-agy"))
        .ok_or_else(refused)?;
    if leaf.len() <= "-agy".len() {
        return Err(refused());
    }
    let parent = Directory::open(path.parent().ok_or_else(refused)?)?;
    let path = parent.path.join(leaf);
    let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let tree = super::CleanupTree::open(std::sync::Arc::new(parent), &path, deadline, false)?;
    if tree.contains_daemon_lock {
        return Err(refused());
    }
    tree.remove(|| Instant::now() >= deadline)?;
    Ok(())
}

#[cfg(all(test, windows))]
#[test]
fn task_instance_cleanup_requires_original_directories() {
    crate::register_test_harness_metadata();
    let root = std::env::temp_dir().join(format!("swarm-instance-test-{}", ulid::Ulid::generate()));
    std::fs::create_dir(&root).unwrap();
    let parent = Directory::open(&root).unwrap();
    let parent_id = parent.creation_identity().unwrap();
    let target = parent.create_private_child("target").unwrap();
    let instance_id = target.creation_identity().unwrap();
    let path = root.join("target");
    drop(target);
    drop(parent);
    let original = root.join("original");
    let sibling = root.join("sibling");
    std::fs::create_dir(&sibling).unwrap();
    std::fs::write(sibling.join("keep"), b"neighbor").unwrap();
    std::fs::rename(&path, &original).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("keep"), b"replacement").unwrap();

    assert!(remove_task_instance(&path, &parent_id, &instance_id).is_err());
    assert!(path.join("keep").exists());
    assert!(remove_task_instance(&original, "other parent", &instance_id).is_err());
    std::fs::write(original.join("daemon.lock"), b"keep").unwrap();
    assert!(remove_task_instance(&original, &parent_id, &instance_id).is_err());
    assert!(original.join("daemon.lock").exists());
    std::fs::remove_file(original.join("daemon.lock")).unwrap();
    std::fs::write(original.join("retired"), b"owned").unwrap();
    remove_task_instance(&original, &parent_id, &instance_id).unwrap();
    remove_task_instance(&original, &parent_id, &instance_id).unwrap();
    assert!(!original.exists());
    for dir in [sibling, path] {
        assert!(dir.join("keep").exists());
        std::fs::remove_file(dir.join("keep")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
    std::fs::remove_dir(root).unwrap();
}

fn absent(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}

pub(crate) fn confirm_catalogue_absent(row: &ModelCatalogueArtifact) -> Result<()> {
    let parent = catalogue_parent(row)?;
    #[cfg(target_os = "linux")]
    if let Some((_, stage)) = legacy_catalogue_stage(&parent)?
        && stage.open_chat_child("directory")?.is_some()
    {
        return Err(refused());
    }
    if absent(&parent.path.join(MODEL_READER_DIR)) {
        return Ok(());
    }
    let child = Directory::open(Path::new(&row.path))?;
    if catalogue_identity(&child)? != row.identity {
        return Err(catalogue_changed());
    }
    #[cfg(target_os = "linux")]
    if child.stand_chat_identity()?.is_none() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "no stable catalogue removal identity",
        ));
    }
    Err(refused())
}

pub(crate) fn remove_empty_catalogue_instance(row: &ModelCatalogueArtifact) {
    if let Ok(parent) = catalogue_parent(row) {
        let path = parent.path.clone();
        drop(parent);
        let _ = std::fs::remove_dir(path);
    }
}

/// Called only for a closed scope under the retention lock. Pin each ancestor
/// until its children are gone, without holding a handle for every build output.
#[cfg(windows)]
pub(crate) fn remove_runtime_temp(
    parent: &Directory,
    name: &str,
    identity: &str,
    check_transition: impl Fn() -> eliot_core::Result<()>,
) -> eliot_core::Result<()> {
    use super::{
        TreeWalk::Scratch, check, cleanup_file_size, cleanup_open_error, hard_links, io, native,
        plain, refused,
    };
    use eliot_core::{Error, ErrorCode};
    use std::io::ErrorKind;

    plain(name)?;
    let root = match native::open_guarded_tree_entry(parent.handle(), name.as_ref(), true) {
        Ok(root) => root,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(cleanup_open_error(error)),
    };
    check(&root, true)?;
    let root = parent.with_child_directory(name, root)?;
    if root.creation_identity()? != identity {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Runtime temporary directory custody changed",
        ));
    }

    let mut links = hard_links::Scan::new(root.handle(), &root.path, false)?;
    let mut stack = vec![(root.handle().try_clone().map_err(io)?, Vec::new())];
    let mut relative = std::path::PathBuf::new();
    let mut progress = 0usize;
    while let Some((directory, entries)) = stack.last_mut() {
        if progress == 1024 {
            check_transition()?;
            progress = 0;
        }
        progress += 1;
        if entries.is_empty() {
            *entries = native::children(directory, Scratch).map_err(io)?;
        }
        let Some((name, is_dir)) = entries.pop() else {
            native::delete_guarded_entry(directory).map_err(io)?;
            stack.pop();
            relative.pop();
            continue;
        };
        plain(name.to_str().ok_or_else(refused)?)?;
        if is_dir {
            let child = native::open_guarded_tree_entry(directory, &name, true)
                .map_err(cleanup_open_error)?;
            check(&child, true)?;
            relative.push(name);
            stack.push((child, Vec::new()));
        } else {
            // Pin names without data access so another Cargo link can be opened.
            let child = match native::open_cleanup_alias(directory, &name) {
                Ok(child) => child,
                // An earlier group may have removed this name from the page.
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(cleanup_open_error(error)),
            };
            cleanup_file_size(&child)?;
            let count = native::links(&child).map_err(cleanup_open_error)?;
            if count == 1 {
                native::delete_guarded_entry(&child).map_err(io)?;
            } else {
                links
                    .pin(child, &relative.join(name), count, Scratch)?
                    .remove(&|| false)?;
            }
        }
    }
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "Recursive directory removal is centralized in daemon cleanup."
)]
pub(crate) fn remove_dir_all(parent: &Directory, path: &Path) -> std::io::Result<()> {
    let path = parent.direct_child_path(path)?;
    let metadata = std::fs::symlink_metadata(&path)?;
    if !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || crate::platform::is_reparse_point(&metadata)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "recursive cleanup requires a plain directory inside its pinned parent",
        ));
    }
    // The standard recursive remover opens children without following links.
    // Its absolute ancestors are pinned on Windows, and Linux uses the directory fd.
    #[cfg(target_os = "linux")]
    refuse_mount_at_or_under(&path)?;
    std::fs::remove_dir_all(path)
}

/// The standard remover descends into mounted directories and empties them.
/// Refuse a target that is or contains a mount point and leave it in place.
/// A mount made between this read and the removal is outside this check.
#[cfg(target_os = "linux")]
fn refuse_mount_at_or_under(pinned: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStringExt;

    let (Some(parent), Some(name)) = (pinned.parent(), pinned.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    // The pinned parent's current location, in the namespace mountinfo uses.
    let target = std::fs::read_link(parent)?.join(name);
    for line in std::fs::read("/proc/self/mountinfo")?.split(|byte| *byte == b'\n') {
        let Some(field) = line.split(|byte| *byte == b' ').nth(4) else {
            continue;
        };
        let point = PathBuf::from(std::ffi::OsString::from_vec(unescape_mountinfo(field)));
        if point.starts_with(&target) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!(
                    "{} is or contains the mount point {}; recursive removal refused",
                    target.display(),
                    point.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Decode the kernel's octal escapes (`\040` for a space) in a mountinfo path.
#[cfg(target_os = "linux")]
fn unescape_mountinfo(field: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut index = 0;
    while index < field.len() {
        let octal = field
            .get(index + 1..index + 4)
            .filter(|_| field[index] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                decoded.push(byte);
                index += 4;
            }
            None => {
                decoded.push(field[index]);
                index += 1;
            }
        }
    }
    decoded
}

/// Do not treat a checkout, credential store or nested daemon as disposable cache.
#[cfg(target_os = "linux")]
pub(super) fn check_cache_name(name: &std::ffi::OsStr) -> std::io::Result<()> {
    let safe = name.to_str().is_some_and(|name| {
        ["HEAD", "daemon.lock", "owner.token", super::STAND_MARKER]
            .into_iter()
            .all(|protected| !name.eq_ignore_ascii_case(protected))
            && !super::protected_cleanup_name(name)
    });
    if !safe {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "protected cache entry",
        ));
    }
    Ok(())
}

/// Only for an already-qualified cache with no retained writer. A partial
/// removal is safe for cache contents, but is not recorded as complete.
#[cfg(target_os = "linux")]
pub(crate) fn remove_check_cache(
    parent: &Directory,
    key: &str,
    identity: &str,
    deadline: std::time::Instant,
) -> eliot_core::Result<()> {
    let root = parent.local_child(key)?;
    if root.identity()? != identity {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::IdentityChanged,
            "Cargo check target changed before cleanup",
        ));
    }
    let mut remaining = super::measurement::CLEANUP_PREVIEW_ENTRIES;
    remove_cache_children(root.handle(), deadline, &mut remaining, 0).map_err(super::io)?;
    unlink_cache_directory(parent.handle(), key.as_ref(), root.handle(), deadline)
        .map_err(super::io)
}

#[cfg(target_os = "linux")]
fn within_cache_budget(deadline: std::time::Instant) -> std::io::Result<()> {
    if std::time::Instant::now() >= deadline {
        return Err(std::io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn unlink_cache_directory(
    parent: &std::fs::File,
    leaf: &std::ffi::OsStr,
    opened: &std::fs::File,
    deadline: std::time::Instant,
) -> std::io::Result<()> {
    use super::native;
    within_cache_budget(deadline)?;
    let current = native::open_local_directory(parent, leaf)?;
    if !native::same(&current, opened)? {
        return Err(std::io::Error::other("Cargo check cache directory changed"));
    }
    native::unlink_cache_entry(parent, leaf, true)
}

#[cfg(target_os = "linux")]
fn remove_cache_children(
    parent: &std::fs::File,
    deadline: std::time::Instant,
    remaining: &mut usize,
    depth: usize,
) -> std::io::Result<()> {
    use super::native;
    use std::os::fd::AsRawFd;
    within_cache_budget(deadline)?;
    if depth >= super::measurement::MAX_SCAN_DEPTH {
        return Err(std::io::Error::other(
            "Cargo check cache exceeds depth bound",
        ));
    }
    for item in std::fs::read_dir(format!("/proc/self/fd/{}", parent.as_raw_fd()))? {
        within_cache_budget(deadline)?;
        *remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| std::io::Error::other("Cargo check cache exceeds entry bound"))?;
        let item = item?;
        let name = item.file_name();
        check_cache_name(&name)?;
        let kind = item.file_type()?;
        if kind.is_dir() {
            let child = native::open_local_directory(parent, &name)?;
            remove_cache_children(&child, deadline, remaining, depth + 1)?;
            unlink_cache_directory(parent, &name, &child, deadline)?;
        } else if kind.is_file() || kind.is_symlink() {
            native::unlink_cache_entry(parent, &name, false)?;
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "unsupported Cargo check cache entry",
            ));
        }
    }
    Ok(())
}

//! Watch checkout content and Git metadata for registration and identity changes.

use super::*;
#[cfg(any(windows, target_os = "linux"))]
use crate::fs_invalidation::{WatchChange, watch_unavailable};

#[cfg(any(windows, target_os = "linux"))]
const PROJECT_WATCH_CHECKOUTS: usize = 256;

/// Watch the checkout and verified local Git metadata. A parent watch is
/// nonrecursive and only invalidates when the watched root itself changes.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn watch_checkout(
    workspace: &str,
    common: Option<&str>,
    wake: impl Fn() + Send + 'static,
) -> Result<WorkspaceInvalidation> {
    use notify::RecursiveMode;

    let root = canonical_root(workspace)?;
    let dot_git = root.join(".git");
    reject_links(&dot_git)?;
    let root_parent = root.parent().ok_or_else(watch_unavailable)?;
    let mut paths = vec![
        (root.clone(), RecursiveMode::Recursive),
        (root_parent.to_owned(), RecursiveMode::NonRecursive),
    ];
    let mut scope = WatchScope {
        root: root.clone(),
        dot_git,
        linked: None,
    };
    if !scope.dot_git.is_dir() {
        let common = canonical_root(common.ok_or_else(watch_unavailable)?)?;
        let admin = linked_watch_admin(&root, &common).ok_or_else(watch_unavailable)?;
        let admin = canonical_root(admin.to_str().ok_or_else(watch_unavailable)?)?;
        let registry = common.join("worktrees");
        paths.extend([
            (registry, RecursiveMode::NonRecursive),
            (admin.clone(), RecursiveMode::NonRecursive),
            (common.clone(), RecursiveMode::NonRecursive),
        ]);
        if let Some(common_parent) = common.parent()
            && !paths.iter().any(|(path, _)| path == common_parent)
        {
            paths.push((common_parent.to_owned(), RecursiveMode::NonRecursive));
        }
        for name in ["refs", "info", "reftable"] {
            let path = common.join(name);
            if path.is_dir() {
                paths.push((path, RecursiveMode::Recursive));
            }
        }
        scope.linked = Some((admin, common));
    }
    WorkspaceInvalidation::watch_paths(paths, wake, move |path, _kind| {
        if scope.binding_changed(path) {
            WatchChange::Lost
        } else if scope.includes(path) {
            WatchChange::Content
        } else {
            WatchChange::Ignore
        }
    })
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) fn watch_checkout(
    _workspace: &str,
    _common: Option<&str>,
    _wake: impl Fn() + Send + 'static,
) -> Result<WorkspaceInvalidation> {
    Err(Error::new(
        ErrorCode::Unavailable,
        "native filesystem invalidation is unavailable on this platform; continue Git polling",
    ))
}

#[cfg(any(windows, target_os = "linux"))]
struct WatchScope {
    root: PathBuf,
    dot_git: PathBuf,
    linked: Option<(PathBuf, PathBuf)>,
}

#[cfg(any(windows, target_os = "linux"))]
impl WatchScope {
    fn includes(&self, path: &Path) -> bool {
        path.starts_with(&self.root)
            || self.linked.as_ref().is_some_and(|(admin, common)| {
                path.starts_with(admin)
                    || [
                        "HEAD",
                        "config",
                        "config.worktree",
                        "packed-refs",
                        "refs",
                        "info",
                        "reftable",
                    ]
                    .iter()
                    .any(|name| path.starts_with(common.join(name)))
            })
    }

    fn binding_changed(&self, path: &Path) -> bool {
        path == self.root
            || path == self.dot_git
            || self.linked.as_ref().is_some_and(|(admin, common)| {
                path == admin
                    || path == common
                    || path == common.join("worktrees")
                    || path == admin.join("commondir")
                    || path == admin.join("gitdir")
                    || ["refs", "info", "reftable"]
                        .iter()
                        .any(|name| path == common.join(name))
            })
    }
}

/// Locate a managed linked checkout's admin directory without starting Git.
/// The worktree's pointer can only select a direct child of its admitted
/// common directory's worktree registry with the reciprocal backlink.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn linked_watch_admin(root: &Path, common: &Path) -> Option<PathBuf> {
    let admin = gitfile_target(root)?;
    if !same_path(admin.parent()?, &common.join("worktrees")) {
        return None;
    }
    let common_pointer = metadata_line(&admin.join("commondir")).ok()?;
    let backlink = metadata_line(&admin.join("gitdir")).ok()?;
    (same_path(&pointer_path(&admin, &common_pointer)?, common)
        && same_path(&pointer_path(&admin, &backlink)?, &root.join(".git")))
    .then_some(admin)
}

/// The Git directories a checkout's `.git` pointer names, read without
/// starting Git: the worktree gitdir and the common directory it records.
/// A checkout whose `.git` is a directory keeps its Git data inside itself.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn checkout_git_dirs(root: &Path) -> Vec<PathBuf> {
    let Some(admin) = gitfile_target(root) else {
        return Vec::new();
    };
    let common = metadata_line(&admin.join("commondir"))
        .ok()
        .and_then(|pointer| pointer_path(&admin, &pointer));
    std::iter::once(admin).chain(common).collect()
}

#[cfg(any(windows, target_os = "linux"))]
pub(super) fn project_watcher(
    common: &str,
    registrations: &[String],
    wake: Arc<tokio::sync::Notify>,
) -> Result<(WorkspaceInvalidation, HashSet<String>)> {
    use notify::{EventKind, RecursiveMode, event::ModifyKind};
    use std::collections::BTreeSet;

    let unsupported = || problem(ErrorCode::Unsupported, PROJECT_WATCH_BINDINGS_UNAVAILABLE);
    let common = canonical_root(common).map_err(|_| unsupported())?;
    let registry = common.join("worktrees");
    let mut paths = BTreeMap::from([(common.clone(), RecursiveMode::NonRecursive)]);
    let mut roots = BTreeSet::new();
    for registration in registrations {
        roots.insert(canonical_root(registration).map_err(|_| unsupported())?);
    }
    roots.insert(common.parent().ok_or_else(unsupported)?.to_owned());
    let required_roots = roots.clone();
    match fs::symlink_metadata(&registry) {
        Ok(metadata) if metadata.is_dir() && !is_reparse_point(&metadata) => {
            paths.insert(registry.clone(), RecursiveMode::Recursive);
            for (i, entry) in fs::read_dir(&registry)
                .map_err(|_| unsupported())?
                .enumerate()
            {
                if i >= PROJECT_WATCH_CHECKOUTS {
                    return Err(problem(
                        ErrorCode::Unsupported,
                        "project Git watcher checkout limit exceeded",
                    ));
                }
                let entry = entry.map_err(|_| unsupported())?;
                if !entry.file_type().map_err(|_| unsupported())?.is_dir() {
                    continue;
                }
                let admin = entry.path();
                let backlink = admin.join("gitdir");
                let gitdir = match metadata_line(&backlink) {
                    Ok(gitdir) => gitdir,
                    // Git can create the registry entry before its backlink,
                    // or remove the backlink before retiring the entry.
                    Err(_)
                        if matches!(fs::symlink_metadata(&backlink), Err(error)
                        if error.kind() == std::io::ErrorKind::NotFound) =>
                    {
                        continue;
                    }
                    Err(_) => return Err(unsupported()),
                };
                let pointer = pointer_path(&admin, &gitdir).ok_or_else(unsupported)?;
                if pointer.file_name().and_then(|name| name.to_str()) != Some(".git") {
                    return Err(unsupported());
                }
                roots.insert(pointer.parent().ok_or_else(unsupported)?.to_owned());
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => return Err(unsupported()),
    }
    // Files-format branch names come from the checkout's HEAD. Reftable can
    // store that binding in its tables.
    let reftable = common.join("reftable");
    if reftable.is_dir() {
        paths.insert(reftable.clone(), RecursiveMode::Recursive);
    }

    // Watch every registered checkout pointer, including an absent root
    // that could appear without a Git administration change. Parent watches
    // cover deletion, replacement and .git changes without watching content.
    let mut required_bindings = HashSet::new();
    let mut linked_bindings = HashSet::new();
    let mut directories = HashSet::new();
    let key = |path: &Path| eliot_core::workspace_path_key(&path.to_string_lossy()).into_owned();
    for root in roots.iter().chain(std::iter::once(&common)) {
        let bindings = if required_roots.contains(root) || *root == common {
            &mut required_bindings
        } else {
            &mut linked_bindings
        };
        bindings.insert(key(&root.join(".git")));
        if matches!(fs::symlink_metadata(root.join(".git")), Ok(metadata) if metadata.is_dir() && !is_reparse_point(&metadata))
        {
            directories.insert(key(&root.join(".git")));
        }
        for path in root.ancestors().filter(|path| path.has_root()) {
            bindings.insert(key(path));
            directories.insert(key(path));
            match fs::symlink_metadata(path) {
                Ok(metadata) if metadata.is_dir() && !is_reparse_point(&metadata) => {
                    paths
                        .entry(path.to_owned())
                        .or_insert(RecursiveMode::NonRecursive);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(unsupported()),
            }
        }
    }
    if paths.len() > 4 * PROJECT_WATCH_CHECKOUTS {
        return Err(problem(
            ErrorCode::Unsupported,
            "project Git watcher path limit exceeded",
        ));
    }

    let checkout_roots = roots.iter().map(|root| key(root)).collect();
    let scope = [reftable, registry.clone()]
        .into_iter()
        .map(|path| {
            let watched = paths.contains_key(&path);
            (path, watched)
        })
        .collect::<Vec<_>>();
    let common = key(&common);
    let registry = key(&registry);
    let watcher = WorkspaceInvalidation::watch_paths(
        paths.into_iter().collect(),
        move || wake.notify_one(),
        move |path, kind| {
            if path.to_str().is_none() {
                return WatchChange::Lost;
            }
            let path = key(path);
            let admin = path
                .strip_prefix(&registry)
                .and_then(|tail| tail.strip_prefix('/'));
            let common_tail = path.strip_prefix(&common).and_then(|tail| tail.strip_prefix('/'));
            let metadata_root = matches!(common_tail, Some("refs" | "objects" | "reftable"));
            let admin_root = admin.is_some_and(|tail| !tail.contains('/'));
            let registry_root = path == registry;
            let directory_modify =
                matches!(kind, EventKind::Modify(change) if !matches!(change, ModifyKind::Name(_)))
                    && (directories.contains(&path) || metadata_root || registry_root || admin_root);
            // Windows also reports directory modifications for scratch
            // indexes and ref locks. The relevant child events are watched
            // directly; directory replacement still invalidates the binding.
            if directory_modify {
                return WatchChange::Ignore;
            }
            if required_bindings.contains(&path) || metadata_root {
                return WatchChange::Lost;
            }
            if linked_bindings.contains(&path)
                || registry_root
                || admin_root
                || admin.is_some_and(|tail| {
                    tail.ends_with("/gitdir") || tail.ends_with("/commondir")
                })
            {
                return WatchChange::Rebind;
            }
            let checkout_metadata = |name: &str| {
                matches!(name, "HEAD" | "head" | "config" | "config.worktree" | "reftable")
                    || name.starts_with("reftable/")
            };
            let common_metadata = common_tail
                .is_some_and(|file| file == "commondir" || checkout_metadata(file));
            let worktree_metadata = admin
                .and_then(|tail| tail.split_once('/'))
                .is_some_and(|(_, file)| checkout_metadata(file));
            if common_metadata || worktree_metadata {
                WatchChange::Content
            } else {
                WatchChange::Ignore
            }
        },
    )
    .map_err(|_| unsupported())?;
    // A scope that appeared before its parent watch was armed has no create event.
    if scope
        .iter()
        .any(|(path, watched)| path.is_dir() != *watched)
    {
        return Err(unsupported());
    }
    Ok((watcher, checkout_roots))
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(super) fn project_watcher(
    _common: &str,
    _registrations: &[String],
    _wake: Arc<tokio::sync::Notify>,
) -> Result<(WorkspaceInvalidation, HashSet<String>)> {
    Err(problem(
        ErrorCode::Unsupported,
        "project Git watchers are unavailable on this platform",
    ))
}

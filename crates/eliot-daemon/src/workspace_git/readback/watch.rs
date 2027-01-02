//! Watch checkout content and Git metadata for registration and identity changes.

use super::*;
#[cfg(any(windows, target_os = "linux"))]
use crate::fs_invalidation::{WatchChange, watch_unavailable};

/// Watch the checkout and verified local Git metadata. A parent watch is
/// nonrecursive and only invalidates when the watched root itself changes.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn watch_checkout(
    workspace: &str,
    common: Option<&str>,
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
    WorkspaceInvalidation::watch_paths(
        paths,
        || {},
        move |path, _kind| {
            if scope.binding_changed(path) {
                WatchChange::Lost
            } else if scope.includes(path) {
                WatchChange::Content
            } else {
                WatchChange::Ignore
            }
        },
    )
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) fn watch_checkout(
    _workspace: &str,
    _common: Option<&str>,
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

#[cfg(any(windows, target_os = "linux"))]
pub(super) fn project_watcher(
    common: &str,
    wake: Arc<tokio::sync::Notify>,
) -> Result<WorkspaceInvalidation> {
    use notify::{EventKind, RecursiveMode::*, event::ModifyKind};

    let common = canonical_root(common)?;
    let mut paths = vec![(common.clone(), NonRecursive)];
    // ReadDirectoryChangesW covers a subtree with one handle. Inotify
    // would allocate a watch for every worktree, so watch membership
    // only there and sample linked HEADs on the monitor sweep.
    let registry = if cfg!(windows) {
        Recursive
    } else {
        NonRecursive
    };
    for (name, mode) in [
        ("worktrees", registry),
        ("refs", Recursive),
        ("reftable", Recursive),
    ] {
        let path = common.join(name);
        if path.is_dir() {
            paths.push((path, mode));
        }
    }
    let common = eliot_core::workspace_path_key(&common.to_string_lossy()).into_owned();
    WorkspaceInvalidation::watch_paths(
        paths,
        move || wake.notify_one(),
        move |path, kind| {
            let Some(path) = path.to_str() else {
                return WatchChange::Lost;
            };
            let path = eliot_core::workspace_path_key(path);
            let Some(file) = path.strip_prefix(&common).and_then(|s| s.strip_prefix('/')) else {
                return WatchChange::Lost;
            };
            let directory_write =
                matches!(kind, EventKind::Modify(change) if !matches!(change, ModifyKind::Name(_)));
            if matches!(file, "worktrees" | "refs" | "reftable") {
                return if directory_write {
                    WatchChange::Ignore
                } else {
                    WatchChange::Rebind
                };
            }
            let file = match file.strip_prefix("worktrees/") {
                Some(admin) => match admin.split_once('/') {
                    Some((_, file)) => file,
                    None if directory_write => return WatchChange::Ignore,
                    None => return WatchChange::Content,
                },
                None => file,
            };
            if matches!(
                file,
                "HEAD"
                    | "head"
                    | "config"
                    | "config.worktree"
                    | "commondir"
                    | "gitdir"
                    | "packed-refs"
                    | "reftable"
            ) || file.starts_with("refs/heads/")
                || file.starts_with("reftable/")
            {
                WatchChange::Content
            } else {
                WatchChange::Ignore
            }
        },
    )
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(super) fn project_watcher(
    _common: &str,
    _wake: Arc<tokio::sync::Notify>,
) -> Result<WorkspaceInvalidation> {
    Err(problem(
        ErrorCode::Unsupported,
        "project Git watchers are unavailable on this platform",
    ))
}

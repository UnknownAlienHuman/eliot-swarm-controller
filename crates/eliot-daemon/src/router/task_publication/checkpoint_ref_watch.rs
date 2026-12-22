//! Classify native Git ref hints. Only a committed, exact Attempt binding may
//! populate `owned`; the result cannot authorize sending a commit.

use eliot_core::{Result, workspace_path_key};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, event::ModifyKind};
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tokio::sync::Notify;

/// Attach a common-dir observer without recursively watching other branches,
/// objects, indexes or worktrees. The integrator owns the callback and must
/// reread its current scoped refs once after subscribing.
pub(super) fn watch_checkpoint_refs(
    common: &Path,
    observe: impl Fn(Option<Event>) + Send + 'static,
) -> Result<RecommendedWatcher> {
    use crate::fs_invalidation::{watch_events, watch_unavailable};
    let parent = common
        .parent()
        .filter(|_| common.is_absolute())
        .ok_or_else(watch_unavailable)?;
    let candidates = ["refs", "refs/heads", "refs/heads/swarm", "reftable"];
    let available = || -> Result<Vec<PathBuf>> {
        candidates
            .iter()
            .filter_map(|name| {
                let path = common.join(name);
                match fs::symlink_metadata(&path) {
                    Ok(meta) if meta.is_dir() => Some(Ok(path)),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    _ => Some(Err(watch_unavailable())),
                }
            })
            .collect()
    };
    let identities = || -> Result<Vec<_>> {
        [parent.to_owned(), common.to_owned()]
            .into_iter()
            .chain(available()?)
            .map(|path| {
                let identity = crate::platform::script_file::Directory::open(&path)?
                    .directory_identities(1)
                    .map_err(|_| watch_unavailable())?;
                Ok((path, identity))
            })
            .collect()
    };
    let directories = identities()?;
    let paths = directories
        .iter()
        .map(|(path, _)| (path.clone(), RecursiveMode::NonRecursive))
        .collect();
    let watcher = watch_events(observe, paths)?;
    if identities()? != directories {
        return Err(watch_unavailable());
    }
    Ok(watcher)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum RefHint {
    Ignore,
    Exact(Vec<String>),
    ReadOwned,
    Rebind,
}

/// Coalesce callback hints while the publication owner is busy. A retired
/// callback cannot enqueue work under its replacement's repository lease.
#[derive(Default)]
pub(super) struct RefInbox {
    state: Mutex<InboxState>,
    wake: Notify,
}

#[derive(Default)]
struct InboxState {
    epochs: HashMap<String, u64>,
    pending: HashMap<String, (u64, RefHint)>,
}

impl RefInbox {
    pub(super) fn open(&self, repo: &str, epoch: u64) {
        let mut state = self.state.lock().expect("checkpoint inbox mutex");
        state.epochs.insert(repo.to_owned(), epoch);
        state.pending.remove(repo);
    }

    pub(super) fn close(&self, repo: &str, epoch: u64) {
        let mut state = self.state.lock().expect("checkpoint inbox mutex");
        if state.epochs.get(repo) == Some(&epoch) {
            state.epochs.remove(repo);
            state.pending.remove(repo);
        }
    }

    pub(super) fn push(&self, repo: &str, epoch: u64, hint: RefHint) {
        if hint == RefHint::Ignore {
            return;
        }
        let mut state = self.state.lock().expect("checkpoint inbox mutex");
        if state.epochs.get(repo) != Some(&epoch) {
            return;
        }
        let (_, saved) = state
            .pending
            .entry(repo.to_owned())
            .or_insert((epoch, RefHint::Ignore));
        match (&mut *saved, hint) {
            (RefHint::Rebind, _) | (_, RefHint::Ignore) => {}
            (old, RefHint::Rebind) => *old = RefHint::Rebind,
            (RefHint::ReadOwned, _) => {}
            (old, RefHint::ReadOwned) => *old = RefHint::ReadOwned,
            (RefHint::Exact(old), RefHint::Exact(next)) => {
                old.extend(next);
                old.sort_unstable();
                old.dedup();
            }
            (old, next @ RefHint::Exact(_)) => {
                *old = next;
            }
        }
        drop(state);
        self.wake.notify_one();
    }

    pub(super) async fn notified(&self) {
        self.wake.notified().await;
    }

    pub(super) fn take(&self) -> HashMap<String, (u64, RefHint)> {
        std::mem::take(&mut self.state.lock().expect("checkpoint inbox mutex").pending)
    }
}

pub(super) fn ref_hint(common: &Path, owned: &HashSet<String>, event: Option<&Event>) -> RefHint {
    let Some(event) = event.filter(|event| !event.need_rescan() && !event.paths.is_empty()) else {
        return RefHint::Rebind;
    };
    if matches!(
        event.kind,
        EventKind::Access(_) | EventKind::Modify(ModifyKind::Metadata(_))
    ) {
        return RefHint::Ignore;
    }
    let Some(common) = common.to_str().filter(|_| common.is_absolute()) else {
        return RefHint::Rebind;
    };
    let common = workspace_path_key(common);
    let common = common.trim_end_matches('/');
    let rename_or_replace = matches!(
        event.kind,
        EventKind::Create(_)
            | EventKind::Remove(_)
            | EventKind::Modify(ModifyKind::Name(_))
            | EventKind::Any
            | EventKind::Other
    );
    let mut exact = Vec::new();
    let mut read_owned = false;
    for path in &event.paths {
        let Some(path) = path.to_str().filter(|_| path.is_absolute()) else {
            return RefHint::Rebind;
        };
        let key = workspace_path_key(path);
        if key == common && rename_or_replace {
            return RefHint::Rebind;
        }
        let Some(relative) = key.strip_prefix(common).and_then(|s| s.strip_prefix('/')) else {
            continue;
        };
        match relative {
            "refs" | "refs/heads" | "refs/heads/swarm" | "reftable" if rename_or_replace => {
                return RefHint::Rebind;
            }
            "config" | "commondir" => return RefHint::Rebind,
            "packed-refs" | "reftable/tables.list" => read_owned = true,
            name if name.strip_prefix("refs/heads/swarm/").is_some_and(|leaf| {
                !leaf.is_empty() && !leaf.contains('/') && !leaf.ends_with(".lock")
            }) && owned.contains(key.as_ref()) =>
            {
                exact.push(key.into_owned())
            }
            _ => {}
        }
    }
    if read_owned {
        return RefHint::ReadOwned;
    }
    exact.sort_unstable();
    exact.dedup();
    if exact.is_empty() {
        RefHint::Ignore
    } else {
        RefHint::Exact(exact)
    }
}

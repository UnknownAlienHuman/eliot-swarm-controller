//! Filesystem observations and wake hints. Git and folder reads remain authoritative.
//!
//! Keep one instance per admitted workspace. The monitor owns debounce,
//! bounded reconciliation, and fallback polling.
//! Uses notify 9.0.0 (CC0-1.0, Rust 1.91) with default features disabled.

use eliot_core::ErrorCode;
use eliot_core::{self as core, Error};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};

#[cfg(any(windows, target_os = "linux"))]
use notify::{Config, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
#[cfg(any(windows, target_os = "linux"))]
use std::path::{Path, PathBuf};

/// Only comparable inside one watcher lifetime. Consuming a dirty hint
/// cannot consume this observation or make an old revision current again.
#[derive(Clone)]
pub(crate) struct FilesystemRevision {
    source: Arc<AtomicU64>,
    observed: u64,
}

impl PartialEq for FilesystemRevision {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source) && self.observed == other.observed
    }
}
impl Eq for FilesystemRevision {}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum WatchChange {
    #[cfg(any(windows, target_os = "linux"))]
    Ignore = 0,
    #[cfg(any(windows, target_os = "linux"))]
    Content = 1,
    Rebind = 2,
    Lost = 3,
}

pub(crate) struct WorkspaceInvalidation {
    dirty: Arc<AtomicBool>,
    coverage: Arc<AtomicU8>,
    revision: Arc<AtomicU64>,
    #[cfg(any(windows, target_os = "linux"))]
    _watcher: RecommendedWatcher,
}

/// Deliver one batch per native event. A missing batch means the consumer
/// must reconcile from disk before trusting any further hints.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn watch_events(
    observe: impl Fn(Option<notify::Event>) + Send + 'static,
    paths: Vec<(PathBuf, RecursiveMode)>,
) -> core::Result<RecommendedWatcher> {
    let mut watcher = RecommendedWatcher::new(
        move |result: notify::Result<notify::Event>| match result {
            Ok(event) if event.need_rescan() => observe(None),
            Ok(event) if !matches!(event.kind, EventKind::Access(_)) => observe(Some(event)),
            Ok(_) => {}
            Err(_) => observe(None),
        },
        Config::default().with_follow_symlinks(false),
    )
    .map_err(|_| watch_unavailable())?;
    for (path, mode) in paths {
        eliot_plugin::edit_path::reject_links(&path)?;
        watcher
            .watch(&path, mode)
            .map_err(|_| watch_unavailable())?;
    }
    Ok(watcher)
}

impl WorkspaceInvalidation {
    /// Used by the repository readback and the managed workspace monitor.
    /// A binding change invalidates the proof until the paths are registered again.
    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) fn watch_paths(
        paths: Vec<(PathBuf, RecursiveMode)>,
        wake: Option<Arc<tokio::sync::Notify>>,
        classify: impl Fn(&Path, &EventKind) -> WatchChange + Send + 'static,
    ) -> core::Result<Self> {
        let dirty = Arc::new(AtomicBool::new(true));
        let coverage = Arc::new(AtomicU8::new(0));
        let revision = Arc::new(AtomicU64::new(0));
        let callback_dirty = Arc::clone(&dirty);
        let callback_coverage = Arc::clone(&coverage);
        let callback_revision = Arc::clone(&revision);
        let watcher = watch_events(
            move |event| {
                let change = match event {
                    Some(event) => event
                        .paths
                        .iter()
                        .map(|path| classify(path, &event.kind))
                        .max()
                        .unwrap_or(WatchChange::Content),
                    None => WatchChange::Lost,
                };
                if change >= WatchChange::Rebind {
                    callback_coverage.fetch_max(change as u8, Ordering::Release);
                }
                if change != WatchChange::Ignore {
                    callback_revision.fetch_add(1, Ordering::AcqRel);
                    callback_dirty.store(true, Ordering::Release);
                    if let Some(wake) = &wake {
                        wake.notify_one();
                    }
                }
            },
            paths,
        )?;
        Ok(Self {
            dirty,
            coverage,
            revision,
            _watcher: watcher,
        })
    }

    pub(crate) fn revision(&self) -> Option<FilesystemRevision> {
        let observed = self.revision.load(Ordering::Acquire);
        (self.coverage.load(Ordering::Acquire) < WatchChange::Rebind as u8).then(|| {
            FilesystemRevision {
                source: Arc::clone(&self.revision),
                observed,
            }
        })
    }

    /// Consume coalesced hints before the Git read. Changes during the read
    /// stay pending for the next debounced pass.
    pub(crate) fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    /// Latched after a backend error, rescan notice or watched binding change.
    pub(crate) fn is_degraded(&self) -> bool {
        self.coverage.load(Ordering::Acquire) == WatchChange::Lost as u8
    }
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn watch_unavailable() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "filesystem invalidation could not cover the checkout and Git metadata; continue Git polling",
    )
}

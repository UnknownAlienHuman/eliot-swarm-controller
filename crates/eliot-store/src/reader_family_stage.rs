//! Stage-only coarse buckets for exclusive pooled Store projections.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone, Copy)]
pub enum ReaderFamily {
    TaskExecution,
    PluginHost,
    TaskCleanup,
    Other,
}

impl ReaderFamily {
    pub fn for_callsite(file: &str) -> Self {
        let mut parts = file.rsplit(['/', '\\']);
        let leaf = parts.next();
        let parent = parts.next();
        if leaf == Some("cleanup.rs") && parent == Some("task") {
            return Self::TaskCleanup;
        }
        for part in parent.into_iter().chain(parts) {
            match part {
                "task_execution" => return Self::TaskExecution,
                "plugin_host" => return Self::PluginHost,
                _ => {}
            }
        }
        Self::Other
    }
}

#[derive(Default)]
struct Count {
    calls: AtomicU64, wall_us: AtomicU64, reused: AtomicU64, cold: AtomicU64,
    errors: AtomicU64, pager_samples: AtomicU64, hits: AtomicU64, misses: AtomicU64,
}
static COUNTS: std::sync::LazyLock<[Count; 4]> = std::sync::LazyLock::new(Default::default);

pub(crate) fn pager(conn: &rusqlite::Connection) -> Option<(u64, u64)> {
    fn read(conn: &rusqlite::Connection, kind: std::ffi::c_int) -> Option<u64> {
        let (mut current, mut highwater) = (0, 0);
        // The caller borrows a live connection held exclusively for this
        // synchronous projection. SQLite is not reset and retains no pointers.
        let rc = unsafe {
            rusqlite::ffi::sqlite3_db_status(conn.handle(), kind, &mut current, &mut highwater, 0)
        };
        (rc == rusqlite::ffi::SQLITE_OK && current >= 0).then_some(current as u64)
    }
    Some((
        read(conn, rusqlite::ffi::SQLITE_DBSTATUS_CACHE_HIT)?,
        read(conn, rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS)?,
    ))
}

pub(crate) fn record(
    family: ReaderFamily, wall_us: u64, reused: Option<bool>, error: bool,
    counters: Option<((u64, u64), (u64, u64))>,
) {
    let c = &COUNTS[family as usize];
    c.calls.fetch_add(1, Relaxed);
    c.wall_us.fetch_add(wall_us, Relaxed);
    c.errors.fetch_add(u64::from(error), Relaxed);
    match reused {
        Some(true) => { c.reused.fetch_add(1, Relaxed); }
        Some(false) => { c.cold.fetch_add(1, Relaxed); }
        None => {}
    }
    if let Some(((h0,m0),(h1,m1))) = counters
        && let (Some(hits), Some(misses)) = (h1.checked_sub(h0),m1.checked_sub(m0))
    {
        c.pager_samples.fetch_add(1, Relaxed);
        c.hits.fetch_add(hits, Relaxed);
        c.misses.fetch_add(misses, Relaxed);
    }
}

pub(crate) fn snapshot() -> serde_json::Value {
    let mut families = serde_json::Map::new();
    for (name, c) in ["task_execution","plugin_host","task_cleanup","other"].into_iter().zip(COUNTS.iter()) {
        families.insert(name.into(), serde_json::json!({
            "calls": c.calls.load(Relaxed), "wall_us": c.wall_us.load(Relaxed),
            "new": c.cold.load(Relaxed), "reused": c.reused.load(Relaxed),
            "errors": c.errors.load(Relaxed), "pager_samples": c.pager_samples.load(Relaxed),
            "pager_hits": c.hits.load(Relaxed), "pager_misses": c.misses.load(Relaxed),
        }));
    }
    serde_json::Value::Object(families)
}

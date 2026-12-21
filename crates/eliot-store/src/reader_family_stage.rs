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
    errors: AtomicU64,
}
static COUNTS: std::sync::LazyLock<[Count; 4]> = std::sync::LazyLock::new(Default::default);

pub(crate) fn record(
    family: ReaderFamily, wall_us: u64, reused: Option<bool>, error: bool,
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

}

pub(crate) fn snapshot() -> serde_json::Value {
    let mut families = serde_json::Map::new();
    for (name, c) in ["task_execution","plugin_host","task_cleanup","other"].into_iter().zip(COUNTS.iter()) {
        families.insert(name.into(), serde_json::json!({
            "calls": c.calls.load(Relaxed), "wall_us": c.wall_us.load(Relaxed),
            "new": c.cold.load(Relaxed), "reused": c.reused.load(Relaxed),
            "errors": c.errors.load(Relaxed),
        }));
    }
    serde_json::Value::Object(families)
}

#[cfg(test)]
#[test]
fn reader_family_stage_records_new_and_reused_leases_separately() {
    use crate::{ProjectionReaders, Store};
    crate::store_regression_tests::register_test_harness_metadata();
    assert!(matches!(ReaderFamily::for_callsite("src/router/command/task_execution/controller.rs"), ReaderFamily::TaskExecution));
    assert!(matches!(ReaderFamily::for_callsite(r"src\plugin_host\host\state.rs"), ReaderFamily::PluginHost));
    assert!(matches!(ReaderFamily::for_callsite("src/workspaces/task/cleanup.rs"), ReaderFamily::TaskCleanup));
    let root = std::env::temp_dir().join(format!("reader-stage-{}", ulid::Ulid::generate()));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("eliot.db");
    let writer = Store::open(&path).unwrap();
    writer.connection.execute_batch(
        "CREATE TABLE stage_reader_probe(x BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<128)
         INSERT INTO stage_reader_probe SELECT randomblob(4096) FROM n;"
    ).unwrap();
    drop(writer);
    let readers = ProjectionReaders::new(path.clone());
    let second_pool = ProjectionReaders::new(path);
    let query = |store: &Store| {
        store.connection.query_row("SELECT sum(length(x)) FROM stage_reader_probe", [], |row| {
            row.get::<_, i64>(0)
        }).map_err(sql_error!())
    };
    let starting = snapshot();
    assert_eq!(readers.read_classified(ReaderFamily::TaskExecution, query).unwrap(), 524288);
    assert_eq!(readers.read_classified(ReaderFamily::TaskExecution, query).unwrap(), 524288);
    let warm = snapshot();
    let n = |v: &serde_json::Value, family: &str, key: &str| v[family][key].as_u64().unwrap();
    assert_eq!(n(&warm, "task_execution", "calls") - n(&starting, "task_execution", "calls"), 2);
    assert_eq!(n(&warm, "task_execution", "new") - n(&starting, "task_execution", "new"), 1);
    assert_eq!(n(&warm, "task_execution", "reused") - n(&starting, "task_execution", "reused"), 1);
    assert_eq!(second_pool.read_classified(ReaderFamily::PluginHost, query).unwrap(), 524288);
    let last = snapshot();
    assert_eq!(last["task_execution"], warm["task_execution"]);
    assert_eq!(n(&last, "plugin_host", "new") - n(&warm, "plugin_host", "new"), 1);
    drop(second_pool);
    drop(readers);
    std::fs::remove_dir_all(root).unwrap();
}

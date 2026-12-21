//! Temporary, fixed-label counters on the cleanup diagnostic branch.
use rusqlite::{Statement, StatementStatus::{FullscanStep, VmStep}};
use std::{sync::{LazyLock, Mutex}, time::Instant};

#[derive(Clone, Copy)]
pub enum TaskCleanupStage {
    Plan,
    ReadStep,
    ReadWorkspace,
    Defer,
    Attempt,
    NoPlan,
    NonQuiescent,
    BranchMismatch,
    RootMismatch,
    MutatorExitFailed,
    GitRefsEntered,
    DeferredQuiescence,
    DeferredIdentity,
    DeferredDirty,
    DeferredOther,
}
const LABELS: [&str; 15] = [
    "plan_due_sql", "read_step_sql", "read_workspace_total", "defer_scope_sql",
    "attempt", "no_plan", "non_quiescent", "branch_mismatch", "root_mismatch",
    "mutator_exit_failed", "git_refs_entered", "deferred_quiescence",
    "deferred_identity", "deferred_dirty", "deferred_other",
];
#[derive(Clone, Copy, Default, serde::Serialize)]
struct Count {
    calls: u64, wall_us: u64, vm_steps: u64, fullscan_steps: u64, errors: u64, empty: u64,
}
static COUNTS: LazyLock<Mutex<[Count; LABELS.len()]>> =
    LazyLock::new(|| Mutex::new([Count::default(); LABELS.len()]));
static CLOCK: LazyLock<Instant> = LazyLock::new(Instant::now);

pub fn record_task_cleanup_stage(stage: TaskCleanupStage) {
    let _ = CLOCK.elapsed();
    COUNTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)[stage as usize].calls += 1;
}

pub(crate) fn cleanup_wall<T, E>(stage: TaskCleanupStage, f: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    let _ = CLOCK.elapsed();
    let started = Instant::now();
    let result = f();
    let elapsed = started.elapsed().as_micros() as u64;
    let mut counts = COUNTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let c = &mut counts[stage as usize];
    c.calls += 1;
    c.wall_us += elapsed;
    c.errors += u64::from(result.is_err());
    result
}

pub(crate) fn cleanup_sql<T, E>(
    stage: TaskCleanupStage,
    stmt: &mut Statement<'_>,
    f: impl FnOnce(&mut Statement<'_>) -> Result<Option<T>, E>,
) -> Result<Option<T>, E> {
    let _ = CLOCK.elapsed();
    stmt.reset_status(VmStep);
    stmt.reset_status(FullscanStep);
    let started = Instant::now();
    let result = f(stmt);
    let elapsed = started.elapsed().as_micros() as u64;
    let mut counts = COUNTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let c = &mut counts[stage as usize];
    c.calls += 1;
    c.wall_us += elapsed;
    c.vm_steps += stmt.get_status(VmStep).max(0) as u64;
    c.fullscan_steps += stmt.get_status(FullscanStep).max(0) as u64;
    c.errors += u64::from(result.is_err());
    c.empty += u64::from(matches!(result, Ok(None)));
    result
}

pub fn task_cleanup_stage_snapshot() -> serde_json::Value {
    let counts = *COUNTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let labels: std::collections::BTreeMap<_, _> = LABELS.into_iter().zip(counts).collect();
    serde_json::json!({
        "pid": std::process::id(), "mono_us": CLOCK.elapsed().as_micros() as u64, "stages": labels,
        "reader_families": crate::reader_family_stage::snapshot(),
    })
}

#[cfg(test)]
#[test]
fn task_cleanup_stage_snapshot_counts_cached_sql_and_fixed_markers() {
    use rusqlite::OptionalExtension;
    let db = rusqlite::Connection::open_in_memory().unwrap();
    let mut stmt = db.prepare_cached("SELECT 1 WHERE ?1=1").unwrap();
    let before = task_cleanup_stage_snapshot();
    let one = |stmt: &mut Statement<'_>, key| {
        stmt.query_row([key], |row| row.get::<_, i64>(0)).optional()
    };
    assert_eq!(cleanup_sql(TaskCleanupStage::Plan, &mut stmt, |s| one(s, 1)).unwrap(), Some(1));
    assert_eq!(cleanup_sql(TaskCleanupStage::Plan, &mut stmt, |s| one(s, 0)).unwrap(), None);
    record_task_cleanup_stage(TaskCleanupStage::GitRefsEntered);
    let after = task_cleanup_stage_snapshot();
    let delta = |stage: &str, field: &str| {
        after["stages"][stage][field].as_u64().unwrap() -
            before["stages"][stage][field].as_u64().unwrap()
    };
    assert_eq!(delta("plan_due_sql", "calls"), 2);
    assert_eq!(delta("plan_due_sql", "empty"), 1);
    assert!(delta("plan_due_sql", "vm_steps") > 0);
    assert_eq!(delta("git_refs_entered", "calls"), 1);
    assert_eq!(after["stages"].as_object().unwrap().len(), LABELS.len());
}

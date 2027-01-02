//! Discover and dispatch automatic background-process wakes by Agent.

use super::Router;
use crate::common::now_ms;
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::BackgroundWakeRecord;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use tokio::{
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{Duration, Instant, sleep_until},
};

const WAKE_ERROR_RETRY_MS: i64 = 250;
const WAKE_PRUNE_ERROR_RETRY_MS: i64 = 60_000;

struct WakeBatch {
    agents: HashMap<String, Vec<BackgroundWakeRecord>>,
    cursor: i64,
    deadline: Option<i64>,
    prune_at: Option<i64>,
}

// Read due rows, the next deadline and event cursor on one committed snapshot.
async fn collect_wakes(
    router: &Router,
    now: i64,
    cursor: Option<i64>,
    mut recheck: HashSet<String>,
) -> Result<WakeBatch> {
    let readers = router.inner.projection_readers.clone();
    let processes = router.inner.monitoring.take_wake_hints(&mut recheck);
    tokio::task::spawn_blocking(move || {
        readers.read(|store| {
            let mut agents = HashMap::<String, Vec<BackgroundWakeRecord>>::new();
            for wake in store.due_background_wakes(now, cursor, &processes, &recheck)? {
                agents.entry(wake.agent.clone()).or_default().push(wake);
            }
            Ok(WakeBatch {
                agents,
                cursor: store.high_water()?,
                deadline: store.next_background_wake(now)?,
                prune_at: store.next_background_wake_prune()?,
            })
        })
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Internal, "wake discovery reader failed"))?
}

pub(crate) async fn run_background_wakes(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    // Subscribe before the initial recovery read. Progress covers arming
    // and settlement without Events; the bus also carries monitor process exits.
    let mut progress = router.progress_receiver();
    router
        .inner
        .store
        .write(|s, _| s.ensure_background_wake_indexes())?;
    let mut tasks = JoinSet::new();
    let mut busy = HashMap::<String, AbortHandle>::new();
    let mut cursor = None;
    let mut retry_at = None;
    let mut prune_retry_not_before = i64::MIN;
    let mut recheck = HashSet::new();
    let mut skipped = HashMap::<String, HashSet<String>>::new();
    reporter.running("background_wake");
    while !*shutdown.borrow() {
        let now = now_ms();
        if retry_at.is_some_and(|at| now >= at) {
            retry_at = None;
        }
        let mut wake_at = retry_at;
        // Coalesce the previous burst. The snapshot includes all commits
        // before this subscription, including events missed through lag.
        let mut events = router.inner.bus.subscribe();
        progress.borrow_and_update();
        match collect_wakes(&router, now, cursor, std::mem::take(&mut recheck)).await {
            Ok(batch) => {
                cursor = Some(batch.cursor);
                if let Some(deadline) = batch.deadline {
                    wake_at = Some(wake_at.map_or(deadline, |old| old.min(deadline)));
                }
                for (agent, wakes) in batch.agents {
                    if let Entry::Vacant(entry) = busy.entry(agent.clone()) {
                        let router = router.clone();
                        entry.insert(tasks.spawn(async move {
                            let result = router.process_background_wakes(&wakes).await;
                            (agent, result.is_err().then_some(wakes))
                        }));
                    } else {
                        skipped
                            .entry(agent)
                            .or_default()
                            .extend(wakes.into_iter().map(|wake| wake.id));
                    }
                }
                if let Some(deadline) = batch.prune_at {
                    let deadline = deadline.max(prune_retry_not_before);
                    let next = if now < deadline {
                        deadline
                    } else {
                        // The writer rechecks exact settled rows. Read the next
                        // indexed deadline after this bounded deletion.
                        match router.prune_background_wakes(now).await {
                            Ok(()) => now,
                            Err(error) => {
                                crate::logging::record(
                                    &eliot_core::SecretPolicy::default(),
                                    "daemon.background_wake_prune_failed",
                                    &[],
                                    Some(&error),
                                );
                                prune_retry_not_before =
                                    now_ms().saturating_add(WAKE_PRUNE_ERROR_RETRY_MS);
                                prune_retry_not_before
                            }
                        }
                    };
                    wake_at = Some(wake_at.map_or(next, |old| old.min(next)));
                }
            }
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.background_wake_read_failed",
                    &[],
                    Some(&error),
                );
                // The failed snapshot consumed hints. Rebuild on recovery.
                cursor = None;
                let at = now.saturating_add(WAKE_ERROR_RETRY_MS);
                retry_at = Some(at);
                wake_at = Some(wake_at.map_or(at, |old| old.min(at)));
            }
        }
        loop {
            let timer = async move {
                if let Some(at) = wake_at {
                    let delay = Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64);
                    sleep_until(Instant::now() + delay).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        tasks.shutdown().await;
                        return Ok(());
                    }
                }
                _ = timer => break,
                _ = progress.changed() => break,
                _ = router.inner.monitoring.wake_hint() => break,
                event = events.recv() => {
                    if event.is_err() || event.is_ok_and(|e| {
                        e.kind.starts_with("agent.") || e.kind.starts_with("turn.")
                            || e.kind.starts_with("command.") || matches!(e.kind.as_str(), "process.exited" | "session.ended")
                    }) {
                        break;
                    }
                }
                result = tasks.join_next(), if !tasks.is_empty() => {
                    let mut joined = result;
                    let mut reread = false;
                    while let Some(result) = joined {
                        let (agent, success) = match result {
                            Ok((agent, failed)) => {
                                let success = failed.is_none();
                                if let Some(wakes) = failed {
                                    recheck.extend(wakes.into_iter().map(|wake| wake.id));
                                }
                                (Some(agent), success)
                            }
                            Err(error) => {
                                cursor = None;
                                crate::logging::record(
                                    &eliot_core::SecretPolicy::default(),
                                    "daemon.background_wake_process_failed",
                                    &[],
                                    None,
                                );
                                let agent = busy.iter().find(|(_, task)| task.id() == error.id());
                                (agent.map(|(agent, _)| agent.clone()), false)
                            }
                        };
                        if let Some(agent) = agent {
                            busy.remove(&agent);
                            if let Some(ids) = skipped.remove(&agent) {
                                recheck.extend(ids);
                                reread = true;
                            }
                        }
                        if !success {
                            let at = now_ms().saturating_add(WAKE_ERROR_RETRY_MS);
                            retry_at = Some(retry_at.map_or(at, |old| old.min(at)));
                            wake_at = Some(wake_at.map_or(at, |old| old.min(at)));
                        }
                        joined = tasks.try_join_next();
                    }
                    if reread {
                        // Reread a busy Agent after completion, never dispatch a stale snapshot.
                        break;
                    }
                }
            }
        }
    }
    tasks.shutdown().await;
    Ok(())
}

//! Restart capacity recovery. A generation that a daemon replacement left
//! `lost` or `stopped` keeps its reservation until a later daemon verifies,
//! outside the Store lock, that its custody closed.
//!
//! Boot inventories the retained fleet once. Afterwards each retained
//! generation reconciles by its own key: an exact exit wait or a scoped Store
//! event rechecks only that generation, concurrently with every other key.
//! Maintenance retries an incomplete lag inventory. Otherwise it only
//! re-probes watches that could not be armed.

use crate::platform::RestartCustody::{self, Closed, Retained};
#[cfg(target_os = "linux")]
use crate::platform::unix::wait_restart_exit;
#[cfg(windows)]
use crate::platform::windows::wait_restart_exit;
use crate::{
    bus::Bus, config::OnRestart, logging, restart_capacity, router::Router,
    rpc_latency::StoreHandle,
};
use eliot_core::{Error, Result, SecretPolicy};
use eliot_store::RetainedGeneration;
use std::{collections::HashMap, sync::Arc};
use tokio::{
    sync::{broadcast, mpsc},
    task::{AbortHandle, JoinSet},
};

pub(super) struct Pass {
    generations: Vec<RetainedGeneration>,
    events: broadcast::Receiver<eliot_core::Event>,
    retained: HashMap<String, KeyState>,
    exits: JoinSet<()>,
    exit_tx: mpsc::UnboundedSender<ExitFact>,
    exit_rx: mpsc::UnboundedReceiver<ExitFact>,
}

/// Per-agent follow state. One agent holds at most one retained generation.
/// At most one keyed recheck runs per tracked generation; outside a recheck
/// at most one live exit wait watches it. A replaced generation's in-flight
/// recheck is retired by the completion generation gate.
struct KeyState {
    generation: i64,
    row: Option<Arc<RetainedGeneration>>,
    missing: &'static str,
    committed: bool,
    watch: Option<AbortHandle>,
    seq: u64,
    inflight: bool,
    recheck_again: bool,
}

impl KeyState {
    fn pending(generation: i64) -> Self {
        Self {
            generation,
            row: None,
            missing: "",
            committed: false,
            watch: None,
            seq: 0,
            inflight: false,
            recheck_again: false,
        }
    }
}

/// One exit wait's verdict for its own key. Sequence numbers retire facts
/// from a wait that a recheck already replaced.
struct ExitFact {
    agent: String,
    generation: i64,
    seq: u64,
    exited: bool,
}

struct RecheckOutcome {
    generation: i64,
    body: RecheckBody,
}

enum RecheckBody {
    Gone,
    ReadFailed(Error),
    Probed {
        row: Arc<RetainedGeneration>,
        custody: RestartCustody,
    },
}

/// Subscribe before reading the rows. Boot registers every generation
/// before admission opens, so a Resume cannot race its own exit proof.
pub(super) async fn inventory(context: &Reconcile, boot: bool) -> Result<Pass> {
    let events = context.bus.subscribe();
    let generations = read_retained_rows(context, boot).await?;
    let (exit_tx, exit_rx) = mpsc::unbounded_channel();
    Ok(Pass {
        generations,
        events,
        retained: HashMap::new(),
        exits: JoinSet::new(),
        exit_tx,
        exit_rx,
    })
}

async fn read_retained_rows(context: &Reconcile, boot: bool) -> Result<Vec<RetainedGeneration>> {
    let mut generations = Vec::<RetainedGeneration>::new();
    loop {
        let after = generations.last().map(|g| g.agent.as_str());
        let page = {
            let store = context.store.readers().snapshot()?;
            store.restart_retained_generations(after)?
        };
        if page.is_empty() {
            break;
        }
        if boot {
            context.router.register_boot_custody(&page);
        }
        generations.extend(page);
    }
    Ok(generations)
}

/// Commit one probe result and publish its events in writer order. Returns
/// the settled custody and whether the Store write succeeded.
async fn commit_custody(
    context: &Reconcile,
    owner: &RetainedGeneration,
    custody: RestartCustody,
) -> (RestartCustody, bool) {
    // Publish in writer order. A refused release (e.g. a still-open
    // source) needs the same wait as any other missing proof.
    let mut store = context.store.admission().await;
    let mut commit = |proof| -> Result<()> {
        let events = restart_capacity::commit(&mut store, owner, proof)?;
        context.bus.publish(&events);
        context.router.note_events(&events);
        Ok(())
    };
    let mut custody = custody;
    if let Err(error) = commit(custody) {
        context.log("daemon.restart_capacity_failed", owner, &error);
        if !matches!(custody, Closed { .. }) {
            return (custody, false);
        }
        custody = Retained {
            missing: "commit_failed",
        };
        if error.is_persistence_failure() {
            return (custody, false);
        }
        if let Err(error) = commit(custody) {
            context.log("daemon.restart_wait_failed", owner, &error);
            return (custody, false);
        }
    }
    (custody, true)
}

/// A failed probe or retirement keeps this generation reserved.
async fn reconcile(context: Reconcile, generation: Arc<RetainedGeneration>) -> RestartCustody {
    let custody = restart_capacity::probe_custody(&context.store, Arc::clone(&generation))
        .await
        .unwrap_or_else(|error| {
            context.log("daemon.restart_custody_probe_failed", &generation, &error);
            Retained {
                missing: if error.code == eliot_core::ErrorCode::ProcessCustodyForeign {
                    "custody_namespace_foreign"
                } else {
                    "custody_probe_failed"
                },
            }
        });
    #[cfg(any(windows, target_os = "linux"))]
    if matches!(custody, Closed { .. })
        && let Err(error) = context.router.drain_retired_runtime(&generation).await
    {
        context.log("daemon.runtime_retirement_failed", &generation, &error);
        return Retained {
            missing: "runtime_source_drain_failed",
        };
    }
    custody
}

/// Rebuild one generation from a fresh Store row and OS readback, outside
/// the Store lock. The caller commits the result in completion order.
async fn recheck_key(context: Reconcile, agent: String, generation: i64) -> RecheckOutcome {
    let row = context
        .store
        .readers()
        .read(|store| store.restart_retained_generation(&agent, generation));
    let body = match row {
        Err(error) => RecheckBody::ReadFailed(error),
        Ok(None) => RecheckBody::Gone,
        Ok(Some(row)) => {
            let row = Arc::new(row);
            let custody = reconcile(context, Arc::clone(&row)).await;
            RecheckBody::Probed { row, custody }
        }
    };
    RecheckOutcome { generation, body }
}

/// Arm the single exit wait for a retained generation. The wait is a hint
/// only: it re-verifies liveness from the same row before sleeping, so an
/// exit that lands between the probe and this wait still wakes its own key.
fn arm_watch(
    context: &Reconcile,
    exits: &mut JoinSet<()>,
    exit_tx: &mpsc::UnboundedSender<ExitFact>,
    agent: &str,
    state: &mut KeyState,
    row: &Arc<RetainedGeneration>,
) {
    state.seq += 1;
    let fact = ExitFact {
        agent: agent.to_owned(),
        generation: state.generation,
        seq: state.seq,
        exited: false,
    };
    let missing = state.missing;
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (context, exits, exit_tx, fact, row, missing);
        state.watch = None;
        return;
    }
    #[cfg(any(windows, target_os = "linux"))]
    {
        let context = context.clone();
        let exit_tx = exit_tx.clone();
        let row = Arc::clone(row);
        state.watch = Some(exits.spawn(async move {
            let exited = match wait_restart_exit(&row, missing).await {
                Ok(exited) => exited,
                Err(error) => {
                    context.log("daemon.restart_exit_watch_failed", &row, &error);
                    false
                }
            };
            let _ = exit_tx.send(ExitFact { exited, ..fact });
        }));
    }
}

/// Drop the live wait so a recheck owns the key. The sequence bump retires
/// any fact the aborted wait already sent; the recheck rebuilds from a
/// fresh row, so no exit is lost.
fn abort_watch(state: &mut KeyState) {
    state.seq += 1;
    if let Some(watch) = state.watch.take() {
        watch.abort();
    }
}

fn spawn_recheck(
    context: &Reconcile,
    rechecks: &mut JoinSet<RecheckOutcome>,
    recheck_owners: &mut HashMap<tokio::task::Id, (String, i64)>,
    agent: String,
    generation: i64,
) {
    let task = rechecks.spawn(recheck_key(context.clone(), agent.clone(), generation));
    recheck_owners.insert(task.id(), (agent, generation));
}

/// Recheck one key without touching the rest of the fleet. Concurrent hints
/// for one key share a single recheck; a hint that lands mid-recheck runs
/// once more after it.
fn ensure_recheck(
    context: &Reconcile,
    retained: &mut HashMap<String, KeyState>,
    rechecks: &mut JoinSet<RecheckOutcome>,
    recheck_owners: &mut HashMap<tokio::task::Id, (String, i64)>,
    agent: &str,
) {
    let Some(state) = retained.get_mut(agent) else {
        return;
    };
    if state.inflight {
        state.recheck_again = true;
        return;
    }
    abort_watch(state);
    state.inflight = true;
    spawn_recheck(
        context,
        rechecks,
        recheck_owners,
        agent.to_owned(),
        state.generation,
    );
}

/// Re-read the fleet after broadcast lag: adopt new rows, drop stale keys,
/// and re-probe every retained generation through the keyed path.
async fn resync(
    context: &Reconcile,
    retained: &mut HashMap<String, KeyState>,
    rechecks: &mut JoinSet<RecheckOutcome>,
    recheck_owners: &mut HashMap<tokio::task::Id, (String, i64)>,
) -> Result<()> {
    // Keep all current keys and watches until every page is available.
    let rows = read_retained_rows(context, false).await?;
    let live: HashMap<&str, i64> = rows
        .iter()
        .map(|row| (row.agent.as_str(), row.generation))
        .collect();
    retained.retain(|agent, state| match live.get(agent.as_str()) {
        Some(generation) if *generation == state.generation => true,
        _ => {
            abort_watch(state);
            false
        }
    });
    for row in &rows {
        if !retained.contains_key(&row.agent) {
            retained.insert(row.agent.clone(), KeyState::pending(row.generation));
        }
        ensure_recheck(context, retained, rechecks, recheck_owners, &row.agent);
    }
    Ok(())
}

/// Exits and committed changes are hints only. Each hint rechecks its own
/// generation from a fresh Store row and OS readback; only boot, broadcast
/// lag, or missing evidence re-reads the fleet. A generation is released at
/// most once: concurrent hints for one tracked key share a single recheck,
/// completions for a replaced generation are dropped, and the release
/// itself stays one fenced Store transaction.
///
/// The boot inventory settles inside this same loop: each generation's
/// boot probe commits, releases its own Resume wait, and arms its watch
/// without waiting for the fleet. `boot_done` carries boot command
/// recovery's Resume retry flag; the follow Resume scan never runs before
/// it, so the boot and follow scans stay serialized.
pub(super) async fn follow(
    context: Reconcile,
    report: Pass,
    mut boot_done: tokio::sync::oneshot::Receiver<bool>,
    probes_done: tokio::sync::oneshot::Sender<()>,
) {
    use broadcast::error::RecvError;
    let Pass {
        generations,
        mut events,
        mut retained,
        mut exits,
        exit_tx,
        mut exit_rx,
    } = report;
    let mut boot = JoinSet::new();
    let mut boot_owners = HashMap::new();
    for generation in generations {
        let generation = Arc::new(generation);
        let task = boot.spawn(reconcile(context.clone(), generation.clone()));
        boot_owners.insert(task.id(), generation);
    }
    let mut rechecks = JoinSet::new();
    let mut recheck_owners = HashMap::new();
    let mut resume_scan = JoinSet::<Result<Option<Error>>>::new();
    let mut resume_pending = false;
    let mut resume_running = false;
    let mut boot_finished = false;
    let mut probes_done = Some(probes_done);
    let mut resync_pending = false;
    loop {
        // At this point every joined probe has settled its own generation.
        // Signal once, including when the boot inventory was empty.
        if boot.is_empty()
            && let Some(done) = probes_done.take()
        {
            logging::record(&context.policy, "daemon.capacity_reconciled", &[], None);
            let _ = done.send(());
        }
        if boot_finished
            && boot.is_empty()
            && retained.is_empty()
            && !resync_pending
            && !resume_pending
            && !resume_running
            && rechecks.is_empty()
            // The last completion can race a queued lost event or lag.
            && events.is_empty()
        {
            return;
        }
        let mut scan_completed = false;
        let mut maintenance = false;
        let mut lagged = false;
        tokio::select! {
            event = events.recv() => match event {
                Err(RecvError::Closed) => return,
                Err(RecvError::Lagged(_)) => {
                    // Missed hints invalidate every key. Rebuild from the
                    // same Store inventory and OS readback as boot, then
                    // rerun Resume recovery: a missed release may have freed
                    // a slot.
                    lagged = true;
                }
                Ok(event) => {
                    let scoped = event.agent.as_ref().zip(event.generation)
                        .is_some_and(|(agent, generation)| retained.get(agent)
                            .is_some_and(|state| state.generation == generation));
                    match event.kind.as_str() {
                        "capacity.released" if scoped || resume_pending || resume_running => {
                            resume_pending = true;
                            if scoped {
                                let agent = event.agent.clone().expect("scoped event names an agent");
                                ensure_recheck(&context, &mut retained, &mut rechecks, &mut recheck_owners, &agent);
                            }
                        }
                        "provider.hold_cleared" | "daemon.update_cancelled"
                            if resume_pending || resume_running => {}
                        "process.started" | "process.exited" | "process.unknown"
                        | "session.ended" | "agent.stopped" | "agent.lost"
                        | "source.closed" if scoped => {
                            let agent = event.agent.clone().expect("scoped event names an agent");
                            ensure_recheck(&context, &mut retained, &mut rechecks, &mut recheck_owners, &agent);
                        }
                        "agent.stopped" | "agent.lost" => {
                            // Unscoped: a scoped key matched the arm above. A
                            // new retained row may exist; the keyed recheck
                            // reads it, and a clean stop resolves to Gone
                            // without probing.
                            let (Some(agent), Some(generation)) =
                                (event.agent.clone(), event.generation)
                            else {
                                continue;
                            };
                            if let Some(mut state) = retained.remove(&agent) {
                                abort_watch(&mut state);
                            }
                            retained.insert(agent.clone(), KeyState::pending(generation));
                            ensure_recheck(&context, &mut retained, &mut rechecks, &mut recheck_owners, &agent);
                        }
                        _ => continue,
                    }
                }
            },
            fact = exit_rx.recv() => {
                let Some(fact) = fact else { continue };
                let current = retained.get(&fact.agent)
                    .map(|state| (state.generation, state.seq, state.inflight));
                let Some((generation, seq, inflight)) = current else { continue };
                if generation != fact.generation || seq != fact.seq {
                    continue;
                }
                if fact.exited {
                    ensure_recheck(&context, &mut retained, &mut rechecks, &mut recheck_owners, &fact.agent);
                } else if !inflight && let Some(state) = retained.get_mut(&fact.agent) {
                    // Nothing could be pinned, or the wait found no exit to
                    // report. The key stays fenced without a live watch
                    // until maintenance retries it.
                    state.watch = None;
                }
            },
            () = context.router.custody_wake().notified() => {
                maintenance = true;
            },
            completed = boot.join_next_with_id(), if !boot.is_empty() => {
                let Some(completed) = completed else { continue };
                let (id, result) = match completed {
                    Ok((id, custody)) => (id, Ok(custody)),
                    Err(error) => (error.id(), Err(error)),
                };
                let owner = boot_owners.remove(&id).expect("each boot probe has one generation");
                let custody = match result {
                    Ok(custody) => custody,
                    Err(error) => {
                        let failure = crate::maintenance::maintenance_join_error(
                            "restart reconciliation",
                            &error,
                        );
                        context.failure("daemon.restart_capacity_failed", &failure);
                        Retained {
                            missing: "probe_failed",
                        }
                    }
                };
                // Always commit, then release exactly this generation's
                // Resume wait. A raced discovery owns the key's
                // bookkeeping; the commit itself stays idempotent.
                let (custody, committed) = commit_custody(&context, &owner, custody).await;
                context.router.settle_boot_custody(
                    &owner.agent,
                    owner.generation,
                    matches!(custody, Closed { .. }),
                );
                if !retained.contains_key(&owner.agent)
                    && let Retained { missing } = custody
                {
                    let mut state = KeyState::pending(owner.generation);
                    state.row = Some(Arc::clone(&owner));
                    state.missing = missing;
                    state.committed = committed;
                    arm_watch(
                        &context,
                        &mut exits,
                        &exit_tx,
                        &owner.agent,
                        &mut state,
                        &owner,
                    );
                    retained.insert(owner.agent.clone(), state);
                }
            },
            done = &mut boot_done, if !boot_finished => {
                boot_finished = true;
                match done {
                    Ok(retry) => resume_pending |= retry,
                    Err(_) => {
                        context.failure(
                            "daemon.restart_agent_recovery_failed",
                            &Error::new(
                                eliot_core::ErrorCode::Unknown,
                                "restart boot recovery ended before reporting",
                            ),
                        );
                        resume_pending = true;
                    }
                }
            },
            completed = rechecks.join_next_with_id(), if !rechecks.is_empty() => {
                let Some(completed) = completed else { continue };
                let (id, result) = match completed {
                    Ok((id, outcome)) => (id, Ok(outcome)),
                    Err(error) => (error.id(), Err(error)),
                };
                let (agent, generation) =
                    recheck_owners.remove(&id).expect("each recheck has one key");
                let outcome = match result {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        let failure = crate::maintenance::maintenance_join_error(
                            "restart reconciliation",
                            &error,
                        );
                        context.failure("daemon.restart_capacity_failed", &failure);
                        // A replaced generation must not clear its
                        // successor's in-flight flag.
                        if let Some(state) = retained.get_mut(&agent)
                            && state.generation == generation
                        {
                            state.inflight = false;
                        }
                        continue;
                    }
                };
                let body = outcome.body;
                match body {
                    RecheckBody::Gone => {
                        // Only the tracked generation's absence removes the key.
                        let tracked = retained
                            .get(&agent)
                            .is_some_and(|state| state.generation == outcome.generation);
                        if tracked && retained.remove(&agent).is_some() {
                            resume_pending = true;
                        }
                    }
                    RecheckBody::ReadFailed(error) => {
                        context.failure("daemon.restart_capacity_recheck_failed", &error);
                        if let Some(state) = retained.get_mut(&agent)
                            && state.generation == outcome.generation
                        {
                            state.inflight = false;
                        }
                    }
                    RecheckBody::Probed { row, custody } => {
                        enum Next {
                            Released,
                            Retained,
                        }
                        let next = {
                            let state = match retained.get_mut(&agent) {
                                Some(state) if state.generation == outcome.generation => state,
                                // Dropped or replaced by a resync while the
                                // probe ran; the inventory is newer.
                                _ => continue,
                            };
                            state.inflight = false;
                            abort_watch(state);
                            // No writer when the retained reason has not
                            // changed since the last successful commit.
                            let skip = matches!(custody, Retained { missing }
                                if missing == state.missing && state.committed);
                            let (settled, committed) = if skip {
                                (custody, true)
                            } else {
                                commit_custody(&context, &row, custody).await
                            };
                            match settled {
                                Closed { .. } => Next::Released,
                                Retained { missing } => {
                                    state.row = Some(Arc::clone(&row));
                                    state.missing = missing;
                                    state.committed = committed;
                                    Next::Retained
                                }
                            }
                        };
                        match next {
                            Next::Released => {
                                retained.remove(&agent);
                                resume_pending = true;
                            }
                            Next::Retained => {
                                let again = retained.get_mut(&agent).map(|state| {
                                    std::mem::replace(&mut state.recheck_again, false)
                                }).unwrap_or(false);
                                if again {
                                    if let Some(state) = retained.get_mut(&agent) {
                                        state.inflight = true;
                                    }
                                    spawn_recheck(&context, &mut rechecks, &mut recheck_owners, agent, outcome.generation);
                                } else if let Some(state) = retained.get_mut(&agent) {
                                    let row = state.row.clone().expect("row stored on retain");
                                    arm_watch(&context, &mut exits, &exit_tx, &agent, state, &row);
                                }
                            }
                        }
                    }
                }
            },
            completed = resume_scan.join_next(), if !resume_scan.is_empty() => {
                scan_completed = true;
                resume_running = false;
                match completed {
                    Some(Ok(Ok(pending))) => resume_pending |= pending.is_some(),
                    Some(Ok(Err(error))) => {
                        context.failure("daemon.restart_agent_recovery_failed", &error);
                        resume_pending = true;
                    }
                    Some(Err(error)) => {
                        let failure = crate::maintenance::maintenance_join_error(
                            "restart agent recovery",
                            &error,
                        );
                        context.failure("daemon.restart_agent_recovery_failed", &failure);
                        resume_pending = true;
                    }
                    None => {}
                }
            },
            _ = exits.join_next(), if !exits.is_empty() => {
                // Watch tasks report through the keyed channel; reap their handles.
            }
        }
        if lagged || (maintenance && resync_pending) {
            // A Resume scan cannot rediscover a missed lost/stopped row.
            // Keep follow alive until a complete inventory succeeds.
            match resync(&context, &mut retained, &mut rechecks, &mut recheck_owners).await {
                Ok(()) => resync_pending = false,
                Err(error) => {
                    context.failure("daemon.restart_capacity_recheck_failed", &error);
                    resync_pending = true;
                }
            }
            resume_pending = true;
        }
        if maintenance {
            // Even a failed inventory must not starve known unarmed keys.
            // A successful resync already scheduled every retained key.
            let unresolved: Vec<String> = retained
                .iter()
                .filter(|(_, state)| !state.inflight && state.watch.is_none())
                .map(|(agent, _)| agent.clone())
                .collect();
            for agent in unresolved {
                ensure_recheck(
                    &context,
                    &mut retained,
                    &mut rechecks,
                    &mut recheck_owners,
                    &agent,
                );
            }
        }
        if boot_finished && resume_pending && !resume_running && !scan_completed {
            resume_pending = false;
            resume_running = true;
            let context = context.clone();
            resume_scan.spawn(async move {
                context
                    .router
                    .recover_restart_agents(context.on_restart)
                    .await
            });
        }
    }
}

#[derive(Clone)]
pub(super) struct Reconcile {
    pub(super) store: StoreHandle,
    pub(super) bus: Bus,
    pub(super) router: Router,
    pub(super) policy: Arc<SecretPolicy>,
    pub(super) on_restart: OnRestart,
}

impl Reconcile {
    fn failure(&self, event: &str, error: &Error) {
        logging::record(&self.policy, event, &[], Some(error));
    }

    fn log(&self, event: &str, generation: &RetainedGeneration, error: &Error) {
        let generation_text = generation.generation.to_string();
        logging::record(
            &self.policy,
            event,
            &[
                ("agent", generation.agent.as_str()),
                ("generation", generation_text.as_str()),
            ],
            Some(error),
        );
    }
}

//! Paged discovery and independent checks, serialized only within an Agent generation.

use super::{
    AgentKey, AttentionState, IncidentKind, Router, Trigger,
    delivery::persist_and_notify,
    incidents::{deliver_active_incident, persist_loss_report, retire_superseded_incidents},
    inspect_agent,
    observe::source_incident_recovered,
};
use eliot_core::Result;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit, oneshot},
    task::JoinSet,
};

const PAGE_SIZE: usize = 128;
// Match the reusable connections in ProjectionReaders::recycle.
const SWEEP_READERS: usize = 4;

#[derive(Clone, Copy)]
pub(super) enum Scan {
    Startup,
    Periodic,
    Lagged,
}

type Candidates = HashMap<AgentKey, Trigger>;

/// The event loop owns the index. A check shares only its own generation's
/// incidents and one coalesced follow-up with the loop.
pub(super) struct Checks {
    agents: HashMap<AgentKey, Arc<Mutex<AttentionState>>>,
    sweep_readers: Arc<Semaphore>,
    config: crate::config::AttentionConfig,
}

impl Checks {
    pub(super) fn new(config: crate::config::AttentionConfig) -> Self {
        Self {
            agents: HashMap::new(),
            sweep_readers: Arc::new(Semaphore::new(SWEEP_READERS)),
            config,
        }
    }

    pub(super) fn launch(
        &mut self,
        router: &Router,
        tasks: &mut JoinSet<()>,
        key: AgentKey,
        trigger: Trigger,
    ) {
        let state = self.agents.entry(key.clone()).or_default();
        let mut next = {
            let mut guard = state.lock().unwrap_or_else(|error| error.into_inner());
            guard.queue(trigger);
            if guard.in_flight {
                return;
            }
            guard.in_flight = true;
            guard.take_trigger()
        };
        let mut guard = CheckGuard {
            state: Arc::clone(state),
            sweep_readers: None,
            armed: true,
        };
        let router = router.clone();
        let config = self.config;
        let readers = Arc::clone(&self.sweep_readers);
        tasks.spawn(async move {
            while let Some(trigger) = next {
                guard.sweep_readers =
                    matches!(trigger, Trigger::Sweep).then(|| Arc::clone(&readers));
                if let Err(error) = run_check(&router, &guard, &key, config, trigger).await {
                    record_error("daemon.attention_check_failed", &error);
                }
                next = guard.follow_up();
            }
        });
    }

    pub(super) fn dispatch(
        &mut self,
        router: &Router,
        tasks: &mut JoinSet<()>,
        mut due: Candidates,
    ) {
        self.agents.retain(|key, state| {
            let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
            if state.in_flight {
                // This worker drains its own arrivals. Leave any newly
                // discovered Store trigger in due for launch to coalesce.
                return true;
            }
            // An idle or stopped Agent may no longer appear in the active
            // Store index but still need a recovery delivery or a loss retry.
            if let Some(trigger) = state.take_trigger() {
                due.entry(key.clone())
                    .and_modify(|old| *old = merge_trigger(*old, trigger))
                    .or_insert(trigger);
            } else if !state.active.is_empty() {
                due.entry(key.clone()).or_insert(Trigger::Sweep);
            }
            // A parked loss retry keeps its entry: a later pass fires it
            // once the hold's deadline lets take_trigger release it.
            due.contains_key(key) || state.retry_loss_seq.is_some()
        });
        for (key, trigger) in due {
            self.launch(router, tasks, key, trigger);
        }
    }
}

impl AttentionState {
    fn queue(&mut self, trigger: Trigger) {
        if !matches!(trigger, Trigger::Sweep)
            && let Some(wake) = self.sweep_waiter.take()
        {
            let _ = wake.send(());
        }
        self.pending = Some(
            self.pending
                .map_or(trigger, |old| merge_trigger(old, trigger)),
        );
    }

    fn take_trigger(&mut self) -> Option<Trigger> {
        // A resume parked on a provider hold fires only at the hold's own
        // deadline, not on the next pass.
        if let Some(event_seq) = self.retry_loss_seq
            && crate::common::now_ms() >= self.retry_loss_after
        {
            self.retry_loss_seq = None;
            self.retry_loss_after = 0;
            self.queue(Trigger::AgentLost { event_seq });
        }
        self.pending.take()
    }
}

pub(super) struct CheckGuard {
    pub(super) state: Arc<Mutex<AttentionState>>,
    sweep_readers: Option<Arc<Semaphore>>,
    armed: bool,
}

impl CheckGuard {
    /// An event for this generation must not wait behind unrelated sweeps.
    /// Promote its current read; the worker still drains the exact pending trigger.
    pub(super) async fn read_slot(&self) -> Option<SemaphorePermit<'_>> {
        let readers = self.sweep_readers.as_ref()?;
        let state = &self.state;
        if let Ok(slot) = readers.try_acquire() {
            return Some(slot);
        }
        let (wake, event) = oneshot::channel();
        {
            let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
            if state.pending.is_some_and(|t| !matches!(t, Trigger::Sweep)) {
                return None;
            }
            state.sweep_waiter = Some(wake);
        }
        let slot = tokio::select! {
            permit = readers.acquire() => Some(permit.expect("sweep readers stay open")),
            _ = event => None,
        };
        state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sweep_waiter = None;
        slot
    }

    fn follow_up(&mut self) -> Option<Trigger> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.pending.is_some() {
            return state.take_trigger();
        }
        // Release under the same lock as the empty check. A racing launch
        // either queued work above or will start the next worker itself.
        state.in_flight = false;
        self.armed = false;
        None
    }
}

impl Drop for CheckGuard {
    fn drop(&mut self) {
        if self.armed {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .in_flight = false;
        }
    }
}

fn merge_trigger(current: Trigger, incoming: Trigger) -> Trigger {
    match (current, incoming) {
        (Trigger::AgentLost { event_seq: old }, Trigger::AgentLost { event_seq }) => {
            Trigger::AgentLost {
                event_seq: old.max(event_seq),
            }
        }
        (_, lost @ Trigger::AgentLost { .. }) => lost,
        (lost @ Trigger::AgentLost { .. }, _) => lost,
        (
            Trigger::SourceEvent {
                event_seq: current,
                recovery_due: current_due,
            },
            Trigger::SourceEvent {
                event_seq,
                recovery_due,
            },
        ) => Trigger::SourceEvent {
            event_seq: current.max(event_seq),
            recovery_due: current_due || recovery_due,
        },
        // A periodic recovery read is still due when a tool-only event
        // shares its check. Keep the event sequence for reporting.
        (Trigger::SourceEvent { event_seq, .. }, Trigger::Sweep)
        | (Trigger::Sweep, Trigger::SourceEvent { event_seq, .. }) => Trigger::SourceEvent {
            event_seq,
            recovery_due: true,
        },
        (Trigger::Sweep, Trigger::Sweep) => Trigger::Sweep,
    }
}

fn record_error(event: &'static str, error: &eliot_core::Error) {
    crate::logging::record(
        &eliot_core::SecretPolicy::default(),
        event,
        &[],
        Some(error),
    );
}

// Only discovery owns a cursor. Checks are spawned into the main worker's
// JoinSet, so even a long native probe cannot hold up the next scan.
pub(super) async fn discover(router: Router, scan: Scan) -> Candidates {
    let started = Instant::now();
    let mut due = Candidates::new();
    if matches!(scan, Scan::Startup | Scan::Lagged)
        && let Err(error) = retained_losses(&router, &mut due).await
    {
        record_error("daemon.attention_startup_losses_failed", &error);
    }
    if let Err(error) = scan_agents(&router, scan, &mut due).await {
        record_error("daemon.attention_scan_failed", &error);
    }
    crate::logging::record_debug(
        &eliot_core::SecretPolicy::default(),
        "daemon.attention_sweep",
        &[],
        &[("elapsed_us", started.elapsed().as_micros() as u64)],
    );
    due
}

async fn retained_losses(router: &Router, due: &mut Candidates) -> Result<()> {
    let mut after = None;
    loop {
        let page = router
            .inner
            .store
            .read(|snapshot| snapshot.startup_lost_agents(PAGE_SIZE, after))?;
        let Some(last) = page.last() else {
            return Ok(());
        };
        after = Some((last.updated_at, last.agent_num));
        for loss in page {
            if let Some(event_seq) = loss.event_seq {
                let key = AgentKey {
                    agent: loss.agent,
                    generation: loss.generation,
                };
                due.insert(key, Trigger::AgentLost { event_seq });
            }
        }
    }
}

async fn scan_agents(router: &Router, scan: Scan, due: &mut Candidates) -> Result<()> {
    let mut after: Option<String> = None;
    loop {
        let page = router
            .read_snapshot(move |store| match scan {
                Scan::Startup | Scan::Periodic => {
                    store.list_attention_agents(after.as_deref(), PAGE_SIZE)
                }
                Scan::Lagged => store
                    .list_agents(after.as_deref(), PAGE_SIZE)
                    .map(|page| page.0),
            })
            .await?;
        let Some(last) = page.last() else {
            return Ok(());
        };
        after = Some(last.id.clone());
        for agent in page {
            let key = AgentKey {
                agent: agent.id,
                generation: agent.generation,
            };
            due.entry(key).or_insert(Trigger::Sweep);
        }
    }
}

async fn run_check(
    router: &Router,
    check: &CheckGuard,
    key: &AgentKey,
    config: crate::config::AttentionConfig,
    trigger: Trigger,
) -> Result<()> {
    let state = &check.state;
    let active = !state
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .active
        .is_empty();
    if active {
        retire_superseded_incidents(router, state, key).await?;
        retry_pending_deliveries(router, state).await;
    }
    inspect_agent(router, check, &key.agent, key.generation, config, trigger).await
}

async fn retry_pending_deliveries(router: &Router, state: &Arc<Mutex<AttentionState>>) {
    let pending = {
        let state = state.lock().unwrap_or_else(|error| error.into_inner());
        state
            .active
            .iter()
            .filter(|(_, incident)| {
                incident.incident_delivery.is_some() || incident.recovery_delivery.is_some()
            })
            .map(|(key, incident)| (key.clone(), incident.clone()))
            .collect::<Vec<_>>()
    };
    for (key, incident) in pending {
        let result = if incident.is_loss {
            persist_loss_report(router, state, &key).await
        } else if incident.incident_delivery.is_some() {
            // Do not send a stale warning. Normal capture will report recovery.
            if key.kind == IncidentKind::SourceUnhealthy {
                match source_incident_recovered(router, &key.agent, key.generation).await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => {
                        record_error("daemon.attention_source_health_read_failed", &error);
                        continue;
                    }
                }
            }
            deliver_active_incident(router, state, &key)
                .await
                .map(|_| ())
        } else if let Some(delivery) = incident.recovery_delivery {
            persist_and_notify(router, &delivery).await.map(|_| {
                state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .active
                    .remove(&key);
            })
        } else {
            continue;
        };
        if let Err(error) = result {
            record_error("daemon.attention_delivery_retry_failed", &error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parked_loss_retry_waits_for_the_hold_deadline() {
        let mut state = AttentionState {
            retry_loss_seq: Some(7),
            retry_loss_after: crate::common::now_ms() + 60_000,
            ..Default::default()
        };
        assert!(state.take_trigger().is_none());
        assert_eq!(state.retry_loss_seq, Some(7));
    }

    #[test]
    fn expired_loss_retry_fires_and_clears() {
        let mut state = AttentionState {
            retry_loss_seq: Some(7),
            retry_loss_after: crate::common::now_ms() - 1,
            ..Default::default()
        };
        let trigger = state.take_trigger().expect("expired retry fires");
        assert!(matches!(trigger, Trigger::AgentLost { event_seq: 7 }));
        assert_eq!(state.retry_loss_seq, None);
        assert_eq!(state.retry_loss_after, 0);
    }
}

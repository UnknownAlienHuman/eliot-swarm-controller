//! One check at a time per generation, independent of slow native probes.
use super::{AgentKey, Router, inspect_agent};
use eliot_core::Result;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Instant,
};
use tokio::{sync::Mutex, task::JoinSet};

const PAGE_SIZE: usize = 128;

#[derive(Clone, Copy)]
pub(super) enum Scan {
    Startup,
    Periodic,
    Lagged,
}

type Candidates = HashSet<AgentKey>;

#[derive(Default)]
pub(super) struct Check {
    pub asked: Option<(&'static str, i64, i64)>,
    pub retry_loss_after: Option<i64>,
    pub open: bool,
}

#[derive(Default)]
pub(super) struct Checks(HashMap<AgentKey, Arc<Mutex<Check>>>);

impl Checks {
    pub(super) fn launch(&mut self, router: &Router, tasks: &mut JoinSet<()>, key: AgentKey) {
        let check = self.0.entry(key.clone()).or_default();
        // The map and the running check each hold one reference. At most
        // one more check needs to read the current state after a burst.
        if Arc::strong_count(check) > 2 {
            return;
        }
        let check = Arc::clone(check);
        let router = router.clone();
        tasks.spawn(async move {
            let mut check = check.lock().await;
            if let Err(error) = inspect_agent(&router, &key, &mut check).await {
                record_error("daemon.attention_check_failed", &error);
            }
        });
    }

    pub(super) fn dispatch(
        &mut self,
        router: &Router,
        tasks: &mut JoinSet<()>,
        mut due: Candidates,
    ) {
        self.0.retain(|key, check| {
            if let Some(check) = Arc::get_mut(check) {
                let check = check.get_mut();
                if check.open || check.retry_loss_after.is_some() {
                    due.insert(key.clone());
                }
                due.contains(key)
            } else {
                true
            }
        });
        for key in due {
            self.launch(router, tasks, key);
        }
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
            if loss.event_seq.is_some() {
                let key = AgentKey {
                    agent: loss.agent,
                    generation: loss.generation,
                };
                due.insert(key);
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
            due.insert(key);
        }
    }
}

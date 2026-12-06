//! Store writer operation for the variable-write FIFO.
use super::StoreLock;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{Result, api::VarSetResponse};
use eliot_plugin::sync::LockExt;
use eliot_store::{GroupedVarSet, MAX_VAR_WRITE_GROUP};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

pub(crate) struct PendingVarWrite {
    pub(crate) write: GroupedVarSet,
    pub(crate) queued_at: Option<Instant>,
    pub(crate) reply: oneshot::Sender<Result<VarWriteReceipt>>,
}

pub(crate) struct VarWriteReceipt {
    pub(crate) value: VarSetResponse,
    pub(crate) commit: Option<(Instant, Duration)>,
    pub(crate) writer_wait: Duration,
}

#[derive(Default)]
pub(crate) struct VarWriteQueue {
    pub(crate) pending: VecDeque<PendingVarWrite>,
    pub(crate) active: bool,
    pub(crate) closed: bool,
}

pub(crate) struct VarWriteDelivery {
    pub(crate) reply: oneshot::Sender<Result<VarWriteReceipt>>,
    pub(crate) outcome: Result<VarWriteReceipt>,
}

impl StoreLock {
    /// Select the ready FIFO after acquiring the writer. The queue lock
    /// makes retirement visible before a new enqueuer elects a worker.
    pub(crate) async fn commit_var_write_batch(
        &self,
        queue: Arc<Mutex<VarWriteQueue>>,
        bus: Bus,
    ) -> Option<Vec<VarWriteDelivery>> {
        let mut store = self.lock().await;
        let acquired_at = Instant::now();
        let pending: Vec<_> = {
            let mut queue = queue.lock_recover();
            if queue.pending.is_empty() {
                queue.active = false;
                return None;
            }
            let count = queue.pending.len().min(MAX_VAR_WRITE_GROUP);
            queue.pending.drain(..count).collect()
        };
        let (writes, waiters): (Vec<_>, Vec<_>) = pending
            .into_iter()
            .map(|entry| (entry.write, (entry.queued_at, entry.reply)))
            .unzip();
        let (results, commit) = if waiters.iter().any(|(queued_at, _)| queued_at.is_some()) {
            eliot_store::observe_commit(|| store.var_set_group(&writes, now_ms()))
        } else {
            (store.var_set_group(&writes, now_ms()), None)
        };
        // Each Owner audit precedes its write. Publish after COMMIT and
        // before another writer can publish a later event sequence.
        for outcome in &results {
            if let Some(event) = &outcome.audit {
                bus.publish(std::slice::from_ref(event));
            }
            if let Ok(change) = &outcome.result {
                bus.publish(&change.events);
            }
        }
        drop(store);
        Some(
            waiters
                .into_iter()
                .zip(results)
                .map(|((queued_at, reply), outcome)| VarWriteDelivery {
                    reply,
                    outcome: outcome.result.map(|change| VarWriteReceipt {
                        value: change.value,
                        commit: commit.filter(|_| queued_at.is_some() && !change.events.is_empty()),
                        writer_wait: queued_at.map_or(Duration::ZERO, |queued| {
                            acquired_at.saturating_duration_since(queued)
                        }),
                    }),
                })
                .collect(),
        )
    }
}

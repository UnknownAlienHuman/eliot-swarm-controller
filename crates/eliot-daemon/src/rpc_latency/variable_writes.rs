//! Store-owned variable-write FIFO and worker lifecycle.
use super::StoreLock;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{
    Error, ErrorCode, Result,
    api::{VarSetRequest, VarSetResponse},
};
use eliot_plugin::sync::LockExt;
use eliot_store::{GroupedVarSet, MAX_VAR_WRITE_GROUP, VarSetAudit};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch};

struct PendingVarWrite {
    write: GroupedVarSet,
    queued_at: Option<Instant>,
    reply: oneshot::Sender<Result<VarWriteReceipt>>,
}

pub(crate) struct VarWriteReceipt {
    pub(crate) value: VarSetResponse,
    pub(crate) commit: Option<(Instant, Duration)>,
    pub(crate) writer_wait: Duration,
}

#[derive(Default)]
pub(super) struct VarWriteQueue {
    pending: VecDeque<PendingVarWrite>,
    active: bool,
    closed: bool,
}

impl VarWriteQueue {
    fn fail_pending(&mut self, message: &'static str) {
        self.active = false;
        for write in self.pending.drain(..) {
            let _ = write
                .reply
                .send(Err(Error::new(ErrorCode::Unknown, message)));
        }
    }
}

struct VarWorkerGuard<'a> {
    queue: &'a Mutex<VarWriteQueue>,
    progress: &'a watch::Sender<u64>,
    armed: bool,
}

impl Drop for VarWorkerGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut queue = self.queue.lock_recover();
            queue.closed = true;
            queue.fail_pending("variable writer ended without a result");
            drop(queue);
            self.progress
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }
}

impl StoreLock {
    pub(crate) fn queue_var_write(
        self: &Arc<Self>,
        bus: &Bus,
        progress: &watch::Sender<u64>,
        principal: String,
        request: &VarSetRequest,
        audit: Option<VarSetAudit>,
    ) -> Result<oneshot::Receiver<Result<VarWriteReceipt>>> {
        let (reply, received) = oneshot::channel();
        let mut queue = self.var_writes.lock_recover();
        if queue.closed {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "variable write admission is closed",
            ));
        }
        if queue.pending.len() >= MAX_VAR_WRITE_GROUP * 2 {
            return Err(Error::new(
                ErrorCode::Busy,
                "variable write queue is full; nothing admitted",
            ));
        }
        queue.pending.push_back(PendingVarWrite {
            write: GroupedVarSet {
                principal,
                request: request.clone(),
                audit,
            },
            queued_at: super::observes_admission().then(Instant::now),
            reply,
        });
        // Admission and worker retirement share the queue lock, including
        // when the caller drops the receipt. Shutdown closes admission under
        // that same lock before taking the join handle.
        if !queue.active {
            let mut worker = self
                .var_worker
                .try_lock()
                .expect("open variable queue has no shutdown joiner");
            let store = Arc::clone(self);
            let bus = bus.clone();
            let progress = progress.clone();
            queue.active = true;
            *worker = Some(tokio::spawn(async move {
                store.flush_var_writes(&bus, &progress).await;
            }));
        }
        Ok(received)
    }

    async fn flush_var_writes(&self, bus: &Bus, progress: &watch::Sender<u64>) {
        let mut failure = VarWorkerGuard {
            queue: &self.var_writes,
            progress,
            armed: true,
        };
        loop {
            let mut store = self.lock().await;
            let acquired_at = Instant::now();
            let pending: Vec<_> = {
                let mut queue = self.var_writes.lock_recover();
                if queue.pending.is_empty() {
                    queue.active = false;
                    failure.armed = false;
                    return;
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
            progress.send_modify(|value| *value = value.wrapping_add(1));
            for ((queued_at, reply), outcome) in waiters.into_iter().zip(results) {
                let _ = reply.send(outcome.result.map(|change| VarWriteReceipt {
                    value: change.value,
                    commit: commit.filter(|_| queued_at.is_some() && !change.events.is_empty()),
                    writer_wait: queued_at.map_or(Duration::ZERO, |queued| {
                        acquired_at.saturating_duration_since(queued)
                    }),
                }));
            }
        }
    }

    pub(crate) async fn finish_var_writes(&self) {
        self.var_writes.lock_recover().closed = true;
        // Borrow the handle so a cancelled shutdown caller leaves it for
        // the daemon's final join.
        let mut worker = self.var_worker.lock().await;
        if let Some(join) = worker.as_mut()
            && join.await.is_err()
        {
            self.var_writes
                .lock_recover()
                .fail_pending("variable writer task ended without a result");
        }
        worker.take();
    }
}

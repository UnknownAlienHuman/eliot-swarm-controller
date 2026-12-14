//! The Store owns queued writes. Only live RPC reply channels stay here.
use super::StoreLock;
use crate::rpc_latency::StoreChecks as _;
use crate::{bus::Bus, common::now_ms};
use eliot_core::{
    Error, ErrorCode, Result,
    api::{VarSetRequest, VarSetResponse, WorkerTaskHealth, WorkerTaskStatus},
};
use eliot_plugin::sync::LockExt;
use eliot_store::{GroupedVarSet, VarSetAdmission, VarSetAudit, VarSetGroupOutcome};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch};

struct VarWaiter {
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
    waiters: HashMap<String, Vec<VarWaiter>>,
    active: bool,
    closed: bool,
    retry_pending: bool,
    last_failure: Option<ErrorCode>,
    restart_count: u32,
}

impl VarWriteQueue {
    fn fail_pending(&mut self, code: ErrorCode, message: &'static str) {
        self.active = false;
        self.retry_pending = true;
        self.last_failure = Some(code);
        for write in self.waiters.drain().flat_map(|(_, waiters)| waiters) {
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
            queue.fail_pending(ErrorCode::Unknown, "variable writer ended without a result");
            drop(queue);
            self.progress
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }
}

fn publish_group(bus: &Bus, outcomes: &[VarSetGroupOutcome]) {
    for outcome in outcomes {
        if let Some(event) = &outcome.audit {
            bus.publish(std::slice::from_ref(event));
        }
        if let Ok(change) = &outcome.result {
            bus.publish(&change.events);
        }
    }
}

impl StoreLock {
    pub(crate) fn var_worker_status(&self) -> WorkerTaskStatus {
        let queue = self.var_writes.lock_recover();
        let health = if queue.active {
            WorkerTaskHealth::Running
        } else if queue.retry_pending {
            WorkerTaskHealth::Failed
        } else {
            WorkerTaskHealth::Stopped
        };
        let failure = queue
            .last_failure
            .as_ref()
            .map(|code| code.as_str().to_owned());
        WorkerTaskStatus {
            name: "variable_writes".to_owned(),
            health,
            registration_missing: false,
            failure_code: if queue.retry_pending {
                failure.clone()
            } else {
                None
            },
            last_failure: failure,
            restart_count: queue.restart_count,
        }
    }

    pub(crate) async fn queue_var_write(
        self: &Arc<Self>,
        bus: &Bus,
        progress: &watch::Sender<u64>,
        principal: String,
        request: VarSetRequest,
        audit: Option<VarSetAudit>,
    ) -> Result<(oneshot::Receiver<Result<VarWriteReceipt>>, bool)> {
        let queued_at = super::observes_admission().then(Instant::now);
        // Serialize waiter registration with drain and shutdown on this
        // queue. No cancellation point separates COMMIT from the wake.
        let mut store = self.group_admission().await;
        let mut queue = self.var_writes.lock_recover();
        if queue.closed {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "variable write admission is closed",
            ));
        }
        let write = GroupedVarSet {
            principal,
            request,
            audit,
        };
        let admission = store.enqueue_var_set(&write, now_ms())?;
        let (reply, received) = oneshot::channel();
        if let VarSetAdmission::Retained(value) = admission {
            let _ = reply.send(Ok(VarWriteReceipt {
                value,
                commit: None,
                writer_wait: Duration::ZERO,
            }));
            return Ok((received, false));
        }
        queue
            .waiters
            .entry(write.request.id)
            .or_default()
            .push(VarWaiter { queued_at, reply });
        self.start_var_worker(&mut queue, bus, progress);
        Ok((received, matches!(admission, VarSetAdmission::New)))
    }

    pub(crate) fn resume_var_writes(
        self: &Arc<Self>,
        bus: &Bus,
        progress: &watch::Sender<u64>,
        recovered: bool,
    ) {
        let mut queue = self.var_writes.lock_recover();
        if recovered || queue.retry_pending {
            self.start_var_worker(&mut queue, bus, progress);
        }
    }

    fn start_var_worker(
        self: &Arc<Self>,
        queue: &mut VarWriteQueue,
        bus: &Bus,
        progress: &watch::Sender<u64>,
    ) {
        if queue.closed || queue.active {
            return;
        }
        let mut worker = self
            .var_worker
            .try_lock()
            .expect("open variable queue has no shutdown joiner");
        let store = Arc::clone(self);
        let bus = bus.clone();
        let progress = progress.clone();
        queue.active = true;
        if queue.retry_pending {
            queue.restart_count = queue.restart_count.saturating_add(1);
            queue.retry_pending = false;
        }
        *worker = Some(tokio::spawn(async move {
            store.flush_var_writes(&bus, &progress).await;
        }));
    }

    async fn flush_var_writes(&self, bus: &Bus, progress: &watch::Sender<u64>) {
        let mut failure = VarWorkerGuard {
            queue: &self.var_writes,
            progress,
            armed: true,
        };
        loop {
            'group: {
                let mut store = self.admission().await;
                let mut queue = self.var_writes.lock_recover();
                let acquired_at = Instant::now();
                let (results, commit) =
                    eliot_store::observe_commit(|| store.drain_var_write_group(now_ms()));
                let results = match results {
                    Ok(results) if !results.is_empty() => results,
                    // Busy with a healthy writer means no transaction survived.
                    // Keep the waiters and reread the durable head after letting
                    // other writers run. An uncertain commit must go through
                    // writer recovery instead, and shutdown must be able to join.
                    Err(error)
                        if error.code == ErrorCode::Busy
                            && !store.is_write_faulted()
                            && !queue.closed =>
                    {
                        break 'group;
                    }
                    result => {
                        queue.active = false;
                        failure.armed = false;
                        // A non-lock failure can leave pending rows even when
                        // no writer recovery is needed. Recheck on maintenance.
                        if result.is_err() || !queue.waiters.is_empty() {
                            queue.fail_pending(
                                result.err().map_or(ErrorCode::Unknown, |error| error.code),
                                "variable write settlement unconfirmed; retry with the same id",
                            );
                            progress.send_modify(|value| *value = value.wrapping_add(1));
                        }
                        return;
                    }
                };
                // Publish in commit order, then detach exactly this group's
                // waiters before another caller can observe a final receipt.
                publish_group(bus, &results);
                let deliveries: Vec<_> = {
                    results
                        .into_iter()
                        .filter_map(|outcome| {
                            queue
                                .waiters
                                .remove(&outcome.id)
                                .map(|waiters| (waiters, outcome.result))
                        })
                        .collect()
                };
                drop(queue);
                drop(store);
                progress.send_modify(|value| *value = value.wrapping_add(1));
                for (waiters, result) in deliveries {
                    for VarWaiter { queued_at, reply } in waiters {
                        let _ = reply.send(result.as_ref().map_err(Clone::clone).map(|change| {
                            VarWriteReceipt {
                                value: change.value.clone(),
                                commit: commit.filter(|_| queued_at.is_some()),
                                writer_wait: queued_at.map_or(Duration::ZERO, |queued| {
                                    acquired_at.saturating_duration_since(queued)
                                }),
                            }
                        }));
                    }
                }
            }
            // A recovered backlog can otherwise run many synchronous group
            // commits in one poll when the writer is uncontended.
            tokio::task::yield_now().await;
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
            self.var_writes.lock_recover().fail_pending(
                ErrorCode::Unknown,
                "variable writer task ended without a result",
            );
        }
        worker.take();
    }
}

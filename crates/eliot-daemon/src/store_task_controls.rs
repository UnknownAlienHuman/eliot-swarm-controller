//! Store operations that acknowledge Task controls after journal durability.
use crate::{
    bus::Bus,
    common::now_ms,
    rpc_latency::{StoreGuard, StoreLock, measure_admission, record_owner_ack},
    update_backup::{PendingTaskControl, witness_task_control},
};
use eliot_core::{
    Error, ErrorCode, RemoteCallContext, Result, SecretPolicy,
    api::{OwnerInboxItemRef, TaskControlResponse, TaskResumeRequest, TaskStopRequest},
};
use eliot_plugin::sync::LockExt;
use eliot_store::{Change, Store};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
};
use tokio::{
    sync::{MutexGuard, OwnedMutexGuard},
    task::JoinHandle,
};

struct ControlWitness {
    append: OwnedMutexGuard<()>,
    seq: i64,
    hash: String,
    outcome: Result<()>,
}

fn start_witness(
    root: &Path,
    append: OwnedMutexGuard<()>,
    watermark: (i64, String),
    pending: PendingTaskControl,
    successor: Option<PendingTaskControl>,
) -> JoinHandle<ControlWitness> {
    let root = root.to_owned();
    // A dropped request leaves the append lane with the blocking worker
    // until it stops touching the file. Unacknowledged frames stay pending.
    tokio::task::spawn_blocking(move || {
        let outcome = witness_task_control(&root, &watermark, &pending, successor.as_ref());
        let (seq, hash, _) = pending;
        ControlWitness {
            append,
            seq,
            hash,
            outcome,
        }
    })
}

async fn wait_for_witness(job: JoinHandle<ControlWitness>) -> Result<ControlWitness> {
    job.await.map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "Task control journal worker did not finish",
        )
    })
}

pub(crate) enum TaskControlCaller {
    Local(String),
    ProjectManager(String),
    Remote {
        call: Box<RemoteCallContext>,
        grant_revision: u64,
    },
}

pub(crate) struct TaskControlContext {
    pub(crate) caller: TaskControlCaller,
    pub(crate) inbox_decision: Option<(OwnerInboxItemRef, String)>,
    pub(crate) data_root: PathBuf,
    pub(crate) secrets: Arc<Mutex<HashSet<String>>>,
    pub(crate) bus: Bus,
}

impl TaskControlContext {
    fn check_decision(&self, store: &Store) -> Result<()> {
        if let Some((item, action_id)) = &self.inbox_decision {
            store.check_owner_decision(item, action_id, now_ms())?;
        }
        Ok(())
    }

    fn admit(
        &self,
        store: &mut Store,
        mutate: impl FnOnce(&mut Store, &str) -> Result<Change<TaskControlResponse>>,
    ) -> Result<Change<TaskControlResponse>> {
        measure_admission(|| match &self.caller {
            TaskControlCaller::Local(principal) => mutate(store, principal),
            TaskControlCaller::ProjectManager(actor) => {
                store.as_project_task_manager(actor, mutate)
            }
            TaskControlCaller::Remote {
                call,
                grant_revision,
            } => store.as_remote_manager(call, *grant_revision, mutate),
        })
    }
}

impl StoreLock {
    pub(crate) async fn commit_task_stop(
        self: &Arc<Self>,
        request: TaskStopRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let (mut store, admission) = self.lock_task_control_admission().await;
        context.check_decision(&store)?;
        // Admit the pause behind earlier pending records. The dispatcher
        // must see the committed fact even if the journal append fails.
        let change = context.admit(&mut store, |store, principal| {
            store.stop_task(principal, &request, &policy, now_ms())
        })?;
        self.task_control_journal.stop_committed.send_replace(());
        drop(admission);
        let id =
            matches!(&context.caller, TaskControlCaller::Local(_)).then_some(request.id.as_str());
        let (_store, durability) = self
            .flush_task_controls(store, &context.data_root, &context.secrets, id)
            .await;
        if durability.is_ok() {
            record_owner_ack();
        }
        context.bus.publish(&change.events);
        durability?;
        Ok(change.value)
    }

    pub(crate) async fn commit_task_resume(
        self: &Arc<Self>,
        request: TaskResumeRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let (mut store, admission) = self.lock_task_control_admission().await;
        if self.task_control_journal.failed.load(Ordering::Relaxed) {
            // Preserve the pre-admission fence after a known journal failure.
            let (next, durability) = self
                .flush_task_controls(store, &context.data_root, &context.secrets, None)
                .await;
            durability?;
            store = next;
        }
        context.check_decision(&store)?;
        // Order the committed intent behind earlier frames. Runtime dispatch
        // and the RPC receipt still wait for the journal acknowledgement.
        let change = context.admit(&mut store, |store, principal| {
            store.resume_task(principal, &request, &policy, now_ms())
        })?;
        drop(admission);
        let id =
            matches!(&context.caller, TaskControlCaller::Local(_)).then_some(request.id.as_str());
        let (_store, durability) = self
            .flush_task_controls(store, &context.data_root, &context.secrets, id)
            .await;
        durability?;
        record_owner_ack();
        context.bus.publish(&change.events);
        Ok(change.value)
    }

    async fn lock_task_control_admission(&self) -> (StoreGuard<'_>, MutexGuard<'_, ()>) {
        let store = self.lock().await;
        if let Ok(admission) = self.task_control_journal.admission.try_lock() {
            return (store, admission);
        }
        // A preflush owns admission and may need the writer to settle its
        // predecessors. Wait outside Store, then keep our place at admission.
        drop(store);
        let admission = self.task_control_journal.admission.lock().await;
        (self.lock().await, admission)
    }

    pub(crate) async fn lock_after_task_controls<'a>(
        self: &'a Arc<Self>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
        owner_gate: bool,
    ) -> Result<(StoreGuard<'a>, MutexGuard<'a, ()>)> {
        // Reserve the next control admission while draining its predecessors.
        // Without this fence a stream of Stops can keep a Resume waiting for
        // an empty outbox indefinitely.
        let admission = self.task_control_journal.admission.lock().await;
        let mut store = if owner_gate {
            self.lock_owner_gate().await?
        } else {
            self.lock().await
        };
        while store.pending_task_control(None)?.is_some() {
            let (next, durability) = self.flush_task_controls(store, root, secrets, None).await;
            durability?;
            store = if owner_gate {
                drop(next);
                self.lock_owner_gate().await?
            } else {
                next
            };
        }
        Ok((store, admission))
    }

    /// Drain through the captured receipt. The next committed frame can reach
    /// disk during the current FULL ACK. Each receipt waits for its own ACK.
    pub(crate) async fn flush_task_controls<'a>(
        self: &'a Arc<Self>,
        store: StoreGuard<'a>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
        id: Option<&str>,
    ) -> (StoreGuard<'a>, Result<()>) {
        let through = match store.pending_task_control(id) {
            Ok(Some(through)) => through,
            Ok(None) => return (store, Ok(())),
            Err(error) => return (store, Err(error)),
        };
        let (append, mut store) = match self.task_control_journal.append.clone().try_lock_owned() {
            Ok(append) => (append, store),
            Err(_) => {
                drop(store);
                let append = self.task_control_journal.append.clone().lock_owned().await;
                (append, self.lock_task_control_ack().await)
            }
        };
        let pending = store.next_task_control(0).and_then(|pending| {
            pending
                .filter(|(seq, _, _)| *seq <= through)
                .map(|record| {
                    Ok((
                        store.task_control_watermark()?,
                        store.next_task_control(record.0)?,
                        record,
                    ))
                })
                .transpose()
        });
        let (watermark, successor, pending) = match pending {
            Ok(Some(record)) => record,
            Ok(None) => return (store, Ok(())),
            Err(error) => {
                let error = self.task_control_failure(&mut store, secrets, error);
                return (store, Err(error));
            }
        };
        drop(store);
        let mut witness = start_witness(root, append, watermark, pending, successor);
        loop {
            let witnessed = wait_for_witness(witness).await;
            store = self.lock_task_control_ack().await;
            let ControlWitness {
                append,
                seq,
                hash,
                outcome,
            } = match witnessed {
                Ok(witnessed) => witnessed,
                Err(error) => {
                    let error = self.task_control_failure(&mut store, secrets, error);
                    return (store, Err(error));
                }
            };
            if let Err(error) = outcome {
                let error = self.task_control_failure(&mut store, secrets, error);
                return (store, Err(error));
            }
            let reached = seq >= through;
            let successor = if !reached || id.is_some() {
                match store.next_task_control(seq) {
                    Ok(next) => next,
                    Err(error) => {
                        let error = self.task_control_failure(&mut store, secrets, error);
                        return (store, Err(error));
                    }
                }
            } else {
                None
            };
            let Some(pending) = successor else {
                let result = self.acknowledge_witness(&mut store, secrets, seq, &hash);
                return (store, result);
            };
            let next = start_witness(root, append, (seq, hash.clone()), pending, None);
            if let Err(error) = self.acknowledge_witness(&mut store, secrets, seq, &hash) {
                return (store, Err(error));
            }
            if reached {
                // Its immutable witness is already in flight. Finish its
                // independent ACK even if the original RPC disconnects.
                let writer = Arc::clone(self);
                let secrets = Arc::clone(secrets);
                tokio::spawn(async move { writer.finish_successor(next, &secrets).await });
                return (store, Ok(()));
            }
            witness = next;
            drop(store);
        }
    }

    async fn finish_successor(
        &self,
        job: JoinHandle<ControlWitness>,
        secrets: &Mutex<HashSet<String>>,
    ) {
        let witnessed = wait_for_witness(job).await;
        let mut store = self.lock_task_control_ack().await;
        match witnessed {
            Ok(ControlWitness {
                append: _append,
                seq,
                hash,
                outcome,
            }) => match outcome {
                Ok(()) => {
                    let _ = self.acknowledge_witness(&mut store, secrets, seq, &hash);
                }
                Err(error) => {
                    self.task_control_failure(&mut store, secrets, error);
                }
            },
            Err(error) => {
                self.task_control_failure(&mut store, secrets, error);
            }
        }
    }

    fn acknowledge_witness(
        &self,
        store: &mut Store,
        secrets: &Mutex<HashSet<String>>,
        seq: i64,
        hash: &str,
    ) -> Result<()> {
        store
            .acknowledge_task_control(seq, hash)
            .map_err(|error| self.task_control_failure(store, secrets, error))?;
        self.task_control_journal
            .failed
            .store(false, Ordering::Relaxed);
        if matches!(store.pending_task_control(None), Ok(None)) {
            self.task_control_journal.progress.send_replace(());
        }
        Ok(())
    }

    fn task_control_failure(
        &self,
        store: &mut Store,
        secrets: &Mutex<HashSet<String>>,
        error: Error,
    ) -> Error {
        self.task_control_journal
            .failed
            .store(true, Ordering::Relaxed);
        self.task_control_journal.progress.send_replace(());
        let message = format!(
            "{}. Task dispatch is paused. The daemon will retry the pending record. If the journal remains unavailable, restore journal access or supply the matching files and restart.",
            error.message,
        );
        if let Err(notice) = store.record_task_control_notice(&message, now_ms()) {
            let policy = SecretPolicy::new(secrets.lock_recover().iter());
            crate::logging::record(&policy, "task.control_notice_failed", &[], Some(&notice));
        }
        Error::new(ErrorCode::AdmissionUnknown, message)
    }
}

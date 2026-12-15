//! Store operations that acknowledge Task controls after journal durability.
use crate::rpc_latency::StoreChecks as _;
use crate::{
    bus::Bus,
    common::now_ms,
    rpc_latency::{
        AdmissionCaller, StoreAdmission, StoreLock, measure_admission, record_owner_ack,
    },
    update_backup::{PendingTaskControl, witness_task_control},
};
use eliot_core::{
    Error, ErrorCode, Result, SecretPolicy,
    api::{
        OwnerInboxItemRef, TaskControlResponse, TaskMoveRequest, TaskResumeRequest, TaskStopRequest,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::Change;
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

pub(crate) struct TaskControlContext {
    pub(crate) caller: AdmissionCaller,
    pub(crate) inbox_decision: Option<(OwnerInboxItemRef, String)>,
    pub(crate) data_root: PathBuf,
    pub(crate) secrets: Arc<Mutex<HashSet<String>>>,
    pub(crate) bus: Bus,
}

impl StoreAdmission<'_> {
    pub(crate) fn into_task_control_boundary(self, id: Option<&str>) -> Result<Option<i64>> {
        let boundary = self.pending_task_control(id);
        drop(self);
        boundary
    }
}

impl TaskControlContext {
    fn check_decision(&self, store: &impl crate::rpc_latency::StoreChecks) -> Result<()> {
        if let Some((item, action_id)) = &self.inbox_decision {
            store.check_owner_decision(item, action_id, now_ms())?;
        }
        Ok(())
    }
}

impl StoreLock {
    pub(crate) async fn commit_task_stop(
        self: &Arc<Self>,
        request: TaskStopRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let id =
            matches!(&context.caller, AdmissionCaller::Local(_)).then_some(request.id.as_str());
        let (change, boundary) = {
            let (mut store, admission) = self.lock_task_control_admission().await;
            context.check_decision(&store)?;
            // Admit the pause behind earlier pending records. The dispatcher
            // must see the committed fact even if the journal append fails.
            let change = measure_admission(|| {
                store.stop_task(&context.caller, &request, &policy, now_ms())
            })?;
            self.task_control_journal.stop_committed.send_replace(());
            drop(admission);

            (change, store.into_task_control_boundary(id))
        };
        let durability = self
            .flush_task_controls(boundary, &context.data_root, &context.secrets, id)
            .await;
        if durability.is_ok() {
            record_owner_ack();
        }
        context.bus.publish(&change.events);
        // SQLite has committed the pause. Enrich only the reply, including
        // on replay. Neither journal lag nor a missing proof undoes admission.
        let mut response = change.value;
        if response.pending {
            response.next_step = Some("Swarm will finish reconciliation before applying the pause. Check task.get section detail for the outcome.".into());
        } else if response.held_reason.as_deref() == Some("blocked:owner_stop") {
            match self.read(|store| store.task_current_stop(&response.task_id)) {
                Ok(Some(stop)) => {
                    response.stop_status = Some(stop.status);
                    if stop.proof_at_ms.is_none() {
                        response.next_step = Some(
                            "Check task.get section detail for Stop proof before resuming.".into(),
                        );
                    }
                }
                Ok(None) => {}
                Err(_) => {
                    response.next_step = Some("Stop status is unavailable. Check task.get section detail for custody proof before resuming.".into());
                }
            }
        }
        if durability.is_err() {
            response.next_step = Some("Swarm will retry the pending control journal write. Check task.get section detail for Stop proof before resuming.".into());
        }
        Ok(response)
    }

    pub(crate) async fn commit_task_resume(
        self: &Arc<Self>,
        request: TaskResumeRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let id =
            matches!(&context.caller, AdmissionCaller::Local(_)).then_some(request.id.as_str());
        self.commit_task_control_with_journal(&context, id, |store| {
            store.resume_task(&context.caller, &request, &policy, now_ms())
        })
        .await
    }

    pub(crate) async fn commit_task_move(
        self: &Arc<Self>,
        request: TaskMoveRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let id =
            matches!(&context.caller, AdmissionCaller::Local(_)).then_some(request.id.as_str());
        self.commit_task_control_with_journal(&context, id, |store| {
            store.move_task(&context.caller, &request, &policy, now_ms())
        })
        .await
    }

    async fn commit_task_control_with_journal(
        self: &Arc<Self>,
        context: &TaskControlContext,
        id: Option<&str>,
        mut operation: impl for<'a> FnMut(
            &mut StoreAdmission<'a>,
        ) -> Result<Change<TaskControlResponse>>,
    ) -> Result<TaskControlResponse> {
        let admission = self.task_control_journal.admission.lock().await;
        let (change, boundary) = loop {
            let pending = {
                let mut store = self.admission().await;
                if self.task_control_journal.failed.load(Ordering::Relaxed)
                    && let Some(through) = store.pending_task_control(None)?
                {
                    through
                } else {
                    context.check_decision(&store)?;
                    let change = measure_admission(|| operation(&mut store))?;
                    break (change, store.into_task_control_boundary(id));
                }
            };
            self.flush_task_controls(
                Ok(Some(pending)),
                &context.data_root,
                &context.secrets,
                None,
            )
            .await?;
        };
        drop(admission);
        self.flush_task_controls(boundary, &context.data_root, &context.secrets, id)
            .await?;
        record_owner_ack();
        context.bus.publish(&change.events);
        Ok(change.value)
    }

    async fn lock_task_control_admission(&self) -> (StoreAdmission<'_>, MutexGuard<'_, ()>) {
        let store = self.admission().await;
        if let Ok(admission) = self.task_control_journal.admission.try_lock() {
            return (store, admission);
        }
        // A preflush owns admission and may need the writer to settle its
        // predecessors. Wait outside Store, then keep our place at admission.
        drop(store);
        let admission = self.task_control_journal.admission.lock().await;
        (self.admission().await, admission)
    }

    pub(crate) async fn lock_after_task_controls<'a>(
        self: &'a Arc<Self>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
        owner_gate: bool,
    ) -> Result<(StoreAdmission<'a>, MutexGuard<'a, ()>)> {
        // Reserve the next control admission while draining its predecessors.
        // Without this fence a stream of Stops can keep a Resume waiting for
        // an empty outbox indefinitely.
        let admission = self.task_control_journal.admission.lock().await;
        loop {
            let through = {
                let store = if owner_gate {
                    self.owner_admission().await?
                } else {
                    self.admission().await
                };
                let Some(through) = store.pending_task_control(None)? else {
                    return Ok((store, admission));
                };
                through
            };
            self.flush_task_controls(Ok(Some(through)), root, secrets, None)
                .await?;
        }
    }

    /// Drain through the captured receipt. The next committed frame can reach
    /// disk during the current FULL ACK. Each receipt waits for its own ACK.
    pub(crate) async fn flush_task_controls(
        self: &Arc<Self>,
        boundary: Result<Option<i64>>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
        id: Option<&str>,
    ) -> Result<()> {
        let Some(through) = boundary? else {
            return Ok(());
        };
        let append = self.task_control_journal.append.clone().lock_owned().await;
        let (watermark, successor, pending) = {
            let store = self.control_ack().await;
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
            match pending {
                Ok(Some(record)) => record,
                Ok(None) => return Ok(()),
                Err(error) => {
                    let error = self.task_control_failure(store, secrets, error);
                    return Err(error);
                }
            }
        };
        let mut witness = start_witness(root, append, watermark, pending, successor);
        loop {
            let witnessed = wait_for_witness(witness).await;
            let store = self.control_ack().await;
            let ControlWitness {
                append,
                seq,
                hash,
                outcome,
            } = match witnessed {
                Ok(witnessed) => witnessed,
                Err(error) => {
                    let error = self.task_control_failure(store, secrets, error);
                    return Err(error);
                }
            };
            if let Err(error) = outcome {
                let error = self.task_control_failure(store, secrets, error);
                return Err(error);
            }
            let reached = seq >= through;
            let successor = if !reached || id.is_some() {
                match store.next_task_control(seq) {
                    Ok(next) => next,
                    Err(error) => {
                        let error = self.task_control_failure(store, secrets, error);
                        return Err(error);
                    }
                }
            } else {
                None
            };
            let Some(pending) = successor else {
                return self.acknowledge_witness(store, secrets, seq, &hash);
            };
            let next = start_witness(root, append, (seq, hash.clone()), pending, None);
            self.acknowledge_witness(store, secrets, seq, &hash)?;
            if reached {
                // Its immutable witness is already in flight. Finish its
                // independent ACK even if the original RPC disconnects.
                let writer = Arc::clone(self);
                let secrets = Arc::clone(secrets);
                tokio::spawn(async move { writer.finish_successor(next, &secrets).await });
                return Ok(());
            }
            witness = next;
        }
    }

    async fn finish_successor(
        &self,
        job: JoinHandle<ControlWitness>,
        secrets: &Mutex<HashSet<String>>,
    ) {
        let witnessed = wait_for_witness(job).await;
        let store = self.control_ack().await;
        match witnessed {
            Ok(ControlWitness {
                append: _append,
                seq,
                hash,
                outcome,
            }) => match outcome {
                Ok(()) => {
                    let _ = self.acknowledge_witness(store, secrets, seq, &hash);
                }
                Err(error) => {
                    self.task_control_failure(store, secrets, error);
                }
            },
            Err(error) => {
                self.task_control_failure(store, secrets, error);
            }
        }
    }

    fn acknowledge_witness(
        &self,
        mut store: StoreAdmission<'_>,
        secrets: &Mutex<HashSet<String>>,
        seq: i64,
        hash: &str,
    ) -> Result<()> {
        if let Err(error) = store.acknowledge_task_control(seq, hash) {
            return Err(self.task_control_failure(store, secrets, error));
        }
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
        mut store: StoreAdmission<'_>,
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
        let notice = store.record_task_control_notice(&message, now_ms());
        drop(store);
        if let Err(notice) = notice {
            let policy = SecretPolicy::new(secrets.lock_recover().iter());
            crate::logging::record(&policy, "task.control_notice_failed", &[], Some(&notice));
        }
        Error::new(ErrorCode::AdmissionUnknown, message)
    }
}

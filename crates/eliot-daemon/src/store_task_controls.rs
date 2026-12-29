//! Store operations that acknowledge Task controls after journal durability.
use crate::rpc_latency::StoreChecks as _;
use crate::{
    bus::Bus,
    common::now_ms,
    rpc_latency::{
        AdmissionCaller, StoreAdmission, StoreLock, measure_admission, record_owner_ack,
    },
    update_backup::witness_task_controls,
};
use eliot_core::{
    Error, ErrorCode, Result, SecretPolicy,
    api::{TaskControlResponse, TaskMoveRequest, TaskResumeRequest},
};
use eliot_plugin::sync::LockExt;
use eliot_store::Change;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
};
use tokio::sync::MutexGuard;

pub(crate) struct TaskControlContext {
    pub(crate) caller: AdmissionCaller,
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

impl StoreLock {
    pub(crate) fn enrich_stop(&self, mut response: TaskControlResponse) -> TaskControlResponse {
        // Enrich only the durable reply, including on replay.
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
        response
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
        operation: impl for<'a> FnOnce(&mut StoreAdmission<'a>) -> Result<Change<TaskControlResponse>>,
    ) -> Result<TaskControlResponse> {
        let (change, boundary) = {
            let (mut store, _admission) = self
                .lock_task_control_write(&context.data_root, &context.secrets)
                .await?;
            let change = measure_admission(|| operation(&mut store))?;
            (change, store.into_task_control_boundary(id))
        };
        let durability = self
            .flush_task_controls(boundary, &context.data_root, &context.secrets)
            .await;
        if durability.is_ok() {
            record_owner_ack();
        }
        context.bus.publish(&change.events);
        durability?;
        Ok(change.value)
    }

    /// Store orders pending frames. A new journaled write can follow a healthy
    /// append without waiting for it; effect dispatch still needs the full drain.
    pub(crate) async fn lock_task_control_write<'a>(
        self: &'a Arc<Self>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
    ) -> Result<(StoreAdmission<'a>, MutexGuard<'a, ()>)> {
        let (store, admission) = self.lock_task_control_admission().await;
        if self.task_control_journal.failed.load(Ordering::Relaxed) {
            let pending = store.into_task_control_boundary(None);
            self.flush_task_controls(pending, root, secrets).await?;
            return Ok((self.control_admission().await, admission));
        }
        Ok((store, admission))
    }

    pub(crate) async fn lock_task_control_admission(
        &self,
    ) -> (StoreAdmission<'_>, MutexGuard<'_, ()>) {
        // A predecessor may still need the writer for its journal ACK.
        // Take our place at the journal before competing for the writer.
        let admission = self.task_control_journal.admission.lock().await;
        (self.control_admission().await, admission)
    }

    pub(crate) async fn lock_after_task_controls<'a>(
        self: &'a Arc<Self>,
        root: &Path,
        secrets: &Arc<Mutex<HashSet<String>>>,
    ) -> Result<(StoreAdmission<'a>, MutexGuard<'a, ()>)> {
        // Reserve the next control admission while draining its predecessors.
        // Without this fence a stream of Stops can keep a Resume waiting for
        // an empty outbox indefinitely.
        let admission = self.task_control_journal.admission.lock().await;
        loop {
            let through = {
                let store = self.control_admission().await;
                let Some(through) = store.pending_task_control(None)? else {
                    return Ok((store, admission));
                };
                through
            };
            self.flush_task_controls(Ok(Some(through)), root, secrets)
                .await?;
        }
    }

    /// A waiter needs only its captured sequence. The append owner witnesses
    /// the ready prefix, then acknowledges that exact prefix in one transaction.
    pub(crate) async fn flush_task_controls(
        &self,
        boundary: Result<Option<i64>>,
        root: &Path,
        secrets: &Mutex<HashSet<String>>,
    ) -> Result<()> {
        let Some(through) = boundary? else {
            return Ok(());
        };
        let mut append = self.task_control_journal.append.clone().lock_owned().await;
        loop {
            let (watermark, pending) = {
                let store = self.control_record().await;
                let watermark = match store.task_control_watermark() {
                    Ok(position) if position.0 >= through => return Ok(()),
                    Ok(position) => position,
                    Err(error) => return Err(self.task_control_failure(store, secrets, error)),
                };
                let pending = match store.pending_task_controls() {
                    Ok(records) => records,
                    Err(error) => return Err(self.task_control_failure(store, secrets, error)),
                };
                (watermark, pending)
            };
            // Cancellation cannot release the append lane while a worker
            // can still touch the files. The next holder checks any suffix.
            let root = root.to_owned();
            let witness = tokio::task::spawn_blocking(move || {
                (append, witness_task_controls(&root, watermark, pending))
            })
            .await;
            let mut store = self.control_record().await;
            let (guard, records) = match witness {
                Ok((guard, Ok(records))) => (guard, records),
                Ok((_, Err(error))) => return Err(self.task_control_failure(store, secrets, error)),
                Err(_) => {
                    return Err(self.task_control_failure(
                        store,
                        secrets,
                        Error::new(
                            ErrorCode::Unavailable,
                            "Task control journal worker did not finish",
                        ),
                    ));
                }
            };
            append = guard;
            if let Err(error) = store.acknowledge_task_controls(&records) {
                return Err(self.task_control_failure(store, secrets, error));
            }
            self.task_control_journal
                .failed
                .store(false, Ordering::Relaxed);
            if matches!(store.pending_task_control(None), Ok(None)) {
                self.task_control_journal.progress.send_replace(());
            }
            if records.last().is_some_and(|(seq, _)| *seq >= through) {
                return Ok(());
            }
        }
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

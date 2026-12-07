//! Store operations that acknowledge Task controls after journal durability.
use crate::{
    bus::Bus,
    common::now_ms,
    rpc_latency::{StoreGuard, StoreLock, measure_admission, record_owner_ack},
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
use tokio::sync::MutexGuard;

pub(crate) enum TaskControlCaller {
    Local(String),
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
            TaskControlCaller::Remote {
                call,
                grant_revision,
            } => store.as_remote_manager(call, *grant_revision, mutate),
        })
    }
}

impl StoreLock {
    pub(crate) async fn commit_task_stop(
        &self,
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
        &self,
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
        &'a self,
        root: &Path,
        secrets: &Mutex<HashSet<String>>,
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

    /// Drain through the captured receipt. Pair it with an already committed
    /// successor when available so both share one Store ACK commit.
    pub(crate) async fn flush_task_controls<'a>(
        &'a self,
        store: StoreGuard<'a>,
        root: &Path,
        secrets: &Mutex<HashSet<String>>,
        id: Option<&str>,
    ) -> (StoreGuard<'a>, Result<()>) {
        let through = match store.pending_task_control(id) {
            Ok(Some(through)) => through,
            Ok(None) => return (store, Ok(())),
            Err(error) => return (store, Err(error)),
        };
        let (mut append, mut store) =
            match self.task_control_journal.append.clone().try_lock_owned() {
                Ok(append) => (append, store),
                Err(_) => {
                    drop(store);
                    let append = self.task_control_journal.append.clone().lock_owned().await;
                    (append, self.lock_task_control_ack().await)
                }
            };
        loop {
            let pending = store.next_task_control(0).and_then(|pending| {
                pending
                    .filter(|(seq, _, _)| *seq <= through)
                    .map(|record| {
                        let next = store.next_task_control(record.0)?;
                        let mut pending = vec![record];
                        pending.extend(next);
                        Ok((pending, store.task_control_watermark()?))
                    })
                    .transpose()
            });
            let (pending, watermark) = match pending {
                Ok(Some(record)) => record,
                Ok(None) => return (store, Ok(())),
                Err(error) => {
                    let error = self.task_control_failure(&mut store, secrets, error);
                    return (store, Err(error));
                }
            };
            drop(store);
            let root = root.to_owned();
            // Transfer the guard so cancellation cannot let a new drain race
            // a blocking append that is still running.
            let written = tokio::task::spawn_blocking(move || {
                let mut durable = 0;
                let outcome = crate::update_backup::witness_task_controls(
                    &root,
                    &watermark,
                    &pending,
                    &mut durable,
                );
                (append, pending, durable, outcome)
            })
            .await;
            let (guard, pending, durable, outcome) = match written {
                Ok(written) => written,
                Err(_) => {
                    let mut store = self.lock().await;
                    let error = Error::new(
                        ErrorCode::Unavailable,
                        "Task control journal worker did not finish",
                    );
                    let error = self.task_control_failure(&mut store, secrets, error);
                    return (store, Err(error));
                }
            };
            append = guard;
            store = self.lock_task_control_ack().await;
            let mut reached = false;
            let result = if durable == 0 {
                outcome
            } else {
                store
                    .acknowledge_task_controls(
                        pending[..durable]
                            .iter()
                            .map(|(seq, hash, _)| (*seq, hash.as_str())),
                    )
                    .and_then(|()| {
                        reached = pending[durable - 1].0 >= through;
                        outcome
                    })
            };
            if let Err(error) = result {
                let error = self.task_control_failure(&mut store, secrets, error);
                return (store, if reached { Ok(()) } else { Err(error) });
            }
            self.task_control_journal
                .failed
                .store(false, Ordering::Relaxed);
            if reached {
                if matches!(store.pending_task_control(None), Ok(None)) {
                    self.task_control_journal.progress.send_replace(());
                }
                return (store, Ok(()));
            }
        }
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

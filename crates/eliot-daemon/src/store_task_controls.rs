//! Store operations that acknowledge Task controls after journal durability.
use crate::{
    bus::Bus,
    common::now_ms,
    rpc_latency::{StoreLock, measure_admission, record_owner_ack},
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
    sync::{Arc, Mutex},
};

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
        &self,
        request: TaskStopRequest,
        context: TaskControlContext,
    ) -> Result<TaskControlResponse> {
        let policy = SecretPolicy::new(context.secrets.lock_recover().iter());
        let mut store = self.lock().await;
        context.check_decision(&store)?;
        // Admit the pause behind earlier pending records. The dispatcher
        // must see the committed fact even if the journal append fails.
        let change = context.admit(&mut store, |store, principal| {
            store.stop_task(principal, &request, &policy, now_ms())
        })?;
        let durability = flush_task_controls(&context.data_root, &mut store, &context.secrets);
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
        let mut store = self.lock().await;
        context.check_decision(&store)?;
        flush_task_controls(&context.data_root, &mut store, &context.secrets)?;
        let change = context.admit(&mut store, |store, principal| {
            store.resume_task(principal, &request, &policy, now_ms())
        })?;
        flush_task_controls(&context.data_root, &mut store, &context.secrets)?;
        record_owner_ack();
        context.bus.publish(&change.events);
        Ok(change.value)
    }
}

pub(crate) fn flush_task_controls(
    root: &Path,
    store: &mut Store,
    secrets: &Mutex<HashSet<String>>,
) -> Result<()> {
    crate::update_backup::drain_task_controls(root, store).map_err(|error| {
        let message = format!(
            "{}. Task dispatch is paused. The daemon will retry the pending record. If the journal remains unavailable, restore journal access or supply the matching files and restart.",
            error.message,
        );
        if let Err(notice) = store.record_task_control_notice(&message, now_ms()) {
            let policy = SecretPolicy::new(secrets.lock_recover().iter());
            crate::logging::record(&policy, "task.control_notice_failed", &[], Some(&notice));
        }
        Error::new(ErrorCode::AdmissionUnknown, message)
    })
}

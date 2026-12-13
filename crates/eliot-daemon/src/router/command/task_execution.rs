//! Reconciles Task wakes against Store and dispatches committed Attempt intents.

use crate::router::plugin_host::{
    TaskAttemptRuntime, TaskRuntimeError, TaskRuntimeReceipt, TaskRuntimeState,
};
use crate::router::{Principal, Router, patch_digest::task_review_input};
use crate::workspaces::WorkspaceManager;
use crate::{bus::Bus, common::now_ms};
use eliot_core::api::{
    ProjectRegistrationView, RouteDefinition, RouteQualificationBinding, RouteQualificationStatus,
    RouteQualifyRequest, TaskAdoptRequest, TaskManagerStartRequest, TaskManagerStartResponse,
    TaskStatus,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason,
    CommandScope, Error, ErrorCode, Event, FailureOrigin, NativeWorkEvidence,
    ProviderRestrictionKind, Result, RuntimeDeadlines, TaskNativeSession,
    TaskRevisionChangedParams, TaskRouteWait,
};
use eliot_store::{
    TaskAnalysisRoute, TaskClaimCandidate, TaskClaimInput, TaskDetectorSteer, TaskDispatchState,
    TaskIntentKind, TaskIntentWork, TaskLaunchRefusal, TaskRevisionOutcome, TaskRuntimeIntent,
    TaskStopProof,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::{path::Path, time::Duration};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};
use ulid::Ulid;

mod cloud;

const BATCH: usize = 32;
const WAKE_RECOVERY_INTERVAL: Duration = Duration::from_secs(30);
const TASK_INITIAL_INPUT: &str = "Read .swarm/task.md and carry out the task in this workspace. Keep the task file outside your changes.";

struct TaskStartInputs {
    qualification: RouteQualificationBinding,
    project: ProjectRegistrationView,
    task_md: String,
    resume_session: Option<TaskNativeSession>,
    retained_profile: Option<Value>,
}

struct TaskStartInputError {
    error: Box<Error>,
    route_wait: Option<TaskRouteWait>,
}

impl From<Error> for TaskStartInputError {
    fn from(error: Error) -> Self {
        Self {
            error: Box::new(error),
            route_wait: None,
        }
    }
}

#[derive(Clone)]
enum TaskDispatch {
    Runtime(CommandScope, bool),
    CloudPoll(CommandScope),
    Result,
    Analysis,
    Cleanup,
    InfraProbe,
    Steer(TaskDetectorSteer),
}

impl TaskDispatch {
    fn control(&self) -> bool {
        matches!(
            self,
            Self::Runtime(_, true) | Self::CloudPoll(_) | Self::Steer(_)
        )
    }

    fn owns_runtime(&self) -> bool {
        // Serialize Runtime operations for a Task independently of its checks or cleanup.
        self.control() || matches!(self, Self::Runtime(..))
    }
}

#[derive(Default)]
struct TaskQueue {
    order: VecDeque<String>,
    keys: HashSet<String>,
}

impl TaskQueue {
    fn push(&mut self, key: String) {
        if self.keys.insert(key.clone()) {
            self.order.push_back(key);
        }
    }

    fn pop(&mut self) -> Option<String> {
        let key = self.order.pop_front()?;
        self.keys.remove(&key);
        Some(key)
    }

    fn extend(&mut self, keys: impl IntoIterator<Item = String>) {
        keys.into_iter().for_each(|key| self.push(key));
    }
}

impl Router {
    pub(crate) const TASK_CONTROLLER: &str = "task_controller";

    pub(crate) async fn run_task_controller(
        &self,
        workspaces: &WorkspaceManager,
        bus: &Bus,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut events = bus.subscribe();
        let mut configuration = self.launch_arbitration_receiver();
        let mut journal = self.inner.store.task_control_journal.progress.subscribe();
        let mut deferred = HashSet::new();
        self.recover_task_starts(&mut deferred).await?;
        let mut queue = TaskQueue::default();
        let mut cursor = self.rebuild_task_queue(&mut queue).await?;
        let mut recovery_at = Instant::now() + WAKE_RECOVERY_INTERVAL;
        self.note_worker_task_running(Self::TASK_CONTROLLER);
        let mut workers = JoinSet::new();
        let mut dispatches: HashMap<_, (String, TaskDispatch)> = HashMap::new();
        // Keep wakes that couldn't dispatch until a worker releases capacity.
        let mut waiting = TaskQueue::default();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let mut in_flight = HashMap::new();
            for (key, dispatch) in dispatches.values() {
                *in_flight.entry(key.clone()).or_default() |= dispatch.owns_runtime();
            }
            let excluded = queue.keys.union(&deferred).cloned().collect();
            // The deadline only enqueues a Task. Reconciliation checks the
            // current journal and Task state before admitting or dispatching it.
            let readers = self.inner.projection_readers.clone();
            let (in_flight, deadline) = tokio::task::spawn_blocking(move || {
                let deadline = readers.read(|store| {
                    store.next_task_controller_deadline(now_ms(), &in_flight, &excluded)
                })?;
                Ok::<_, Error>((in_flight, deadline))
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "Task deadline reader failed"))??;
            let wake_at = deadline.as_ref().map_or(recovery_at, |(_, at)| {
                let delay =
                    Duration::from_millis(at.saturating_sub(now_ms()).max(0).unsigned_abs());
                recovery_at.min(Instant::now() + delay.min(WAKE_RECOVERY_INTERVAL))
            });
            tokio::select! {
                () = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => return Ok(()),
                _ = sleep_until(wake_at) => {
                    if Instant::now() >= recovery_at {
                        // A missing final broadcast has no later event to signal the gap.
                        // Probe Store at one controller-wide deadline, even when idle.
                        let pending_control = self.inner.store.lock().await.next_task_control(0)?.is_some();
                        if pending_control || !deferred.is_empty() || {
                            let store = self.inner.store.lock().await;
                            store.high_water()? != cursor
                        } {
                            cursor = self.rebuild_task_queue(&mut queue).await?;
                            deferred.clear();
                        }
                        let store = self.inner.store.lock().await;
                        queue.extend(store.due_remote_task_runtimes(now_ms(), BATCH)?.into_iter().map(|runtime| runtime.scope.task));
                        queue.extend(store.task_replacement_disk_wait_keys()?);
                        recovery_at = Instant::now() + WAKE_RECOVERY_INTERVAL;
                    }
                    if let Some((key, at)) = deadline && at <= now_ms() {
                        queue.push(key);
                    }
                }
                event = next_task_wake(&mut events, &mut cursor) => match event? {
                    Some(event) => {
                        if let Some(task) = task_event_key(&event) {
                            deferred.remove(task);
                            queue.push(task.to_owned());
                            if (terminal_task_event(&event) || event.kind == "task.stop_confirmed")
                                && let Some(parent) = self.inner.store.lock().await
                                    .task_aggregate_parent_for_child(task)?
                            {
                                deferred.remove(&parent);
                                queue.push(parent);
                            }
                        }
                        if shared_task_wake(&event) {
                            self.queue_ready_tasks(&mut queue).await?;
                        }
                    }
                    None => {
                        cursor = self.rebuild_task_queue(&mut queue).await?;
                        deferred.clear();
                        recovery_at = Instant::now() + WAKE_RECOVERY_INTERVAL;
                    }
                },
                change = configuration.changed() => {
                    change.map_err(|_| Error::new(ErrorCode::Unavailable, "Task configuration signal is closed"))?;
                    cursor = self.rebuild_task_queue(&mut queue).await?;
                    deferred.clear();
                }
                Ok(()) = journal.changed(), if !deferred.is_empty() => {
                    queue.extend(deferred.drain());
                }
                () = std::future::ready(()), if !queue.order.is_empty() => {
                    let key = queue.pop().expect("a nonempty Task queue");
                    if deferred.contains(&key) {
                        continue;
                    }
                    let admit = !in_flight.contains_key(&key);
                    match self.reconcile_task(&key, admit, bus).await {
                        Ok(Some(dispatch)) => {
                            let available = if dispatch.control() {
                                !in_flight.get(&key).copied().unwrap_or_default()
                            } else { admit };
                            if !available {
                                waiting.push(key);
                                continue;
                            }
                            let router = self.clone();
                            let workspaces = workspaces.clone();
                            let work = dispatch.clone();
                            let task = key.clone();
                            let check_shutdown = shutdown.clone();
                            let worker = workers.spawn(async move {
                                match work {
                                    TaskDispatch::Runtime(scope, _) => router.dispatch_task_intent(&scope, check_shutdown).await.map(|_| true),
                                    TaskDispatch::CloudPoll(scope) => router.poll_cloud_runtime(&scope, check_shutdown).await.map(|_| true),
                                    TaskDispatch::Result => router.drive_task_result(&task, check_shutdown).await.map(|_| true),
                                    TaskDispatch::Analysis => router.claim_task_analyst(&task, check_shutdown).await.map(|_| true),
                                    TaskDispatch::Cleanup => workspaces.cleanup_task_workspace(&task, check_shutdown).await,
                                    TaskDispatch::InfraProbe => workspaces.probe_task_infra(&task, check_shutdown).await.map(|_| true),
                                    TaskDispatch::Steer(steer) => {
                                        let blocker = router.task_steer_disk_blocker(&steer).await?;
                                        let runtime = &router.inner.plugin_host;
                                        runtime.dispatch_task_detector_steer(&steer, blocker).await.map(|_| true)
                                    }
                                }
                            });
                            dispatches.insert(worker.id(), (key, dispatch));
                        }
                        Ok(None) if !admit => waiting.push(key),
                        Ok(None) => {}
                        Err(error) => self.defer_task_reconcile(&key, &error, &mut deferred).await?,
                    }
                }
                worker = workers.join_next_with_id(), if !workers.is_empty() => {
                    let (id, result) = match worker.expect("a nonempty dispatch set") {
                        Ok((id, result)) => (id, result),
                        Err(error) => (error.id(), Err(Error::new(
                            ErrorCode::WorkerTaskFailed, "Task dispatch did not complete"
                        ))),
                    };
                    let (task, dispatch) = dispatches.remove(&id).expect("a registered Task dispatch");
                    while let Some(key) = waiting.pop() { queue.push(key); }
                    match (dispatch,result) {
                        (dispatch,Ok(cleanup_progress)) => {
                            let requeue = match dispatch {
                                TaskDispatch::Analysis => self.inner.store.lock().await.next_task_runtime_intent(&task, now_ms())?.is_some(),
                                TaskDispatch::Runtime(..) | TaskDispatch::CloudPoll(_) => self.inner.store.lock().await.has_task_result_work(&task, now_ms())?,
                                TaskDispatch::InfraProbe => false,
                                TaskDispatch::Cleanup if !cleanup_progress => {
                                    deferred.insert(task.clone());
                                    false
                                }
                                _ => true,
                            };
                            if requeue { queue.push(task); }
                        }
                        (TaskDispatch::Runtime(scope, _),Err(error)) => {
                            if let Err(defer_error) = self.defer_task_intent(
                                &scope, TaskIntentWork::Readback, "task.dispatch_blocked", &error,
                            ).await {
                                self.defer_task_reconcile(&task, &defer_error, &mut deferred).await?;
                            }
                        }
                        (_,Err(error)) => {
                            self.defer_task_reconcile(&task, &error, &mut deferred).await?;
                        }
                    }
                }
            }
        }
    }

    async fn rebuild_task_queue(&self, queue: &mut TaskQueue) -> Result<i64> {
        let store = self.inner.store.lock().await;
        // A failed RPC can leave a committed obligation without a wake.
        // Retry it on the controller's existing Store rebuild schedule.
        let (store, _) = self.flush_task_controls(store).await;
        store.ensure_committed_reads()?;
        let cursor = store.high_water()?;
        queue.extend(store.task_controller_keys(now_ms(), false)?);
        queue.extend(store.task_aggregate_work_keys()?);
        queue.extend(store.task_result_work_keys(now_ms())?);
        queue.extend(
            store
                .due_remote_task_runtimes(now_ms(), BATCH)?
                .into_iter()
                .map(|runtime| runtime.scope.task),
        );
        Ok(cursor)
    }

    async fn queue_ready_tasks(&self, queue: &mut TaskQueue) -> Result<()> {
        let store = self.inner.store.lock().await;
        queue.extend(store.task_controller_keys(now_ms(), true)?);
        queue.extend(store.task_aggregate_work_keys()?);
        Ok(())
    }

    async fn reconcile_task(
        &self,
        task_id: &str,
        admit: bool,
        bus: &Bus,
    ) -> Result<Option<TaskDispatch>> {
        {
            let mut store = self.inner.store.lock().await;
            if let Err(error) = store.ensure_task_control_durable() {
                if self
                    .inner
                    .store
                    .task_control_journal
                    .failed
                    .load(Ordering::Relaxed)
                    && let Some((scope, true)) =
                        store.next_task_runtime_intent(task_id, now_ms())?
                    && emergency_task_stop(&store, &scope)?.is_some()
                {
                    return Ok(Some(TaskDispatch::Runtime(scope, true)));
                }
                return Err(error);
            }
            let events = store.apply_drained_task_plan(task_id, now_ms())?;
            bus.publish(&events);
            let events = store.replan_after_child_cancellation(task_id, now_ms())?;
            bus.publish(&events);
            // Receipts can wake the controller before the dispatch worker
            // returns. Settle recorded custody even when its slot is busy.
            let events = store.advance_task_infra_retry(task_id, now_ms())?;
            bus.publish(&events);
            let events = store.settle_finished_task_manager(task_id, &operation_id(), now_ms())?;
            bus.publish(&events);
        }
        self.expire_task_claim(task_id).await?;
        if admit {
            self.reconcile_retained_route(task_id).await?;
            self.reconcile_task_executor_replacement(task_id).await?;
            self.claim_ready_task(task_id).await?;
            self.claim_task_manager(task_id).await?;
            self.claim_task_aggregate_reviewer(task_id).await?;
            self.claim_task_reviewer(task_id).await?;
        }
        let store = self.inner.store.lock().await;
        let intent = store.next_task_runtime_intent(task_id, now_ms())?;
        if let Some((scope, true)) = intent {
            return Ok(Some(TaskDispatch::Runtime(scope, true)));
        }
        if let Some(runtime) = store.next_remote_task_runtime(task_id, now_ms())? {
            return Ok(Some(TaskDispatch::CloudPoll(runtime.scope)));
        }
        if admit {
            if store.has_due_task_cleanup(task_id, now_ms())? {
                return Ok(Some(TaskDispatch::Cleanup));
            }
            if let Some((scope, false)) = intent {
                return Ok(Some(TaskDispatch::Runtime(scope, false)));
            }
            if store.has_task_result_work(task_id, now_ms())? {
                return Ok(Some(TaskDispatch::Result));
            }
            if store.task_analysis_subject(task_id)?.is_some() {
                return Ok(Some(TaskDispatch::Analysis));
            }
        }
        if let Some(steer) = store.next_task_detector_steer(task_id, now_ms())? {
            return Ok(Some(TaskDispatch::Steer(steer)));
        }
        if admit && store.due_task_infra_probe(task_id, now_ms())?.is_some() {
            return Ok(Some(TaskDispatch::InfraProbe));
        }
        Ok(None)
    }

    async fn claim_task_aggregate_reviewer(&self, task: &str) -> Result<()> {
        let candidate = self
            .inner
            .store
            .lock()
            .await
            .task_aggregate_review_candidate(task)?;
        let Some(candidate) = candidate else {
            return Ok(());
        };
        self.ensure_disk_reserve_for_new_claim(&candidate.project_id)
            .await?;
        let choices = self
            .qualified_independent_task_routes(
                &candidate.project_id,
                &candidate.author_route,
                candidate.author_family.as_deref(),
            )
            .await?
            .into_iter()
            .map(|route| TaskAnalysisRoute {
                binding: route.binding,
                qualification: route.qualification,
                independence: route.independence,
            })
            .collect::<Vec<_>>();
        let mut store = self.inner.store.lock().await;
        match store.admit_task_aggregate_reviewer(
            &candidate,
            &choices,
            &operation_id(),
            &operation_id(),
            now_ms(),
        ) {
            Ok(events) => self.publish_locked(&events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn claim_task_analyst(&self, task: &str, shutdown: watch::Receiver<bool>) -> Result<()> {
        let admission = {
            let store = self.inner.store.lock().await;
            let Some(subject) = store.task_analysis_subject(task)? else {
                return Ok(());
            };
            store.task_analysis_admission(&subject)?
        };
        let Some(admission) = admission else {
            return Ok(());
        };
        self.ensure_disk_reserve_for_new_claim(&admission.route.project_id)
            .await?;
        let scope = CommandScope {
            op_id: operation_id(),
            ..admission.scan_scope
        };
        let (tree, tip) = if let Some(range) = admission.frozen_range {
            range
        } else {
            let frozen = self
                .inner
                .workspaces
                .inspect_task_workspace_result(
                    &admission.source_scope,
                    admission.source_role,
                    &admission.workspace,
                    false,
                    None,
                )
                .await?;
            (frozen.tree, frozen.commit)
        };
        // The analyst gets a separate Workspace and the retained stop packet.
        // Uncommitted executor content is outside this input.
        let Some(scan) = self
            .ensure_task_secret_scan(&scope, &admission.workspace, &tree, &tip, shutdown)
            .await?
        else {
            return Ok(());
        };
        let choices = self
            .task_independent_route_choices(
                &admission.route.project_id,
                &admission.route.executor,
                admission.route.executor_family.as_deref(),
            )
            .await?;
        let mut store = self.inner.store.lock().await;
        let result = store.admit_task_analyst(
            &admission.route.subject,
            &scan,
            &choices,
            &operation_id(),
            &operation_id(),
            now_ms(),
        );
        match result {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn claim_task_reviewer(&self, task: &str) -> Result<()> {
        let admission = self.inner.store.lock().await.task_review_admission(task)?;
        let Some(admission) = admission else {
            return Ok(());
        };
        self.ensure_disk_reserve_for_new_claim(&admission.project_id)
            .await?;
        let choices = self
            .task_independent_route_choices(
                &admission.project_id,
                &admission.executor,
                admission.executor_family.as_deref(),
            )
            .await?;
        let (task, rev, r#gen) = admission.subject.coordinates();
        let scope = CommandScope {
            task: task.to_owned(),
            rev,
            r#gen,
            attempt_id: operation_id(),
            op_id: operation_id(),
        };
        let mut store = self.inner.store.lock().await;
        match store.admit_task_reviewer(&scope, &admission.subject, &choices, now_ms()) {
            Ok(events) => self.publish_locked(&events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn task_independent_route_choices(
        &self,
        project: &str,
        author: &AcceptedRouteBinding,
        family: Option<&str>,
    ) -> Result<Vec<TaskAnalysisRoute>> {
        Ok(self
            .qualified_independent_task_routes(project, author, family)
            .await?
            .into_iter()
            .map(|candidate| TaskAnalysisRoute {
                binding: candidate.binding,
                qualification: candidate.qualification,
                independence: candidate.independence,
            })
            .collect())
    }

    async fn task_steer_disk_blocker(&self, steer: &TaskDetectorSteer) -> Result<Option<String>> {
        if steer.state != TaskDispatchState::Planned {
            return Ok(None);
        }
        let (_, definition) = self
            .inner
            .store
            .lock()
            .await
            .task_definition(&steer.scope.task)?;
        self.project_disk_reserve_blocker(&definition.project_id)
            .await
    }

    async fn defer_task_reconcile(
        &self,
        task_id: &str,
        error: &Error,
        deferred: &mut HashSet<String>,
    ) -> Result<()> {
        let store = self.inner.store.lock().await;
        if store.is_write_faulted() {
            return Err(error.clone());
        }
        store.ensure_committed_reads()?;
        drop(store);
        // A failed read cannot provide an exact operation to defer durably.
        // Leave its deadline in Store and skip it until the next rebuild.
        deferred.insert(task_id.to_owned());
        let mut diagnostic = error.clone();
        *diagnostic.message = format!("Task {task_id}: {}", error.message);
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "task.reconcile_failed",
            &[],
            Some(&diagnostic),
        );
        Ok(())
    }

    async fn recover_task_starts(&self, deferred: &mut HashSet<String>) -> Result<()> {
        let mut after = None;
        loop {
            let intents = self
                .inner
                .store
                .lock()
                .await
                .task_runtime_recovery_intents(after.as_deref(), BATCH)?;
            if intents.is_empty() {
                break;
            }
            for scope in intents {
                if let Err(error) = self.recover_task_start(&scope, true).await
                    && let Err(defer_error) = self
                        .defer_task_intent(
                            &scope,
                            TaskIntentWork::RecoverStart,
                            "task.recovery_blocked",
                            &error,
                        )
                        .await
                {
                    self.defer_task_reconcile(&scope.task, &defer_error, deferred)
                        .await?;
                }
                after = Some(scope.op_id);
            }
        }
        self.inner
            .store
            .lock()
            .await
            .rearm_task_planned_claims_on_boot(now_ms())?;
        Ok(())
    }

    async fn recover_task_start(&self, scope: &CommandScope, adopt: bool) -> Result<()> {
        let intent = {
            let store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            store.task_runtime_intent(scope)?
        };
        if let Some(intent) = intent {
            self.reconcile_task_start(&intent, adopt).await?;
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(crate) async fn force_detached_tasks(&self) -> Result<()> {
        let mut after = None;
        loop {
            let page = self
                .inner
                .store
                .lock()
                .await
                .task_runtime_shutdown_intents(after.as_deref(), 64)?;
            if page.is_empty() {
                return Ok(());
            }
            after = page.last().map(|scope| scope.op_id.clone());
            for scope in page {
                let outcome = async {
                    let intent = self.inner.store.lock().await.task_runtime_intent(&scope)?;
                    if let Some(intent) = intent
                        && self
                            .inner
                            .plugin_host
                            .force_task_runtime_root(&intent)
                            .await?
                    {
                        self.reconcile_task_start(&intent, false).await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = outcome {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.detached_task_stop_unconfirmed",
                        &[("task", &scope.task), ("attempt", &scope.attempt_id)],
                        Some(&error),
                    );
                }
            }
        }
    }

    async fn reconcile_task_start(&self, intent: &TaskRuntimeIntent, adopt: bool) -> Result<()> {
        if intent.attempt.route_binding.harness == cloud::HARNESS {
            return Ok(());
        }
        if intent.is_unbound_restored_adoption_start() {
            if crate::update_backup::restored_task_start_has_journal(
                &self.inner.data_root,
                &intent.scope,
            )? {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Restored adoption has Runtime journal evidence without its original custody. Restore the matching Store backup or WAL.",
                ));
            }
            let mut store = self.inner.store.lock().await;
            let change = store.settle_task_launch_refused(
                &intent.scope,
                TaskLaunchRefusal::RestoredAdoption,
                None,
                NativeWorkEvidence::ConfirmedAbsent,
                &operation_id(),
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            return Ok(());
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        let _ = adopt;
        let mut readback_scope = None;
        let mut readback_error = None;
        let proof = if intent.process_identity.is_some() {
            let readback = {
                let mut store = self.inner.store.lock().await;
                store.ensure_task_control_durable()?;
                store.plan_task_start_readback(&intent.scope, &operation_id(), now_ms())?
            };
            readback_scope = Some(readback.scope.clone());
            if let Some(proof) = &readback.recovery_exit {
                Some(proof.clone())
            } else {
                #[cfg(any(windows, target_os = "linux"))]
                if adopt && !intent.initial_turn_proven_unsent() {
                    match self
                        .inner
                        .plugin_host
                        .adopt_task_runtime(intent, &readback.scope)
                        .await
                    {
                        Ok(Some(events)) => {
                            self.publish_locked(&events);
                            return Ok(());
                        }
                        Ok(None) => {}
                        Err(error) => readback_error = Some(error),
                    }
                }
                match self
                    .inner
                    .plugin_host
                    .recover_task_custody(&readback, &intent.scope)
                    .await
                {
                    Ok(receipt)
                        if receipt.scope == readback.scope
                            && receipt.state == TaskRuntimeState::Stopped =>
                    {
                        let identity = receipt.process.ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task recovery receipt omitted its process identity",
                            )
                        })?;
                        let proof = TaskStopProof::ProcessExited {
                            identity,
                            exit_code: receipt.exit_code,
                            observed_at_ms: now_ms(),
                        };
                        self.inner
                            .store
                            .lock()
                            .await
                            .record_task_start_recovery_exit(
                                &intent.scope,
                                &readback.scope,
                                &proof,
                            )?;
                        Some(proof)
                    }
                    Ok(_) => None,
                    Err(error) => {
                        readback_error = Some(error);
                        None
                    }
                }
            }
        } else {
            None
        };
        let wip = match &proof {
            Some(proof) => {
                self.inner
                    .workspaces
                    .capture_stopped_task(intent, proof, self.operation_cancellation_receiver())
                    .await?
            }
            None => None,
        };
        let proven = proof.is_some();
        let unproven = !proven && readback_scope.is_some();
        let mut store = self.inner.store.lock().await;
        if proof.is_none()
            && let Some(scope) = readback_scope
        {
            let events =
                store.mark_task_custody_unknown(&scope, TaskIntentKind::Readback, now_ms())?;
            self.publish_locked(&events);
        }
        let change = store.settle_task_start_recovery(
            &intent.scope,
            proof,
            wip.as_ref(),
            &operation_id(),
            &operation_id(),
            now_ms(),
        )?;
        self.publish_locked(&change.events);
        drop(store);
        if proven && let Some(identity) = &intent.process_identity {
            self.inner
                .plugin_host
                .retire_task_plugin(&intent.scope, identity);
        }
        if unproven {
            return Err(readback_error.unwrap_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task start readback has not yet proved closed Runtime custody",
                )
            }));
        }
        Ok(())
    }

    async fn expire_task_claim(&self, task_id: &str) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        store.ensure_task_control_durable()?;
        let Some(scope) = store.due_task_claim_expiration(task_id, now_ms())? else {
            return Ok(());
        };
        match store.expire_task_claim(&scope, &operation_id(), now_ms()) {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) => {
                drop(store);
                self.defer_task_intent(
                    &scope,
                    TaskIntentWork::ExpireClaim,
                    "task.claim_expiry_blocked",
                    &error,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn dispatch_task_intent(
        &self,
        scope: &CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (intent, journal_pending) = {
            let store = self.inner.store.lock().await;
            match store.ensure_task_control_durable() {
                Ok(()) => {
                    let Some(intent) = store.task_runtime_intent(scope)? else {
                        return Ok(());
                    };
                    (intent, false)
                }
                Err(error)
                    if self
                        .inner
                        .store
                        .task_control_journal
                        .failed
                        .load(Ordering::Relaxed) =>
                {
                    let intent = emergency_task_stop(&store, scope)?.ok_or(error)?;
                    (intent, true)
                }
                Err(error) => return Err(error),
            }
        };
        if intent.attempt.route_binding.harness == cloud::HARNESS {
            return match intent.intent_kind {
                TaskIntentKind::Start => self.dispatch_cloud_start(intent, shutdown).await,
                TaskIntentKind::Stop | TaskIntentKind::RevisionChanged => {
                    self.stop_cloud_runtime(&intent, shutdown).await
                }
                TaskIntentKind::Readback => self.recover_task_start(scope, true).await,
            };
        }
        if intent.intent_kind == TaskIntentKind::Stop
            && let Some(proof) = &intent.recovery_exit
        {
            if !self
                .inner
                .store
                .lock()
                .await
                .begin_task_stop(scope, now_ms())?
            {
                return Ok(());
            }
            return self.finish_local_task_stop(&intent, proof, shutdown).await;
        }
        match intent.intent_kind {
            TaskIntentKind::Start
                if intent.recovery_deferred || intent.initial_turn_proven_unsent() =>
            {
                if let Err(error) = self.reconcile_task_start(&intent, true).await {
                    return self
                        .defer_task_intent(
                            &intent.scope,
                            TaskIntentWork::RecoverStart,
                            "task.recovery_blocked",
                            &error,
                        )
                        .await;
                }
                Ok(())
            }
            TaskIntentKind::Start => self.dispatch_task_start(intent, shutdown).await,
            TaskIntentKind::Stop if let Some(start) = intent.recovery_start => {
                if intent.dispatch_state == eliot_store::TaskDispatchState::Planned
                    && !self
                        .inner
                        .store
                        .lock()
                        .await
                        .begin_task_stop(&intent.scope, now_ms())?
                {
                    return Ok(());
                }
                // The committed Stop needs proof of closure. Reattaching the old
                // Runtime would leave the Stop pending and its writer live.
                let error = match self.recover_task_start(&start, false).await {
                    Err(error) => error,
                    Ok(()) => {
                        let store = self.inner.store.lock().await;
                        if store
                            .task_runtime_intent(&intent.scope)?
                            .is_some_and(|stop| {
                                matches!(
                                    stop.dispatch_state,
                                    eliot_store::TaskDispatchState::ConfirmedAbsent
                                )
                            })
                        {
                            return Ok(());
                        }
                        Error::new(
                            ErrorCode::ProcessCustodyUnproven,
                            "Readback of the original Task start has not proved closed custody",
                        )
                    }
                };
                self.defer_task_intent(
                    &intent.scope,
                    TaskIntentWork::Readback,
                    "task.stop_unconfirmed",
                    &error,
                )
                .await
            }
            TaskIntentKind::Stop => {
                if !journal_pending
                    && let Some(workspace) = &intent.workspace
                    && let Err(error) = self
                        .inner
                        .workspaces
                        .reconcile_revoked_task_workspace(&intent.scope, workspace)
                        .await
                {
                    if workspace.stop_proof.is_some() {
                        return Err(error);
                    }
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "task.workspace_stop_unconfirmed",
                        &[],
                        Some(&error),
                    );
                }
                let scope = &intent.scope;
                match self.inner.plugin_host.stop_task(scope.clone()).await {
                    Ok((receipt, proof))
                        if receipt.scope == *scope
                            && receipt.state == TaskRuntimeState::Stopped =>
                    {
                        if matches!(proof, TaskStopProof::ProcessExited { .. }) {
                            self.inner
                                .store
                                .lock()
                                .await
                                .retain_task_stop_exit(scope, &proof)?;
                        }
                        self.finish_local_task_stop(&intent, &proof, shutdown).await
                    }
                    Ok(_) => Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task stop receipt did not match its scope",
                    )),
                    Err(failure) => {
                        if failure.receipt.scope != *scope {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task stop failure did not match its scope",
                            ));
                        }
                        if failure.receipt.state == TaskRuntimeState::CustodyRetained {
                            let mut store = self.inner.store.lock().await;
                            let events = store.mark_task_custody_unknown(
                                scope,
                                TaskIntentKind::Stop,
                                now_ms(),
                            )?;
                            self.publish_locked(&events);
                        }
                        self.defer_task_intent(
                            scope,
                            TaskIntentWork::Readback,
                            "task.stop_unconfirmed",
                            &failure.error,
                        )
                        .await
                    }
                }
            }
            TaskIntentKind::Readback => self.reconcile_task_start(&intent, true).await,
            TaskIntentKind::RevisionChanged => self.dispatch_task_revision(intent).await,
        }
    }

    async fn finish_local_task_stop(
        &self,
        intent: &TaskRuntimeIntent,
        proof: &TaskStopProof,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = &intent.scope;
        let wip = match self
            .inner
            .workspaces
            .capture_stopped_task(intent, proof, shutdown)
            .await
        {
            Ok(wip) => wip,
            Err(error) => {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Readback,
                        "task.stop_wip_unconfirmed",
                        &error,
                    )
                    .await;
            }
        };
        let mut store = self.inner.store.lock().await;
        let change = store.record_task_stop_proof(scope, proof, wip.as_ref(), now_ms())?;
        self.publish_locked(&change.events);
        drop(store);
        if let TaskStopProof::ProcessExited { identity, .. } = proof {
            self.inner.plugin_host.retire_task_plugin(scope, identity);
        }
        Ok(())
    }

    async fn dispatch_task_start(
        &self,
        intent: TaskRuntimeIntent,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = intent.scope.clone();
        if matches!(
            intent.dispatch_state,
            eliot_store::TaskDispatchState::Sending | eliot_store::TaskDispatchState::Unknown
        ) && self.edited_start_is_superseded(&intent).await?
        {
            return self.reconcile_edited_task_start(&intent).await;
        }
        if intent.attempt.role == AttemptRole::Executor
            && intent.dispatch_state == TaskDispatchState::Planned
        {
            let gate_current = self
                .inner
                .store
                .lock()
                .await
                .executor_start_gate_current(&intent)?;
            if !gate_current {
                let error = Error::new(
                    ErrorCode::ProfileError,
                    "Executor Gate basis changed before start",
                );
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        }
        let TaskStartInputs {
            qualification,
            project,
            mut task_md,
            resume_session,
            retained_profile,
        } = match self.task_start_inputs(&intent).await {
            Ok(inputs) => inputs,
            Err(failure) => return self.refuse_task_start_input(&scope, failure).await,
        };
        let planned = intent.dispatch_state == TaskDispatchState::Planned;
        if planned
            && let Some(detail) = self
                .disk_reserve_blocker(Some(Path::new(&project.checkout)))
                .await?
        {
            return self.defer_task_disk_reserve(&scope, detail).await;
        }
        let workspace = match self
            .inner
            .workspaces
            .prepare_task_workspace(&intent, &project, &mut task_md, false, shutdown)
            .await
        {
            Ok(workspace) => workspace,
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {
                return self
                    .defer_task_intent(
                        &scope,
                        TaskIntentWork::Dispatch,
                        "task.workspace_custody_unproven",
                        &error,
                    )
                    .await;
            }
            Err(error) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        };
        let Some(executable) = qualification.target.executable.clone() else {
            let error = Error::new(
                ErrorCode::ProfileError,
                "Qualified executable evidence is missing",
            );
            return self
                .refuse_task_start(
                    &scope,
                    TaskLaunchRefusal::LocalRoute(TaskRouteWait::Qualification),
                    None,
                    &error,
                )
                .await;
        };
        // Subscribe before the read so a committed Stop cannot be missed
        // between checking the Attempt and waiting for its event. Dropping
        // profile.store closes the caller reply and stops its owned reader.
        let mut events = self.inner.bus.subscribe();
        let mut stops = self
            .inner
            .store
            .task_control_journal
            .stop_committed
            .subscribe();
        let request = tokio::select! {
            request = self.task_attempt_runtime(
                intent, qualification, executable, workspace, resume_session, retained_profile,
            ) => request,
            cancelled = self.wait_for_task_start_preparation_end(&scope, &mut events, &mut stops) => {
                cancelled?;
                return Ok(());
            },
        };
        if !self.task_start_preparation_active(&scope).await? {
            return Ok(());
        }
        let (request, snapshot) = match request {
            Ok(request) => request,
            Err(error) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        };
        if planned && let Some(detail) = self.disk_reserve_blocker(Some(&request.workspace)).await?
        {
            return self.defer_task_disk_reserve(&scope, detail).await;
        }
        let sending = {
            let mut store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            store.begin_task_start(
                &scope,
                &request.qualification,
                &request.executable,
                &snapshot,
                now_ms(),
            )
        };
        match sending {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) if error.code == ErrorCode::Busy => return Ok(()),
            Err(error) if matches!(error.code, ErrorCode::NotAllowed | ErrorCode::ProfileError) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
            Err(error) => return Err(error),
        }
        // A committed Stop must interrupt a hung native start instead of
        // waiting behind it: the worker holds the task's runtime slot.
        let mut start = std::pin::pin!(self.inner.plugin_host.start_task(request));
        let start = tokio::select! {
            result = &mut start => result,
            _ = self.wait_for_task_send_end(&scope, &mut events, &mut stops) => {
                Err(Box::new(TaskRuntimeError {
                    error: Error::new(
                        ErrorCode::Cancelled,
                        "Task Stop committed during start; start outcome unconfirmed",
                    ),
                    receipt: TaskRuntimeReceipt {
                        scope: scope.clone(),
                        process: None,
                        pre_native_auth_exit: None,
                        exit_code: None,
                        native_session: None,
                        first_turn_id: None,
                        state: TaskRuntimeState::Unknown,
                    },
                }))
            }
        };
        match start {
            Ok(receipt) if receipt.scope == scope && receipt.state == TaskRuntimeState::Ready => {
                Ok(())
            }
            Ok(_) => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task start receipt did not match its scope",
            )),
            Err(failure) if failure.receipt.state == TaskRuntimeState::Refused => {
                self.refuse_task_start(
                    &scope,
                    TaskLaunchRefusal::Other,
                    failure.receipt.pre_native_auth_exit,
                    &failure.error,
                )
                .await
            }
            Err(failure) => {
                let work = {
                    let mut store = self.inner.store.lock().await;
                    let change = store.mark_task_start_unknown(
                        &scope,
                        NativeWorkEvidence::Unknown,
                        now_ms(),
                    )?;
                    self.publish_locked(&change.events);
                    if store.task_runtime_intent(&scope)?.is_some_and(|start| {
                        start.process_identity.is_some()
                            && (start.initial_turn_proven_unsent()
                                || (start.continuation.is_some()
                                    && start.initial_turn_op_id.is_none()))
                    }) {
                        TaskIntentWork::RecoverStart
                    } else {
                        TaskIntentWork::Readback
                    }
                };
                self.defer_task_intent(&scope, work, "task.launch_unconfirmed", &failure.error)
                    .await
            }
        }
    }

    async fn task_start_preparation_active(&self, scope: &CommandScope) -> Result<bool> {
        let store = self.inner.store.lock().await;
        let Some(intent) = store.task_runtime_intent(scope)? else {
            return Ok(false);
        };
        Ok(intent.scope == *scope
            && intent.intent_kind == TaskIntentKind::Start
            && intent.dispatch_state == TaskDispatchState::Planned
            && intent.attempt.status == AttemptStatus::Starting)
    }

    async fn wait_for_task_start_preparation_end(
        &self,
        scope: &CommandScope,
        events: &mut broadcast::Receiver<Event>,
        stops: &mut watch::Receiver<()>,
    ) -> Result<()> {
        loop {
            if !self.task_start_preparation_active(scope).await? {
                return Ok(());
            }
            tokio::select! {
                event = events.recv() => match event {
                    Ok(event) if task_event_key(&event) == Some(scope.task.as_str()) => {}
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    )),
                },
                signal = stops.changed() => signal.map_err(|_| Error::new(
                    ErrorCode::Unavailable,
                    "Task Stop commit signal is closed",
                ))?,
            }
        }
    }

    async fn task_send_active(&self, scope: &CommandScope) -> Result<bool> {
        let store = self.inner.store.lock().await;
        let Some(intent) = store.task_runtime_intent(scope)? else {
            return Ok(false);
        };
        Ok(matches!(
            intent.attempt.status,
            AttemptStatus::Starting | AttemptStatus::Running
        ))
    }

    async fn wait_for_task_send_end(
        &self,
        scope: &CommandScope,
        events: &mut broadcast::Receiver<Event>,
        stops: &mut watch::Receiver<()>,
    ) -> Result<()> {
        loop {
            if !self.task_send_active(scope).await? {
                return Ok(());
            }
            tokio::select! {
                event = events.recv() => match event {
                    Ok(event) if task_event_key(&event) == Some(scope.task.as_str()) => {}
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    )),
                },
                signal = stops.changed() => signal.map_err(|_| Error::new(
                    ErrorCode::Unavailable,
                    "Task Stop commit signal is closed",
                ))?,
            }
        }
    }

    async fn task_start_inputs(
        &self,
        intent: &TaskRuntimeIntent,
    ) -> std::result::Result<TaskStartInputs, TaskStartInputError> {
        let resume_session = match (&intent.native_scope, &intent.native_ref) {
            (None, None) if !intent.adopted_attempt || intent.external_adoption.is_some() => {
                intent.external_adoption.clone()
            }
            (Some(native_scope), Some(native_ref)) => {
                let session = TaskNativeSession {
                    native_scope: native_scope.clone(),
                    native_ref: native_ref.clone(),
                };
                session.validate()?;
                Some(session)
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task retained native session binding is incomplete",
                )
                .into());
            }
        };
        let task_md = self.task_card_for_intent(intent).await?;
        let (project, route) = {
            let store = self.inner.store.lock().await;
            if intent.adopted_attempt {
                store.require_task_adoption_project(&intent.scope)?;
            }
            let project = store
                .get_project_registration("owner", &intent.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Task Project registration is unavailable",
                    )
                })?;
            let route = store
                .selected_route(&intent.attempt.route_binding.route_id)
                .map_err(|error| TaskStartInputError {
                    route_wait: (error.code == ErrorCode::NotFound)
                        .then_some(TaskRouteWait::Missing),
                    error: Box::new(error),
                })?;
            (project, route)
        };
        let (qualification, retained_profile) = self
            .task_start_qualification(&route, intent)
            .await
            .map_err(|error| TaskStartInputError {
                route_wait: (error.code == ErrorCode::ProfileError)
                    .then_some(TaskRouteWait::Qualification),
                error: Box::new(error),
            })?;
        let retained_resume =
            intent.dispatch_state == TaskDispatchState::Planned && intent.retained_resume;
        if !intent.accepts_start_qualification(&qualification)
            || (!retained_resume
                && qualification
                    .accepted_route(intent.attempt.route_binding.routes_rev)
                    .as_ref()
                    != Some(&intent.attempt.route_binding))
        {
            return Err(TaskStartInputError {
                error: Box::new(Error::new(
                    ErrorCode::ProfileError,
                    "Task route qualification is no longer current",
                )),
                route_wait: Some(TaskRouteWait::Qualification),
            });
        }
        Ok(TaskStartInputs {
            qualification,
            project,
            task_md,
            resume_session,
            retained_profile,
        })
    }

    async fn edited_start_is_superseded(&self, intent: &TaskRuntimeIntent) -> Result<bool> {
        let (task, _) = self
            .inner
            .store
            .lock()
            .await
            .task_definition(&intent.scope.task)?;
        Ok(task.rev > intent.scope.rev)
    }

    /// Render the Store definition fenced by this exact TaskAttempt revision.
    /// Initial start and revision.changed use the same card renderer, while
    /// updates additionally refuse a stale/current-definition mismatch.
    async fn task_card_for_intent(&self, intent: &TaskRuntimeIntent) -> Result<String> {
        let (task, definition) = {
            let store = self.inner.store.lock().await;
            store.task_definition(&intent.scope.task)?
        };
        if task.rev != intent.scope.rev || task.r#gen != intent.scope.r#gen {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task scope no longer names the current revision",
            ));
        }
        if definition.project_id != intent.project_id {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Task project changed during runtime dispatch",
            ));
        }
        let policy = self.secret_policy_snapshot();
        let encoded = serde_json::to_value(&definition)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task definition could not be encoded"))?;
        if policy.contains_native_value(&encoded) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task definition contains a native credential",
            ));
        }
        let task_md = crate::work_truth::render_task_definition(
            &intent.scope.task,
            intent.scope.rev,
            &definition,
        )?;
        if policy.contains_native_secret(&task_md) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Rendered Task card contains a native credential",
            ));
        }
        Ok(task_md)
    }

    async fn reconcile_edited_task_start(&self, intent: &TaskRuntimeIntent) -> Result<()> {
        let scope = &intent.scope;
        let error = match self.inner.plugin_host.read_live_task_start(scope).await {
            Ok(Some(session)) => {
                let change = self.inner.store.lock().await.record_task_native_session(
                    scope,
                    &session.native_scope,
                    &session.native_ref,
                    now_ms(),
                )?;
                self.publish_locked(&change.events);
                return Ok(());
            }
            Ok(None) => Error::new(
                ErrorCode::NativeReadback,
                "Task start is awaiting exact native session readback after edit",
            ),
            Err(error) => error,
        };
        self.defer_task_intent(
            scope,
            TaskIntentWork::Readback,
            "task.edited_start_readback_deferred",
            &error,
        )
        .await?;
        Ok(())
    }

    async fn dispatch_task_revision(&self, intent: TaskRuntimeIntent) -> Result<()> {
        use eliot_store::TaskDispatchState;
        let scope = &intent.scope;
        if intent.dispatch_state == TaskDispatchState::Planned {
            if self.inner.plugin_host.task_runtime_lacks_live_edits(scope) {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_runtime_unsupported",
                        &Error::new(
                            ErrorCode::Unsupported,
                            "This Runtime predates live correction edits. Stop and resume the Task to use the revised definition.",
                        ),
                    )
                    .await;
            }
            let ready = self
                .inner
                .store
                .lock()
                .await
                .task_revision_input_ready(scope)?;
            if !ready {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_boundary_pending",
                        &Error::new(
                            ErrorCode::Busy,
                            "Waiting for the prior Task input to settle",
                        ),
                    )
                    .await;
            }
            let mut card = self.task_card_for_intent(&intent).await?;
            self.inner
                .workspaces
                .refresh_task_workspace_card(&intent, &mut card)
                .await?;
            return self
                .send_task_revision_initial_turn(scope, Some(&card))
                .await;
        }
        if intent.revision_input_operation.is_some() {
            if matches!(
                intent.dispatch_state,
                TaskDispatchState::Sending | TaskDispatchState::Unknown
            ) {
                let runtime = self.inner.store.lock().await.task_source_runtime(scope)?;
                if let Some(runtime) = runtime
                    && self
                        .inner
                        .plugin_host
                        .settle_unsent_task_revision(&runtime, false)
                        .await?
                {
                    return Ok(());
                }
                // The source receipt settles a reserved send. Missing receipt
                // alone cannot authorize another native input.
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Readback,
                        "task.revision_input_unconfirmed",
                        &Error::new(
                            ErrorCode::Unknown,
                            "Waiting for the original correction receipt",
                        ),
                    )
                    .await;
            }
            return Ok(());
        }
        if intent.dispatch_state == TaskDispatchState::Applied {
            return self.send_task_revision_initial_turn(scope, None).await;
        }
        if !matches!(
            intent.dispatch_state,
            TaskDispatchState::Sending | TaskDispatchState::Unknown
        ) {
            return Ok(());
        }
        // Older daemons could send a revision RPC before freezing any native
        // input. Read that exact RPC back before using the new delivery path.
        let params = TaskRevisionChangedParams {
            scope: scope.clone(),
            task_md_digest: intent.revision_digest.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Retained Task revision has no card digest",
                )
            })?,
        };
        let result = self.inner.plugin_host.read_task_revision(&params).await;
        let outcome = match &result {
            Ok(Some(ack)) => TaskRevisionOutcome::Acknowledged(ack),
            Ok(None) => TaskRevisionOutcome::Absent,
            Err(error) if eliot_core::api::harness::is_codex_account_fence(error) => {
                TaskRevisionOutcome::AccountRefused
            }
            Err(error) => {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Readback,
                        "task.revision_unconfirmed",
                        error,
                    )
                    .await;
            }
        };
        let change =
            self.inner
                .store
                .lock()
                .await
                .settle_task_revision(&params, outcome, now_ms())?;
        self.publish_locked(&change.events);
        if change.value {
            self.send_task_revision_initial_turn(scope, None).await?;
        }
        Ok(())
    }

    async fn send_task_revision_initial_turn(
        &self,
        scope: &CommandScope,
        card: Option<&str>,
    ) -> Result<()> {
        let workspace = {
            let store = self.inner.store.lock().await;
            store
                .task_runtime_intent(scope)?
                .and_then(|intent| intent.workspace)
                .and_then(|workspace| workspace.preparation)
                .map(|input| input.worktree_path)
        };
        if let Some(detail) = self
            .disk_reserve_blocker(workspace.as_deref().map(Path::new))
            .await?
        {
            return self.defer_task_disk_reserve(scope, detail).await;
        }
        if card.is_some() {
            match self.inner.plugin_host.task_input_ready(scope).await {
                Ok(true) => {}
                Ok(false) => {
                    return self
                        .defer_task_intent(
                            scope,
                            TaskIntentWork::Dispatch,
                            "task.revision_input_preflight_pending",
                            &Error::new(
                                ErrorCode::Busy,
                                "Waiting for Muse to prove the exact idle Task session",
                            ),
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .defer_task_intent(
                            scope,
                            TaskIntentWork::Dispatch,
                            "task.revision_input_preflight_deferred",
                            &error,
                        )
                        .await;
                }
            }
        }
        let turn_op_id = format!("task-turn-{}", scope.op_id);
        let input = {
            let mut store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            let prompt = if card.is_some() {
                format!(
                    "The Owner revised this Task to revision {}. Use the definition below. \
                         Pass --rev {} to task done, note, or blocked (rev={} over MCP). \
                         If the input receipt is still settling, retry the same result operation ID.",
                    scope.rev, scope.rev, scope.rev,
                )
            } else {
                TASK_INITIAL_INPUT.to_owned()
            };
            let text = self
                .inner
                .plugin_host
                .prepare_task_input_context(&store, scope, &prompt, card);
            store.begin_task_initial_turn(scope, &turn_op_id, text, now_ms())?
        };
        let Some((turn_op_id, input)) = input else {
            return Ok(());
        };
        // Subscribe before the send so a committed Stop cannot be missed
        // between beginning the turn and waiting for its receipt. A hung
        // native send must not hold the task's runtime slot past a Stop.
        let mut events = self.inner.bus.subscribe();
        let mut stops = self
            .inner
            .store
            .task_control_journal
            .stop_committed
            .subscribe();
        let mut send = std::pin::pin!(self.inner.plugin_host.send_task_input(&turn_op_id, &input));
        let outcome = tokio::select! {
            outcome = &mut send => outcome,
            _ = self.wait_for_task_send_end(scope, &mut events, &mut stops) => {
                let error = Error::new(
                    ErrorCode::Cancelled,
                    "Task Stop committed during turn send; send outcome unconfirmed",
                );
                self.inner.store.lock().await.note_task_turn_send_failure(
                    &input,
                    &turn_op_id,
                    false,
                    now_ms(),
                )?;
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_turn_deferred",
                        &error,
                    )
                    .await;
            }
        };
        let turn_id = match outcome {
            // New edits commit from the existing source receipt. Leave the
            // successful transport response available only as native evidence.
            Ok(_) if card.is_some() => return Ok(()),
            Ok(turn_id) => turn_id,
            Err(error) if eliot_core::api::harness::is_codex_account_fence(&error) => return Ok(()),
            Err(error) => {
                self.inner.store.lock().await.note_task_turn_send_failure(
                    &input,
                    &turn_op_id,
                    error.code == ErrorCode::NativeNotDispatched,
                    now_ms(),
                )?;
                if error.code == ErrorCode::NativeNotDispatched {
                    return self
                        .defer_task_intent(
                            scope,
                            TaskIntentWork::Dispatch,
                            "task.revision_turn_deferred",
                            &error,
                        )
                        .await;
                }
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.revision_turn_unconfirmed",
                    &[],
                    Some(&error),
                );
                return Ok(());
            }
        };
        let change = self.inner.store.lock().await.record_task_turn(
            scope,
            &turn_op_id,
            &turn_id,
            &operation_id(),
            now_ms(),
        )?;
        self.publish_locked(&change.events);
        Ok(())
    }

    async fn defer_task_disk_reserve(&self, scope: &CommandScope, detail: String) -> Result<()> {
        self.defer_task_intent(
            scope,
            TaskIntentWork::Dispatch,
            "task.dispatch_disk_reserve",
            &Error::new(ErrorCode::InsufficientDiskSpace, detail),
        )
        .await
    }

    async fn defer_task_intent(
        &self,
        scope: &CommandScope,
        work: TaskIntentWork,
        log_kind: &str,
        error: &Error,
    ) -> Result<()> {
        let policy = self.secret_policy_snapshot();
        let error = error.clone().sanitized(&policy);
        let detail = format!("{}: {}", error.code, error.message);
        let detail = eliot_core::api::truncate_bytes(&detail, 512).0;
        let events = self.inner.store.lock().await.defer_task_runtime_intent(
            scope,
            work,
            &detail,
            now_ms(),
        )?;
        self.publish_locked(&events);
        if !events.is_empty() {
            crate::logging::record(
                &policy,
                log_kind,
                &[("operation_id", &scope.op_id)],
                Some(&error),
            );
        }
        Ok(())
    }

    pub(in crate::router) fn task_process_profile(
        &self,
        binding: &AcceptedRouteBinding,
        executable: &eliot_core::api::RouteExecutableIdentity,
    ) -> Result<Value> {
        let profile = self.route_profile_snapshot(&binding.harness, &binding.process_profile_id)?;
        self.prepare_task_profile(binding, executable, profile)
    }

    fn prepare_task_profile(
        &self,
        binding: &AcceptedRouteBinding,
        executable: &eliot_core::api::RouteExecutableIdentity,
        mut profile: Value,
    ) -> Result<Value> {
        let profile_revision = eliot_core::api::process_profile_revision(
            &profile,
            Some(&binding.process_profile_rev),
        )?;
        if profile_revision != binding.process_profile_rev {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task process profile changed after qualification",
            ));
        }
        profile["cmd"] = json!(executable.path);
        profile[AcceptedRouteBinding::SNAPSHOT_FIELD] = json!(binding);
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        crate::config::capture_build_inputs(&mut profile, |name| std::env::var_os(name))?;
        Ok(profile)
    }

    pub(in crate::router) async fn resolve_task_profile(
        &self,
        binding: &AcceptedRouteBinding,
        mut profile: Value,
    ) -> Result<Value> {
        if profile["model"].as_str() != Some(&binding.model) {
            let selection = eliot_core::api::LaunchCommandArgs {
                model: Some(binding.model.clone()),
                ..Default::default()
            };
            // Ad-hoc and native-only profiles have no named selector surface.
            // Their adapter verifies the qualified pair against its own session catalogue.
            if binding.process_profile_id == crate::adhoc::adhoc_profile_name(&binding.harness)
                || matches!(
                    eliot_core::api::harness::ProfileCapabilities::of(&binding.harness)
                        .launch_model_scope,
                    eliot_core::api::harness::LaunchModelScope::Unsupported
                )
            {
                selection.freeze_saved_selectors(&mut profile);
            } else {
                self.resolve_launch_selection(
                    &binding.harness,
                    &binding.process_profile_id,
                    &mut profile,
                    &selection,
                    std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
                )
                .await?;
            }
        }
        Ok(profile)
    }

    async fn task_attempt_runtime(
        &self,
        intent: TaskRuntimeIntent,
        qualification: RouteQualificationBinding,
        executable: eliot_core::api::RouteExecutableIdentity,
        (workspace, handoff): (
            std::path::PathBuf,
            Option<eliot_store::TaskWorkspaceHandoff>,
        ),
        resume_session: Option<TaskNativeSession>,
        retained_profile: Option<Value>,
    ) -> Result<(TaskAttemptRuntime, Value)> {
        let workflow = self
            .inner
            .store
            .lock()
            .await
            .workflow_definition()?
            .definition
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "no accepted workflow; Owner can use workflow.edit",
                )
            })?;
        let deadlines = RuntimeDeadlines::from(&workflow.limits);
        let binding = &intent.attempt.route_binding;
        // Retain only the qualified inputs, before capturing environment
        // values, native store readback and per-launch metadata.
        let snapshot = match retained_profile {
            Some(profile) => profile,
            None => self.route_profile_snapshot(&binding.harness, &binding.process_profile_id)?,
        };
        if self.secret_policy_snapshot().contains_value(&snapshot) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task profile contains a credential",
            ));
        }
        let profile = self.prepare_task_profile(binding, &executable, snapshot.clone())?;
        let mut profile = self.resolve_task_profile(binding, profile).await?;
        let target_environment = Value::Object(crate::config::build_process_environment(&profile)?);
        crate::proxy::check_profile_ready(&profile)
            .await
            .map_err(|error| error.with_code(ErrorCode::ProfileError))?;
        // External native stores need separate profile readback. OpenCode
        // owns an isolated store addressed by the exact Attempt at launch.
        if eliot_core::api::HarnessCapabilities::of(&binding.harness)
            .frozen_store_environment
            .is_some()
        {
            let native_store = self
                .inner
                .plugin_host
                .profile_store(
                    profile.clone(),
                    workspace.to_str().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "Task Workspace is not UTF-8")
                    })?,
                )
                .await?;
            if resume_session
                .as_ref()
                .is_some_and(|session| session.native_scope != native_store.binding.native_scope)
            {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "Task native session no longer matches the verified store",
                ));
            }
            profile["native_store_binding"] = json!(native_store.binding);
            if let Some(digest) = native_store.catalogue_digest {
                profile["native_launch_metadata"] =
                    json!({"command_id": intent.scope.op_id, "catalogue_digest": digest});
            }
        }
        crate::config::verify_stand_native_route(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
            target_environment.as_object(),
        )?;
        let fresh_start = intent.continuation.is_none() && resume_session.is_none();
        let handoff = handoff.filter(|_| fresh_start);
        let mut initial_input = if intent.attempt.role == AttemptRole::Reviewer {
            task_review_input(
                &self.inner.store,
                &self.inner.secrets,
                &workspace,
                &intent.scope,
            )
            .await?
        } else if intent.attempt.role == AttemptRole::Manager {
            let scope = &intent.scope;
            let context = self
                .inner
                .store
                .lock()
                .await
                .task_manager_plan_context(scope)?;
            if self.secret_policy_snapshot().contains_value(&context) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Task plan context contains a credential",
                ));
            }
            format!(
                "Read the Task definition below, including the original request and goal, and plan without editing project files. \
                 Use the managed Swarm MCP server to submit the full next set of children through task.plan. \
                 Use task_id {}, rev {}, gen {}, and attempt_id {}. \
                 Include the original criterion IDs each child covers. \
                 After an accepted_pending receipt, your plan is queued for application after this Attempt stops. \
                 Use the committed child outcomes and rejection findings below when updating a plan.\n\n{context}",
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                context = eliot_core::fence_untrusted_text(&context.to_string()),
            )
        } else if intent.attempt.role == AttemptRole::Analyst {
            let (subject, evidence) = self
                .inner
                .store
                .lock()
                .await
                .task_analysis_packet(&intent.scope)?;
            let mut subject = json!(subject);
            subject["kind"] = json!("analysis");
            let packet = json!({"subject":subject,"evidence":evidence});
            if self.secret_policy_snapshot().contains_value(&packet) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Task analysis packet contains a credential",
                ));
            }
            format!(
                "Read .swarm/task.md. Analyze why the executor stalled, and propose a concrete next step. This is an analysis assignment. The Task Workspace and required checks use its frozen base; do not advise merging or rebasing onto newer main unless the packet records an integration rework with a required publication base. Submit task.verdict with kind=analysis, this exact subject, and your decision and evidence.\n\n{packet}"
            )
        } else if let Some(continuation) = intent.continuation {
            continuation
        } else {
            let findings = self
                .inner
                .store
                .lock()
                .await
                .previous_review_findings(&intent.scope)?;
            if let Some(findings) = findings {
                let safe = self.secret_policy_snapshot().redact_text(&findings);
                format!(
                    "{TASK_INITIAL_INPUT}\n\nAddress the previous review findings before submitting done.\n\n{}",
                    eliot_core::fence_untrusted_text(&safe)
                )
            } else {
                TASK_INITIAL_INPUT.to_owned()
            }
        };
        if let Some(handoff) = handoff {
            initial_input.push_str(&format!(
                "\n\nTask handoff from executor Attempt {} (generation {}, revision {}). \
                 The verified handoff tip is {}. Inspect the retained Workspace and continue the remaining work \
                 using the current task card. The previous comparison base was {}.",
                handoff.source.attempt_id,
                handoff.source.r#gen,
                handoff.source_revision,
                handoff.tip,
                handoff.comparison_base,
            ));
        }
        if intent.attempt.role == AttemptRole::Executor
            && let Some(rework) = self
                .inner
                .store
                .lock()
                .await
                .task_integration_rework(&intent.scope)?
            && (fresh_start || !rework.starts_on_main())
        {
            initial_input.push_str("\n\n");
            initial_input.push_str(&rework.port_instructions().unwrap_or_else(|| {
                format!(
                    "The integrator rejected Task commit {} against publication main at {}. \
                     Keep the Task's changes on this Workspace branch. Merge that exact main commit \
                     (or rebase the Task changes onto it), resolve the integration failure, and \
                     commit the corrected result before submitting done.",
                    rework.rejected_commit, rework.required_base,
                )
            }));
        }
        let request = TaskAttemptRuntime {
            scope: intent.scope,
            deadlines,
            qualification,
            executable,
            profile,
            workspace,
            target_environment,
            initial_turn_op_id: operation_id(),
            stop_op_id: operation_id(),
            initial_input,
            resume_session,
            external_adoption: intent.external_adoption.is_some(),
            retained_adopted_workspace: intent.adopted_attempt
                && intent.external_adoption.is_none(),
        };
        Ok((request, snapshot))
    }

    async fn refuse_task_start_input(
        &self,
        scope: &CommandScope,
        failure: TaskStartInputError,
    ) -> Result<()> {
        if transient_admission_change(&failure.error) {
            return Ok(());
        }
        let refusal = failure
            .route_wait
            .map_or(TaskLaunchRefusal::Other, TaskLaunchRefusal::LocalRoute);
        self.refuse_task_start(scope, refusal, None, &failure.error)
            .await
    }

    async fn refuse_task_start(
        &self,
        scope: &CommandScope,
        refusal: TaskLaunchRefusal<'_>,
        auth_exit: Option<(eliot_core::ProcessIdentity, i64, String)>,
        error: &Error,
    ) -> Result<()> {
        let auth_process_exit = auth_exit
            .as_ref()
            .map(|(identity, observed_at_ms, _)| (identity, *observed_at_ms));
        let detail;
        let refusal = if error.failure_where.as_deref()
            == Some(eliot_store::TASK_ADOPTION_PROJECT_DRIFT)
        {
            TaskLaunchRefusal::AdoptionProject
        } else if auth_process_exit.is_some() {
            TaskLaunchRefusal::Provider(ProviderRestrictionKind::Auth)
        } else if let Some(kind) = task_provider_launch_failure(error) {
            TaskLaunchRefusal::Provider(kind)
        } else if refusal == TaskLaunchRefusal::Other
            && matches!(
                error.code,
                ErrorCode::UnsupportedEffort | ErrorCode::UnknownModel | ErrorCode::ProfileError
            )
        {
            detail = self
                .secret_policy_snapshot()
                .redact_bounded(&error.message, 512);
            TaskLaunchRefusal::Profile(&detail)
        } else {
            refusal
        };
        let mut store = self.inner.store.lock().await;
        let change = store.settle_task_launch_refused(
            scope,
            refusal,
            auth_process_exit,
            NativeWorkEvidence::ConfirmedAbsent,
            &operation_id(),
            now_ms(),
        );
        match change {
            Ok(change) => {
                self.publish_locked(&change.events);
            }
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
        drop(store);
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "task.launch_refused",
            &[],
            Some(error),
        );
        Ok(())
    }

    async fn claim_ready_task(&self, task_id: &str) -> Result<()> {
        let Some(task) = self.inner.store.lock().await.ready_direct_task(task_id)? else {
            return Ok(());
        };
        let input = self
            .task_claim_input(&task, Some(AttemptRole::Executor))
            .await?;
        let mut store = self.inner.store.lock().await;
        store.ensure_task_control_durable()?;
        match store.claim_task(&input, now_ms()) {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
        Ok(())
    }

    pub(in crate::router) async fn prepare_external_task_adoption(
        &self,
        request: &TaskAdoptRequest,
    ) -> Result<(ProjectRegistrationView, TaskClaimInput)> {
        let project_id = &request.definition.project_id;
        let (project, routes_rev, route) = {
            let store = self.inner.store.lock().await;
            let project = store
                .get_project_registration("owner", project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "The selected Project is not registered",
                    )
                })?;
            let (revision, route) = store
                .select_initial_task_executor_route(project_id)?
                .filter(|(_, route)| route.id == request.route_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ScopeMismatch,
                        "The adoption route must be the selected Project executor route",
                    )
                })?;
            (project, revision, route)
        };
        if !eliot_core::api::HarnessCapabilities::of(&route.harness).task_external_adoption
            || !route.has_task_model()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "External Task adoption requires a qualified local Muse route",
            ));
        }
        self.ensure_disk_reserve_for_new_claim(project_id).await?;
        crate::project_registration::verify_project_registration(&self.inner.data_root, &project)
            .await?;
        let qualification = self.task_route_qualification(&route, false).await?;
        let binding = qualification.accepted_route(routes_rev).ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Adoption requires a complete Task route qualification",
            )
        })?;
        let executable = qualification.target.executable.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qualified Muse executable evidence is missing",
            )
        })?;
        if crate::adhoc::uses_qualified_executable(&binding.harness) {
            crate::adhoc::verify_qualified_executable(
                executable,
                std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
            )
            .await?;
        }
        let profile = self.task_process_profile(&binding, executable)?;
        crate::config::build_verified_process_environment(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
        )?;
        let profile = self.resolve_task_profile(&binding, profile).await?;
        crate::proxy::check_profile_ready(&profile).await?;
        self.inner
            .plugin_host
            .probe_external_task_session(
                profile,
                &project.checkout,
                &request.native,
                &binding.model,
            )
            .await?;
        Ok((
            project,
            TaskClaimInput {
                task_id: request.id.clone(),
                expected_rev: 1,
                op_id: operation_id(),
                attempt_id: operation_id(),
                route_binding: Some(binding),
                qualification_binding: Some(qualification),
                external_blockers: Vec::new(),
            },
        ))
    }

    async fn reconcile_retained_route(&self, task_id: &str) -> Result<()> {
        let (intent, route) = {
            let store = self.inner.store.lock().await;
            let Some(intent) = store.task_retained_route_wait(task_id)? else {
                return Ok(());
            };
            let route = match store.selected_route(&intent.attempt.route_binding.route_id) {
                Ok(route) => route,
                Err(error) if error.code == ErrorCode::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            (intent, route)
        };
        let qualification = match self.task_start_qualification(&route, &intent).await {
            Ok((qualification, _)) => qualification,
            Err(error) if error.code == ErrorCode::ProfileError => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut store = self.inner.store.lock().await;
        let events = store.continue_task_retained_route(&intent.scope, &qualification, now_ms())?;
        self.publish_locked(&events);
        Ok(())
    }

    async fn reconcile_task_executor_replacement(&self, task_id: &str) -> Result<()> {
        let Some(task) = self
            .inner
            .store
            .lock()
            .await
            .task_replacement_candidate(task_id)?
        else {
            return Ok(());
        };
        let refusal = self
            .inner
            .store
            .lock()
            .await
            .task_cyber_policy_refusal(task_id)?;
        let input = self
            .task_claim_input(&task, Some(AttemptRole::Executor))
            .await?;
        let events = self
            .inner
            .store
            .lock()
            .await
            .reconcile_task_replacement(&input, now_ms())?;
        self.publish_locked(&events);
        if let (Some(refusal), Some(route)) = (refusal, &input.route_binding)
            && events
                .iter()
                .any(|event| event.kind == "task.gate_auto_approved")
        {
            let message = format!(
                "Task {} Attempt {} on route {}: the provider refused turn {} with its structured cyber_policy refusal (\"{}\"). Swarm replaced the executor on route {} with the Task handoff. A refusal there is final.",
                refusal.task_id,
                refusal.attempt_id,
                refusal.route_id,
                refusal.turn_id,
                refusal.message.as_deref().unwrap_or("no message"),
                route.route_id,
            );
            self.notify_cyber_policy_reroute(
                &json!(["task", refusal.task_id, refusal.seq]),
                refusal.ts,
                &message,
            )
            .await?;
        }
        Ok(())
    }

    /// Keep only the refused route's cyber-verified fallbacks while a Task
    /// waits on a cyber-policy refusal; a final refusal keeps none.
    async fn cyber_policy_routes(
        &self,
        task: &str,
        mut routes: Vec<(i64, RouteDefinition)>,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        let Some(refusal) = self
            .inner
            .store
            .lock()
            .await
            .task_cyber_policy_refusal(task)?
        else {
            return Ok(routes);
        };
        if refusal.r#final {
            return Ok(Vec::new());
        }
        let eligible = self.cyber_policy_fallbacks(&refusal.route_id).await?;
        routes.retain(|(_, route)| eligible.iter().any(|(allowed, _)| allowed.id == route.id));
        Ok(routes)
    }

    async fn claim_task_manager(&self, task_id: &str) -> Result<()> {
        let ready = {
            let store = self.inner.store.lock().await;
            store.ready_task_manager(task_id, None)?
        };
        let Some((task, needs_owner)) = ready else {
            return Ok(());
        };
        let request = TaskManagerStartRequest {
            id: operation_id(),
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
        };
        match self
            .submit_task_manager(None, &request, &task, needs_owner)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if transient_admission_change(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(in crate::router) async fn admit_task_manager(
        &self,
        principal: &Principal,
        request: &TaskManagerStartRequest,
    ) -> Result<TaskManagerStartResponse> {
        request.validate()?;
        let (task, needs_owner) = {
            let mut store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            let ready = crate::router::auth::store_as(&mut store, principal, |store, name| {
                match store.task_manager_start_receipt(name, request)? {
                    Some(receipt) => Ok(Err(receipt)),
                    None => Ok(Ok(store.ready_task_manager(&request.task_id, Some(name))?)),
                }
            })?;
            match ready {
                Ok(ready) => ready,
                Err(receipt) => return Ok(receipt),
            }
        }
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Conflict,
                "Task already has a manager or pending plan, or cannot start planning",
            )
        })?;
        if task.rev != request.expected_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task revision changed before manager admission",
            ));
        }
        self.submit_task_manager(Some(principal), request, &task, needs_owner)
            .await
    }

    async fn submit_task_manager(
        &self,
        principal: Option<&Principal>,
        request: &TaskManagerStartRequest,
        task: &TaskClaimCandidate,
        needs_owner: bool,
    ) -> Result<TaskManagerStartResponse> {
        let input = self
            .task_claim_input(task, (!needs_owner).then_some(AttemptRole::Manager))
            .await?;
        let mut store = self.inner.store.lock().await;
        store.ensure_task_control_durable()?;
        let change = match principal {
            Some(principal) => {
                crate::router::auth::store_as(&mut store, principal, |store, name| {
                    store.admit_task_manager(Some(name), request, &input, now_ms())
                })?
            }
            None => store.admit_task_manager(None, request, &input, now_ms())?,
        };
        self.publish_locked(&change.events);
        Ok(change.value)
    }

    async fn task_claim_input(
        &self,
        task: &TaskClaimCandidate,
        role: Option<AttemptRole>,
    ) -> Result<TaskClaimInput> {
        let mut input = TaskClaimInput {
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
            op_id: operation_id(),
            attempt_id: operation_id(),
            route_binding: None,
            qualification_binding: None,
            external_blockers: Vec::new(),
        };
        let Some(role) = role else {
            return Ok(input);
        };
        if let Some(detail) = self.project_disk_reserve_blocker(&task.project_id).await? {
            input.external_blockers.push(ClaimBlocker {
                reason: ClaimBlockerReason::QueuePressure,
                blocking_ids: Vec::new(),
                retry_at_ms: Some(now_ms().saturating_add(30_000)),
                detail: Some(detail),
            });
            return Ok(input);
        }
        let routes = {
            let store = self.inner.store.lock().await;
            if role == AttemptRole::Manager {
                store.select_task_manager_routes(&task.task_id, &task.project_id)
            } else {
                store.select_task_executor_routes(&task.task_id, &task.project_id)
            }
        };
        let routes = match routes {
            Ok(routes) if role == AttemptRole::Executor => {
                self.cyber_policy_routes(&task.task_id, routes).await
            }
            routes => routes,
        };
        match routes {
            Ok(routes) if routes.is_empty() => {
                let mut store = self.inner.store.lock().await;
                let events = store.activate_task_provider_wait(&task.task_id, now_ms())?;
                self.publish_locked(&events);
                if !store.activate_task_manager_provider_wait(&task.task_id, now_ms())? {
                    input.external_blockers.push(ClaimBlocker {
                        reason: ClaimBlockerReason::Definition,
                        blocking_ids: vec![task.project_id.clone()],
                        retry_at_ms: None,
                        detail: Some(
                            "Save `swarm routes get` output to a TOML file. Set the route `id` to a \
                             Task-capable native profile, or allow a Copilot route with `cloud:<id>` in the Project profiles. Use its `harness`, set an \
                             explicit `model` and an existing `account`, and omit `legacy_profile`. Give \
                             it the unique highest `priority`, or add it to the previous route's `fallback` \
                             for a provider replacement. Apply with `swarm routes edit <file> --expected-rev \
                             <rev>` and run `swarm routes qualify <id>`."
                                .into(),
                        ),
                    });
                }
            }
            Ok(routes) => {
                let mut route_errors = Vec::new();
                let mut capacity_fallback = None;
                for (revision, route) in routes {
                    match self.task_route_qualification(&route, true).await {
                        Ok(qualification) => {
                            let Some(binding) = qualification.accepted_route(revision) else {
                                route_errors.push(ClaimBlocker {
                                    reason: ClaimBlockerReason::RouteQualification,
                                    blocking_ids: vec![route.id.clone()],
                                    retry_at_ms: Some(now_ms().saturating_add(5_000)),
                                    detail: Some(
                                        "The qualified Task route has no complete accepted binding."
                                            .to_owned(),
                                    ),
                                });
                                continue;
                            };
                            if self
                                .inner
                                .store
                                .lock()
                                .await
                                .task_route_capacity_available(&binding)?
                            {
                                input.route_binding = Some(binding);
                                input.qualification_binding = Some(qualification);
                                break;
                            }
                            if capacity_fallback.is_none() {
                                capacity_fallback = Some((binding, qualification));
                            }
                        }
                        Err(error) => {
                            route_errors.push(self.task_claim_route_error(route.id, &error));
                        }
                    }
                }
                if input.route_binding.is_none()
                    && let Some((binding, qualification)) = capacity_fallback
                {
                    input.route_binding = Some(binding);
                    input.qualification_binding = Some(qualification);
                }
                if input.route_binding.is_none() {
                    input.external_blockers = route_errors;
                    let mut store = self.inner.store.lock().await;
                    let events = store.activate_task_provider_wait(&task.task_id, now_ms())?;
                    self.publish_locked(&events);
                }
            }
            Err(error) => input
                .external_blockers
                .push(self.task_claim_route_error(task.project_id.clone(), &error)),
        }
        Ok(input)
    }

    async fn ensure_disk_reserve_for_new_claim(&self, project_id: &str) -> Result<()> {
        match self.project_disk_reserve_blocker(project_id).await? {
            Some(detail) => Err(Error::new(ErrorCode::InsufficientDiskSpace, detail)),
            None => Ok(()),
        }
    }

    async fn project_disk_reserve_blocker(&self, project_id: &str) -> Result<Option<String>> {
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == project_id);
        self.disk_reserve_blocker(project.as_ref().map(|project| Path::new(&project.path)))
            .await
    }

    fn task_claim_route_error(&self, id: String, error: &Error) -> ClaimBlocker {
        let error = error.clone().sanitized(&self.secret_policy_snapshot());
        let detail = format!("{}: {}", error.code, error.message);
        ClaimBlocker {
            reason: ClaimBlockerReason::RouteQualification,
            blocking_ids: vec![id],
            retry_at_ms: Some(now_ms().saturating_add(5_000)),
            detail: Some(eliot_core::api::truncate_bytes(&detail, 512).0.to_owned()),
        }
    }

    /// Enforce the adapter's Task-only shell prerequisites against the resolved
    /// profile snapshot, mirroring the start-time refusal before a Task is
    /// admitted: Task operations run through the native shell, so an explicit
    /// `pass_agent_identity_to_shell = false` cannot serve Tasks on adapters
    /// that require shell identity, and only declared Task-qualified
    /// `permissions` values qualify where the adapter scopes them. A profile
    /// the snapshot cannot resolve is left to the route doctor.
    fn task_shell_prerequisite(
        capabilities: &eliot_core::api::HarnessCapabilities,
        snapshot: &Value,
    ) -> Result<()> {
        if capabilities.task_route_requires_shell_identity
            && snapshot
                .get("pass_agent_identity_to_shell")
                .and_then(Value::as_bool)
                == Some(false)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task routes require Attempt-scoped Swarm CLI access in the native shell",
            ));
        }
        if let Some(allowed) = capabilities.task_route_qualified_permissions
            && snapshot
                .get("permissions")
                .and_then(Value::as_str)
                .is_none_or(|value| !allowed.contains(&value))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Task routes are qualified only for {} profiles",
                    allowed.join(", ")
                ),
            ));
        }
        Ok(())
    }

    async fn task_start_qualification(
        &self,
        route: &RouteDefinition,
        intent: &TaskRuntimeIntent,
    ) -> Result<(RouteQualificationBinding, Option<Value>)> {
        let retained = intent
            .retained_resume
            .then_some(&intent.attempt.route_binding);
        let profile = match retained {
            Some(binding) => self.inner.store.lock().await.task_resume_profile(binding)?,
            None => None,
        };
        let (binding, status) = self
            .inspect_task_route(route, retained, profile.clone())
            .await?;
        if status != RouteQualificationStatus::Qualified {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task route qualification is no longer current",
            ));
        }
        Ok((binding, profile))
    }

    pub(in crate::router) async fn task_route_qualification(
        &self,
        route: &RouteDefinition,
        requalify_stale: bool,
    ) -> Result<RouteQualificationBinding> {
        let (binding, status) = self.inspect_task_route(route, None, None).await?;
        if status == RouteQualificationStatus::Stale && requalify_stale {
            let request = RouteQualifyRequest {
                id: operation_id(),
                route_id: route.id.clone(),
            };
            // The claim transaction owns Task blocker notices, including refusals
            // that were already recorded by the route doctor.
            return Ok(self.requalify_route(&request, None, false).await?.binding);
        }
        Ok(binding)
    }

    /// Reinspect file and profile identity through the selected route doctor.
    /// Store rechecks the same binding again inside the admission transaction.
    /// Adapters with Task shell prerequisites enforce them up front; ordinary
    /// chat never flows through this Task-only path, and no permission
    /// broadening is suggested here.
    async fn inspect_task_route(
        &self,
        route: &RouteDefinition,
        retained: Option<&AcceptedRouteBinding>,
        profile: Option<Value>,
    ) -> Result<(RouteQualificationBinding, RouteQualificationStatus)> {
        let capabilities = eliot_core::api::HarnessCapabilities::of(&route.harness);
        let mut profile = profile;
        if capabilities.task_route_requires_shell_identity
            || capabilities.task_route_qualified_permissions.is_some()
        {
            profile = profile.or_else(|| {
                self.route_profile_snapshot(&route.harness, route.qualification_profile())
                    .ok()
            });
            if let Some(snapshot) = &profile {
                Self::task_shell_prerequisite(&capabilities, snapshot)?;
            }
        }
        let saved = {
            let store = self.inner.store.lock().await;
            match retained {
                Some(binding) => store.task_resume_qualification(binding)?,
                None => store.route_qualification(&route.id)?,
            }
        };
        let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let router = self.clone();
        let needs_owner = route.harness == cloud::HARNESS
            || crate::adhoc::uses_qualified_executable(&route.harness);
        let qualified = saved.as_ref().map(|record| record.binding.target.clone());
        let route = route.clone();
        let target = crate::adhoc::blocking_discovery(deadline, move || {
            router.route_qualification_target(&route, qualified.as_ref(), profile, deadline)
        })
        .await??;
        let binding = RouteQualificationBinding {
            target,
            version: saved
                .as_ref()
                .and_then(|record| record.binding.version.clone()),
            task_hook_config: saved
                .as_ref()
                .and_then(|record| record.binding.task_hook_config),
        };
        let status = if retained.is_some() {
            saved.map_or(RouteQualificationStatus::Stale, |record| {
                record.status_for(&binding)
            })
        } else {
            self.inner
                .store
                .lock()
                .await
                .check_route_qualification(&binding)?
        };
        if needs_owner
            && (status != RouteQualificationStatus::Qualified
                || binding
                    .target
                    .executable
                    .as_ref()
                    .is_none_or(|executable| executable.sha256.is_none()))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "the Task route requires an explicit Owner `swarm routes qualify`",
            ));
        }
        Ok((binding, status))
    }
}

fn emergency_task_stop(
    store: &eliot_store::Store,
    scope: &CommandScope,
) -> Result<Option<TaskRuntimeIntent>> {
    if store.is_write_faulted() {
        return Ok(None);
    }
    let Some(intent) = store.task_runtime_intent(scope)? else {
        return Ok(None);
    };
    if intent.intent_kind != TaskIntentKind::Stop
        || intent.recovery_start.is_some()
        || intent.process_identity.is_none()
    {
        return Ok(None);
    }
    // Cancellation and a retained Owner pause can stop the exact current
    // Runtime while their control records await durability.
    let (task, _) = store.task_definition(&scope.task)?;
    let (current, _) = store.task_execution_projection(&scope.task)?;
    let Some(attempt) = current else {
        return Ok(None);
    };
    let allowed = match task.status {
        TaskStatus::Cancelled => scope.validate_owner(&attempt).is_ok(),
        TaskStatus::Held if task.held_reason.as_deref() == Some("blocked:owner_stop") => {
            scope.validate_for(&attempt).is_ok()
                && store.retained_owner_pause_for_stop(scope, task.rev)?
        }
        _ => false,
    };
    Ok(allowed.then_some(intent))
}

fn operation_id() -> String {
    Ulid::generate().to_string()
}

fn transient_admission_change(error: &Error) -> bool {
    matches!(
        error.code,
        ErrorCode::Conflict
            | ErrorCode::StaleRevision
            | ErrorCode::StaleGeneration
            | ErrorCode::Busy
    )
}

fn task_provider_launch_failure(error: &Error) -> Option<ProviderRestrictionKind> {
    Some(match error.code {
        ErrorCode::AuthRequired
        | ErrorCode::AuthenticationFailed
        | ErrorCode::ProviderUnauthorized => ProviderRestrictionKind::Auth,
        ErrorCode::QuotaExhausted => ProviderRestrictionKind::Quota,
        ErrorCode::RateLimited => ProviderRestrictionKind::RateLimit,
        ErrorCode::ModelUnavailable | ErrorCode::NativeModelUnavailable => {
            ProviderRestrictionKind::ModelRemoved
        }
        ErrorCode::ModelNotFound if error.origin == Some(FailureOrigin::Provider) => {
            ProviderRestrictionKind::ModelRemoved
        }
        ErrorCode::ModelMismatch => ProviderRestrictionKind::ModelMismatch,
        _ if error.origin == Some(FailureOrigin::Provider) => {
            return ProviderRestrictionKind::inferred_outage(Some(error.code.as_str()));
        }
        _ => return None,
    })
}

fn task_event_key(event: &Event) -> Option<&str> {
    if !(event.kind.starts_with("task.")
        || event.kind.starts_with("attempt.")
        || event.kind.starts_with("custody."))
    {
        return None;
    }
    event
        .data
        .get("task_id")
        .or_else(|| event.data.pointer("/scope/task"))
        .or_else(|| event.data.pointer("/start/task"))
        .and_then(Value::as_str)
}

fn shared_task_wake(event: &Event) -> bool {
    event.kind.starts_with("provider.hold_")
        || event.kind.starts_with("capacity.")
        || terminal_task_event(event)
        || matches!(
            event.kind.as_str(),
            "task.route_qualified"
                | "task.launch_failed"
                | "task.remote_terminal"
                | "task.stop_confirmed"
                | "task.custody_reaped"
                | "claim.changed"
                | "command.applied"
                | "command.refused"
                | "command.failed"
        )
}

fn terminal_task_event(event: &Event) -> bool {
    matches!(
        event.kind.as_str(),
        "task.done" | "task.cancelled" | "task.step_merged" | "task.integration_cancel_applied"
    ) || (event.kind.starts_with("task.")
        && matches!(event.data["status"].as_str(), Some("done" | "cancelled")))
}

async fn next_task_wake(
    events: &mut broadcast::Receiver<Event>,
    cursor: &mut i64,
) -> Result<Option<Event>> {
    loop {
        match events.recv().await {
            Ok(event) => {
                // Publish order can differ from COMMIT order. Only a contiguous
                // prefix proves that no wake before it was missed.
                if event.seq == cursor.saturating_add(1) {
                    *cursor = event.seq;
                }
                if task_event_key(&event).is_some() || shared_task_wake(&event) {
                    return Ok(Some(event));
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => return Ok(None),
            Err(broadcast::error::RecvError::Closed) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Task controller event bus is closed",
                ));
            }
        }
    }
}

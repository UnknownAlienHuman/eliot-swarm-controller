//! The controller owns only transient wake and worker state. Each worker
//! reconciles one Task against committed facts before requesting a dispatch.
use super::*;
use std::{collections::HashMap, time::Duration};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};

const WAKE_RECOVERY_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Default)]
struct TaskQueue {
    ready: HashSet<String>,
    deferred: HashSet<String>,
    // A wake during reconciliation needs one more pass after it finishes.
    reconciling: HashMap<String, bool>,
    // Only a dispatch for this same Task can unblock its pending work.
    waiting: HashSet<String>,
}

#[derive(Default)]
struct Wakes {
    shared: bool,
    rebuild: bool,
    recovery: bool,
    children: HashSet<String>,
    check_intents: Vec<String>,
    check_results: Vec<String>,
}

impl TaskQueue {
    fn wake(&mut self, key: &str) {
        self.deferred.remove(key);
        self.ready.insert(key.to_owned());
    }

    async fn next_task_wake(
        &mut self,
        events: &mut broadcast::Receiver<Event>,
        cursor: &mut i64,
        wakes: &mut Wakes,
    ) -> Result<()> {
        use broadcast::error::{RecvError, TryRecvError};
        // Until a relevant wake arrives this branch can be cancelled. Only
        // advance the contiguous event prefix for unrelated traffic.
        let mut next = events.recv().await;
        let mut remaining = events.len();
        loop {
            match next {
                Ok(event) => {
                    if event.seq == cursor.saturating_add(1) {
                        *cursor = event.seq;
                    }
                    if let Some(key) = task_event_key(&event) {
                        self.wake(key);
                        if terminal_task_event(&event) || event.kind == "task.stop_confirmed" {
                            wakes.children.insert(key.to_owned());
                        }
                    }
                    wakes.shared |= shared_task_wake(&event);
                }
                Err(RecvError::Lagged(_)) => {
                    wakes.rebuild = true;
                    return Ok(());
                }
                Err(RecvError::Closed) => {
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    ));
                }
            }
            if !wakes.shared && self.ready.is_empty() {
                next = events.recv().await;
                remaining = events.len();
                continue;
            }
            // After a relevant wake, coalesce the buffered burst without
            // yielding or waiting for any future publisher.
            if remaining == 0 {
                return Ok(());
            }
            remaining -= 1;
            next = match events.try_recv() {
                Ok(event) => Ok(event),
                Err(TryRecvError::Empty) => return Ok(()),
                Err(TryRecvError::Lagged(n)) => Err(RecvError::Lagged(n)),
                Err(TryRecvError::Closed) => Err(RecvError::Closed),
            };
        }
    }
}

fn joined<T>(worker: std::result::Result<(Id, Result<T>), JoinError>) -> (Id, Result<T>) {
    match worker {
        Ok(outcome) => outcome,
        Err(error) => (
            error.id(),
            Err(Error::new(
                ErrorCode::WorkerTaskFailed,
                "Task controller worker did not complete",
            )),
        ),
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
        let mut configuration = self.launch_wake_receiver();
        let mut journal = self.inner.store.task_control_journal.progress.subscribe();
        let mut queue = TaskQueue::default();
        let mut recoveries = JoinSet::new();
        self.recover_task_starts(&mut queue, &mut recoveries, None)
            .await?;
        let mut cursor = None;
        let mut wakes = Wakes {
            rebuild: true,
            ..Wakes::default()
        };
        let mut recovery_at = Instant::now() + WAKE_RECOVERY_INTERVAL;
        let mut reconciles = JoinSet::new();
        let mut claims = HashMap::new();
        let mut workers = JoinSet::new();
        let mut dispatches: HashMap<Id, (String, TaskDispatch)> = HashMap::new();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let mut in_flight = HashMap::new();
            for (key, dispatch) in dispatches.values() {
                *in_flight.entry(key.clone()).or_default() |= dispatch.owns_runtime();
            }
            if wakes.recovery {
                self.recover_task_starts(&mut queue, &mut recoveries, Some(&in_flight))
                    .await?;
            }
            let (next, in_flight) = self
                .read_task_wakes(
                    &mut queue,
                    &mut cursor,
                    std::mem::take(&mut wakes),
                    in_flight,
                )
                .await?;
            if *shutdown.borrow() {
                return Ok(());
            }
            for key in queue.ready.drain() {
                if let Some(again) = queue.reconciling.get_mut(&key) {
                    *again = true;
                    continue;
                }
                if queue.deferred.contains(&key) {
                    continue;
                }
                // Control and custody can advance during checks or cleanup. No
                // admission while any dispatch for this Task is outstanding.
                let busy = in_flight.get(&key).copied();
                let router = self.clone();
                let bus = bus.clone();
                let task = key.clone();
                queue.reconciling.insert(key.clone(), false);
                let worker = reconciles
                    .spawn(async move { router.reconcile_task(&task, busy.is_none(), &bus).await });
                claims.insert(worker.id(), (key, busy));
            }

            let wake_at = next.map_or(recovery_at, |at| {
                let delay =
                    Duration::from_millis(at.saturating_sub(now_ms()).max(0).unsigned_abs());
                recovery_at.min(Instant::now() + delay.min(WAKE_RECOVERY_INTERVAL))
            });
            tokio::select! {
                () = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => return Ok(()),
                _ = sleep_until(wake_at) => {
                    if Instant::now() >= recovery_at {
                        wakes.recovery = true;
                        recovery_at = Instant::now() + WAKE_RECOVERY_INTERVAL;
                    }
                }
                wake = queue.next_task_wake(&mut events, cursor.as_mut().expect("initial rebuild"), &mut wakes) => wake?,
                change = configuration.changed() => {
                    change.map_err(|_| Error::new(ErrorCode::Unavailable, "Task configuration signal is closed"))?;
                    wakes.rebuild = true;
                }
                Ok(()) = journal.changed(), if !queue.deferred.is_empty() => {
                    queue.ready.extend(queue.deferred.drain());
                }
                Some(first) = recoveries.join_next(), if !recoveries.is_empty() => {
                    let mut completed = Some(first);
                    while let Some(result) = completed {
                        let (task, deferred) = result.map_err(|_| {
                            Error::new(ErrorCode::WorkerTaskFailed, "Task start recovery did not complete")
                        })??;
                        let again = queue.reconciling.remove(&task).expect("active recovery");
                        if deferred && !again {
                            queue.deferred.insert(task);
                        } else {
                            // The initial rebuild may have preceded the recovery's last write.
                            queue.wake(&task);
                        }
                        completed = recoveries.try_join_next();
                    }
                }
                Some(first) = reconciles.join_next_with_id(), if !reconciles.is_empty() => {
                    let mut completed = Some(first);
                    while let Some(worker) = completed {
                        let (id, result) = joined(worker);
                        let (key, busy) = claims.remove(&id).expect("registered reconciliation");
                        let again = queue.reconciling.remove(&key).expect("active reconciliation");
                        match result {
                            Ok(Some(dispatch)) if busy.is_none() || (dispatch.control() && busy == Some(false)) => {
                                let router = self.clone();
                                let workspaces = workspaces.clone();
                                let work = dispatch.clone();
                                let task = key.clone();
                                let stop = shutdown.clone();
                                let worker = workers.spawn(async move {
                                    router.run_task_dispatch(&task, work, &workspaces, stop).await
                                });
                                dispatches.insert(worker.id(), (key.clone(), dispatch));
                            }
                            Ok(_) if busy.is_some() => {
                                // Never issue a control based on a snapshot that
                                // overlapped an earlier Runtime operation.
                                if in_flight.contains_key(&key) {
                                    queue.waiting.insert(key.clone());
                                } else {
                                    queue.ready.insert(key.clone());
                                }
                            }
                            Ok(_) => {}
                            Err(error) => self.defer_task_reconcile(&key, &error, &mut queue.deferred).await?,
                        }
                        if again { queue.wake(&key); }
                        completed = reconciles.try_join_next_with_id();
                    }
                }
                Some(first) = workers.join_next_with_id(), if !workers.is_empty() => {
                    let mut completed = Some(first);
                    while let Some(worker) = completed {
                        let (id, result) = joined(worker);
                        let (task, dispatch) = dispatches.remove(&id).expect("registered dispatch");
                        if queue.waiting.remove(&task) || queue.reconciling.contains_key(&task) {
                            queue.ready.insert(task.clone());
                        }
                        match result {
                            Ok(progress) => match dispatch {
                                TaskDispatch::Analysis => wakes.check_intents.push(task),
                                TaskDispatch::Runtime(..) | TaskDispatch::CloudPoll(_) => wakes.check_results.push(task),
                                TaskDispatch::InfraProbe => {}
                                TaskDispatch::Cleanup(_) if !progress => { queue.deferred.insert(task); }
                                _ => { queue.ready.insert(task); }
                            },
                            Err(error) => {
                                if let TaskDispatch::Runtime(scope, _) = dispatch {
                                    if let Err(error) = self.defer_task_intent(
                                        &scope, TaskIntentWork::Readback, "task.dispatch_blocked", &error,
                                    ).await {
                                        self.defer_task_reconcile(&task, &error, &mut queue.deferred).await?;
                                    }
                                } else {
                                    self.defer_task_reconcile(&task, &error, &mut queue.deferred).await?;
                                }
                            }
                        }
                        completed = workers.try_join_next_with_id();
                    }
                }
            }
        }
    }

    async fn recover_task_starts(
        &self,
        queue: &mut TaskQueue,
        workers: &mut JoinSet<Result<(String, bool)>>,
        in_flight: Option<&HashMap<String, bool>>,
    ) -> Result<()> {
        // Read all starts from one snapshot before any adoption changes
        // custody. Keep operation order within each Task, never across Tasks.
        let readers = self.inner.projection_readers.clone();
        let boot = in_flight.is_none();
        let starts = tokio::task::spawn_blocking(move || {
            let candidates = readers.read(|store| {
                let mut candidates = Vec::new();
                for scope in store.task_runtime_recovery_intents()? {
                    if boot {
                        candidates.push((scope, None));
                    } else if let Some(intent) = store.task_runtime_intent(&scope)?
                        && matches!(
                            intent.attempt.status,
                            AttemptStatus::Running | AttemptStatus::Lost
                        )
                        && intent.dispatch_state == TaskDispatchState::Applied
                        && !intent.recovery_deferred
                        && intent.attempt.route_binding.harness != cloud::HARNESS
                        && let Some(identity) = intent.process_identity
                    {
                        candidates.push((scope, Some(identity)));
                    }
                }
                Ok(candidates)
            })?;
            // A disconnected reader can finish before the family exits. Probe
            // outside Store even if no later event wakes this Task. A missing
            // root only requests recovery, never proves family or source closure.
            let mut starts: HashMap<String, Vec<_>> = HashMap::new();
            for (scope, identity) in candidates {
                if let Some(identity) = &identity
                    && !matches!(crate::platform::exact_process_alive(identity), Ok(false))
                {
                    continue;
                }
                starts
                    .entry(scope.task.clone())
                    .or_default()
                    .push((scope, identity));
            }
            Ok::<_, Error>(starts)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Task recovery reader failed"))??;

        // Only wholly planned claims qualify. Rearm them before the first
        // deadline scan, independently of retained Runtime readback.
        if boot {
            self.inner
                .store
                .lock()
                .await
                .rearm_task_planned_claims_on_boot(now_ms())?;
        }

        for (task, scopes) in starts {
            // Use the normal per-Task exclusion for both ready keys and deadlines.
            if queue.reconciling.contains_key(&task)
                || in_flight.is_some_and(|busy| busy.contains_key(&task))
            {
                continue;
            }
            queue.reconciling.insert(task.clone(), false);
            let router = self.clone();
            workers.spawn(async move {
                let mut failures = HashSet::new();
                for (scope, exited) in scopes {
                    if let Err(error) = router
                        .recover_task_start(&scope, boot, exited.as_ref())
                        .await
                        && let Err(error) = router
                            .defer_task_intent(
                                &scope,
                                TaskIntentWork::RecoverStart,
                                "task.recovery_blocked",
                                &error,
                            )
                            .await
                    {
                        router
                            .defer_task_reconcile(&task, &error, &mut failures)
                            .await?;
                    }
                }
                Ok((task, !failures.is_empty()))
            });
        }
        Ok(())
    }

    async fn read_task_wakes(
        &self,
        queue: &mut TaskQueue,
        cursor: &mut Option<i64>,
        mut wakes: Wakes,
        in_flight: HashMap<String, bool>,
    ) -> Result<(Option<i64>, HashMap<String, bool>)> {
        if wakes.recovery {
            // A missing final broadcast has no later event to reveal the gap.
            let store = self.inner.store.lock().await;
            wakes.rebuild |= !queue.deferred.is_empty()
                || store.next_task_control(0)?.is_some()
                || Some(store.high_water()?) != *cursor;
        }
        if wakes.rebuild {
            let store = self.inner.store.lock().await;
            let (store, _) = self.flush_task_controls(store).await;
            store.ensure_committed_reads()?;
            if cursor.is_some() {
                queue.deferred.clear();
            }
        }
        // Pin high-water and all rebuild keys in one committed snapshot after
        // the journal barrier. Never carry the writer guard across this read.
        let readers = self.inner.projection_readers.clone();
        let mut excluded = queue.deferred.clone();
        excluded.extend(queue.reconciling.keys().cloned());
        excluded.extend(queue.ready.iter().cloned());
        let (high, keys, parents, next, in_flight) = tokio::task::spawn_blocking(move || {
            readers.read(|store| {
                let now = now_ms();
                let high = wakes.rebuild.then(|| store.high_water()).transpose()?;
                let mut keys = Vec::new();
                if wakes.rebuild || wakes.shared {
                    keys = store.task_controller_keys(now, !wakes.rebuild)?;
                    keys.extend(store.task_aggregate_work_keys()?);
                }
                if wakes.rebuild {
                    keys.extend(store.task_result_work_keys(now)?);
                }
                if wakes.rebuild || wakes.recovery {
                    keys.extend(store.due_remote_task_keys(now)?);
                    keys.extend(store.task_replacement_disk_wait_keys()?);
                }
                // A failed follow-up read is not a failed Runtime operation.
                for task in wakes.check_intents {
                    if store.next_task_runtime_intent(&task, now)?.is_some() {
                        keys.push(task);
                    }
                }
                for task in wakes.check_results {
                    if store.has_task_result_work(&task, now)? {
                        keys.push(task);
                    }
                }
                let mut parents = Vec::new();
                for child in wakes.children {
                    if let Some(parent) = store.task_aggregate_parent_for_child(&child)? {
                        parents.push(parent);
                    }
                }
                let (due, next) = store.task_controller_deadlines(now, &in_flight, &excluded)?;
                keys.extend(due);
                Ok((high, keys, parents, next, in_flight))
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Task wake reader failed"))??;
        if let Some(high) = high {
            if cursor.is_none() {
                self.note_worker_task_running(Self::TASK_CONTROLLER);
            }
            *cursor = Some(high);
        }
        queue.ready.extend(keys);
        for parent in parents {
            queue.wake(&parent);
        }
        Ok((next, in_flight))
    }

    async fn run_task_dispatch(
        &self,
        task: &str,
        work: TaskDispatch,
        workspaces: &WorkspaceManager,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        match work {
            TaskDispatch::Runtime(scope, _) => self
                .dispatch_task_intent(&scope, shutdown)
                .await
                .map(|_| true),
            TaskDispatch::CloudPoll(scope) => self
                .poll_cloud_runtime(&scope, shutdown)
                .await
                .map(|_| true),
            TaskDispatch::Result => self.drive_task_result(task, shutdown).await.map(|_| true),
            TaskDispatch::Analysis => self.claim_task_analyst(task, shutdown).await.map(|_| true),
            TaskDispatch::Cleanup(scope) => {
                workspaces.cleanup_task_workspace(&scope, shutdown).await
            }
            TaskDispatch::InfraProbe => workspaces
                .probe_task_infra(task, shutdown)
                .await
                .map(|_| false),
            TaskDispatch::Steer(steer) => {
                let blocker = self.task_steer_disk_blocker(&steer).await?;
                self.inner
                    .plugin_host
                    .dispatch_task_detector_steer(&steer, blocker)
                    .await
                    .map(|_| true)
            }
        }
    }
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

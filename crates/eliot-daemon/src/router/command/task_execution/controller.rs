//! The controller owns only transient wake and worker state. Store rechecks
//! each Task, Agent command and managed workspace against committed facts.
use super::*;
use crate::router::cleanup::WorktreeWait;
use std::{
    collections::{BTreeSet, HashMap},
    path::PathBuf,
    time::Duration,
};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};

type Recovery = (CommandScope, Option<eliot_core::ProcessIdentity>);

const COMMAND_PAGE: usize = 64;
const WORKTREE_READERS: usize = 4;
/// In-memory retry of an unchanged cleanup wait without an Owner action.
/// Matches the 30 s clock the Store writes on the first occurrence.
const CLEANUP_UNCHANGED_RETRY_MS: i64 = 30_000;

struct SuppressedDispatch {
    through: i64,
    failure: Option<String>,
    /// Next in-memory retry of a cleanup row that owns no Owner wait.
    /// The Store no longer advances such rows, so the dispatcher keeps
    /// their 30 s clock here instead of in the row.
    retry_ms: Option<i64>,
}

#[derive(Default)]
struct TaskQueue {
    // A rebuild covers earlier dependency events, never exact Task or parent wakes.
    shared_through: i64,
    publication_at: Option<i64>,
    ready: HashSet<String>,
    deferred: HashSet<String>,
    // Exact wakes always need another pass. Journal progress matters only
    // if the worker parks after the controller already drained that wake.
    reconciling: HashMap<String, (bool, watch::Receiver<()>)>,
    // Only a dispatch for this same Task can unblock its pending work.
    waiting: HashSet<String>,
    // Each no-op is fenced at its own post-dispatch Store snapshot.
    suppressed: HashMap<String, HashMap<DispatchKey, SuppressedDispatch>>,
    changed_waits: HashSet<String>,
    // Disposable wake times only. Store still owns every pending operation.
    timers: BTreeSet<(i64, String)>,
    armed: HashMap<String, i64>,
    exits: HashMap<String, Vec<Recovery>>,
    commands: BTreeSet<String>,
    worktrees: HashSet<String>,
    #[cfg(any(windows, target_os = "linux"))]
    watched: HashMap<PathBuf, notify::RecommendedWatcher>,
    watch_retry: Option<i64>,
}

#[derive(Default)]
struct Wakes {
    dependencies: DependencyWakes,
    assignments: HashSet<String>,
    disk_reclaimed: bool,
    refresh: HashSet<String>,
    rebuild: bool,
    commands: CommandWakes,
    inventory: bool,
    worktrees: HashSet<String>,
    children: HashSet<String>,
    #[cfg(windows)]
    instances: HashSet<String>,
    check_intents: Vec<String>,
    check_results: Vec<String>,
}

#[derive(Default)]
struct DependencyWakes {
    accounts: HashSet<String>,
    holds: HashSet<String>,
    completed: HashSet<String>,
    disk_reclaimed: bool,
}

#[derive(Default)]
struct CommandWakes {
    rebuild: bool,
    ids: HashSet<String>,
    scopes: HashSet<(String, i64)>,
}

impl CommandWakes {
    fn pending(&self) -> bool {
        self.rebuild || !self.ids.is_empty() || !self.scopes.is_empty()
    }

    // The Bus outlives the controller. Capture just the buffered burst and
    // resubscribe before taking the snapshot that covers a missed prefix.
    async fn drains(rx: &mut broadcast::Receiver<(String, i64)>) -> Self {
        let mut wakes = Self::default();
        if let Ok(first) = rx.recv().await {
            wakes.scopes.insert(first);
            for _ in 0..rx.len() {
                match rx.try_recv() {
                    Ok(scope) => {
                        wakes.scopes.insert(scope);
                    }
                    Err(broadcast::error::TryRecvError::Empty) => break,
                    Err(_) => {
                        wakes.rebuild = true;
                        break;
                    }
                }
            }
        } else {
            wakes.rebuild = true;
        }
        if wakes.rebuild {
            *rx = rx.resubscribe();
        }
        wakes
    }
}

/// Serialize Git cleanup per common directory and checkout readback per
/// Agent. A failed slot never holds up unrelated resources.
const RESOURCE_WORKTREE_PREFIX: &str = "worktree:";
const RESOURCE_GIT_PREFIX: &str = "git:";
#[cfg(windows)]
const RESOURCE_INSTANCE_PREFIX: &str = "task-instance:";
const RESOURCE_DISCOVERY_PAGE: i64 = 64;
const RESOURCE_SCOPED_RETRY: Duration = Duration::from_secs(30);

struct ResourceWakes {
    next: Option<i64>,
    git: Vec<String>,
}

impl TaskQueue {
    // Observe directory entries even for stopped Agents. Hints only select
    // keys. The ordinary command still proves absence and checks generation.
    fn bind_worktrees(
        &mut self,
        bindings: Vec<(String, String)>,
        paths: &broadcast::Sender<Option<PathBuf>>,
        rebuild: bool,
    ) {
        #[cfg(any(windows, target_os = "linux"))]
        {
            let mut parents = HashMap::<_, Vec<_>>::new();
            for (agent, path) in &bindings {
                if let Some(parent) = Path::new(path).parent() {
                    parents.entry(parent).or_default().push(agent.clone());
                }
            }
            self.watched
                .retain(|path, _| parents.contains_key(path.as_path()));
            self.watch_retry = None;
            for (parent, agents) in parents {
                if self.watched.contains_key(parent) {
                    continue;
                }
                let tx = paths.clone();
                let root = parent.to_owned();
                let watcher = crate::fs_invalidation::watch_events(
                    move |event| {
                        let Some(event) = event.filter(|e| !e.paths.is_empty()) else {
                            let _ = tx.send(None);
                            return;
                        };
                        for path in event.paths {
                            let leaf = path.file_name().filter(|_| path != root);
                            let _ = tx.send(leaf.map(|name| root.join(name)));
                        }
                    },
                    vec![(parent.to_owned(), notify::RecursiveMode::NonRecursive)],
                );
                match watcher {
                    Ok(watcher) => {
                        self.watched.insert(parent.to_owned(), watcher);
                    }
                    Err(_) => self.watch_retry = Some(now_ms().saturating_add(60_000)),
                }
                // Failed registrations alone retain a retry deadline.
                self.worktrees.extend(agents);
            }
        }
        if rebuild {
            self.worktrees
                .extend(bindings.into_iter().map(|(agent, _)| agent));
        }
    }

    fn task_event(&mut self, task: &str, seq: i64) {
        if let Some(rows) = self.suppressed.get_mut(task) {
            let before = rows.len();
            rows.retain(|_, row| row.through >= seq);
            if rows.len() != before {
                self.changed_waits.insert(task.to_owned());
            }
            if rows.is_empty() {
                self.suppressed.remove(task);
            }
        }
        self.wake(task);
    }

    fn disarm(&mut self, key: &str) {
        if let Some(at) = self.armed.remove(key) {
            self.timers.remove(&(at, key.to_owned()));
        }
    }

    fn wake(&mut self, key: &str) {
        self.deferred.remove(key);
        self.ready.insert(key.to_owned());
    }

    fn finish_pass(&mut self, key: &str, (again, journal): (bool, watch::Receiver<()>)) {
        if again || (self.deferred.contains(key) && matches!(journal.has_changed(), Ok(true))) {
            self.wake(key);
        }
    }

    fn arm_publication(&mut self, at: i64) {
        self.publication_at = Some(self.publication_at.map_or(at, |old| old.min(at)));
    }

    async fn next_task_wake(
        &mut self,
        events: &mut broadcast::Receiver<Event>,
        wakes: &mut Wakes,
    ) -> Result<()> {
        use broadcast::error::{RecvError, TryRecvError};
        let mut next = events.recv().await;
        let mut remaining = events.len();
        loop {
            match next {
                Ok(event) => {
                    let task = task_event_key(&event);
                    if let Some(key) = task {
                        self.task_event(key, event.seq);
                        if matches!(
                            event.kind.as_str(),
                            "task.edited"
                                | "task.plan_settled"
                                | "task.gate_approved"
                                | "task.integration_edit_applied"
                        ) {
                            wakes.children.insert(key.to_owned());
                        }
                        if terminal_task_event(&event) || event.kind == "task.stop_confirmed" {
                            wakes.children.insert(key.to_owned());
                            #[cfg(windows)]
                            wakes.instances.insert(key.to_owned());
                        }
                    }
                    if event.seq <= 0 || event.seq > self.shared_through {
                        match event.kind.as_str() {
                            "project.transferred" => {
                                if let Some(project) = event.data["project"].as_str() {
                                    wakes.assignments.insert(project.to_owned());
                                }
                            }
                            "capacity.released" => {
                                if let Some(id) = event.data["account_id"].as_str() {
                                    wakes.dependencies.accounts.insert(id.to_owned());
                                }
                            }
                            kind if kind.starts_with("provider.hold_") => {
                                if let Some(scope) = event.data["scope"].as_str() {
                                    wakes.dependencies.holds.insert(scope.to_owned());
                                }
                            }
                            _ if event.kind == "task.done"
                                || event.kind == "task.step_merged"
                                || event.kind.starts_with("task.")
                                    && event.data["status"] == "done" =>
                            {
                                if let Some(id) = task {
                                    wakes.dependencies.completed.insert(id.to_owned());
                                }
                            }
                            _ => {}
                        }
                    }
                    let family = event.kind.split('.').next().unwrap_or_default();
                    let workspace = matches!(family, "workspace" | "git" | "agent" | "capacity");
                    let command_id = event.data["command_id"]
                        .as_str()
                        .filter(|id| !id.is_empty());
                    if let Some(id) = command_id {
                        wakes.commands.ids.insert(id.to_owned());
                    }
                    if workspace
                        || matches!(
                            family,
                            "command" | "process" | "source" | "turn" | "session" | "custody"
                        )
                    {
                        if let Some(scope) = event.agent.clone().zip(event.generation) {
                            wakes.commands.scopes.insert(scope);
                        } else if command_id.is_none() {
                            // Task-native events and account-only releases have
                            // no Agent subject by design. Otherwise a missing
                            // key leaves a gap in command evidence coverage.
                            let other_owner = event.agent.is_none()
                                && (event.data["task_id"].is_string()
                                    || task.is_some()
                                    || event.kind == "capacity.released"
                                        && event.data["account_id"].is_string());
                            wakes.commands.rebuild |= !other_owner;
                        }
                    }
                    wakes.inventory |= family == "workspace";
                    // A refused removal restores Ready. Its own receipt isn't
                    // a change to the checkout and mustn't submit it again.
                    // A worktree_parent or writer_custody receipt arms its
                    // own Agent's wait instead.
                    let restored = family == "workspace"
                        && event.data["outcome"]["stage"] == "removal"
                        && event.data["outcome"]["result"]["state"] == "failed"
                        && !matches!(
                            event.data["outcome"]["result"]["where"].as_str(),
                            Some(
                                "daemon.workspace.remove.worktree_parent"
                                    | "daemon.workspace.remove.writer_custody"
                            )
                        );
                    // The last owned process exits and the source closes: the
                    // changed facts an unsettled-writer wait needs. Neither
                    // is a checkout change, so they need an explicit
                    // worktree wake.
                    if matches!(event.kind.as_str(), "process.exited" | "source.closed")
                        && let Some(agent) = event.agent.clone()
                    {
                        wakes.worktrees.insert(agent);
                    }
                    if workspace
                        && !restored
                        && let Some(agent) = event.agent
                    {
                        wakes.worktrees.insert(agent);
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    wakes.rebuild = true;
                    wakes.commands.rebuild = true;
                    return Ok(());
                }
                Err(RecvError::Closed) => {
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    ));
                }
            }
            if !wakes.dependencies.pending()
                && !wakes.disk_reclaimed
                && wakes.assignments.is_empty()
                && !wakes.inventory
                && !wakes.commands.pending()
                && self.ready.is_empty()
                && wakes.worktrees.is_empty()
            {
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
        admissions: tokio::sync::mpsc::Sender<Vec<String>>,
    ) -> Result<()> {
        let mut events = bus.subscribe();
        let mut drains = bus.reader_drained.subscribe();
        // Publish before even the first Task recovery read. A failed snapshot
        // releases the permit for supervision to retry. Full or closed means
        // the one boot inventory was already handed off or is no longer needed.
        if let Ok(permit) = admissions.try_reserve() {
            permit.send(
                self.read_snapshot(eliot_store::Store::boot_admission_keys)
                    .await?,
            );
        }
        let progress_tx = &self.inner.store.task_control_journal.progress;
        let mut journal = progress_tx.subscribe();
        let mut publication = self.inner.publication_deadline.subscribe();
        let mut queue = TaskQueue {
            publication_at: *publication.borrow_and_update(),
            ..TaskQueue::default()
        };
        let mut recoveries = JoinSet::new();
        let (paths, mut changed) = broadcast::channel::<Option<PathBuf>>(256);
        self.recover_task_starts(&mut queue, &mut recoveries)
            .await?;
        let mut initial = true;
        let mut wakes = Wakes {
            rebuild: true,
            ..Wakes::default()
        };
        let mut reconciles = JoinSet::new();
        let mut dependency_read = JoinSet::new();
        let mut dependencies = DependencyWakes::default();
        let mut claims = HashMap::new();
        let mut workers = JoinSet::new();
        let mut resources = JoinSet::<(String, Result<WorktreeWait>)>::new();
        let mut resource_running: HashSet<String> = HashSet::new();
        let mut resource_retry: HashMap<String, Instant> = HashMap::new();
        #[cfg(windows)]
        let mut instance_pending = HashSet::new();
        let mut progress = self.progress_receiver();
        let mut dispatches: HashMap<Id, (String, TaskDispatch, watch::Receiver<()>)> =
            HashMap::new();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let mut in_flight = HashMap::new();
            for (key, dispatch, _) in dispatches.values() {
                *in_flight.entry(key.clone()).or_default() |= dispatch.owns_runtime();
            }
            resource_retry.retain(|_, at| *at > Instant::now());
            let mut resource_excluded = resource_running.clone();
            resource_excluded.extend(resource_retry.keys().cloned());
            wakes.inventory |= queue.watch_retry.is_some_and(|at| at <= now_ms());
            #[cfg(windows)]
            {
                if wakes.rebuild {
                    let recovered = self
                        .read_snapshot(|store| store.retired_task_instances(None))
                        .await?;
                    instance_pending.extend(recovered.into_iter().map(|(scope, _)| scope.task));
                }
                instance_pending.extend(std::mem::take(&mut wakes.instances));
                for task in std::mem::take(&mut instance_pending) {
                    let slot = format!("{RESOURCE_INSTANCE_PREFIX}{task}");
                    if !resource_running.insert(slot.clone()) {
                        instance_pending.insert(task);
                        continue;
                    }
                    let router = self.clone();
                    resources.spawn(async move {
                        let outcome = router
                            .inner
                            .plugin_host
                            .reconcile_task_instances(task)
                            .await
                            .map(|()| WorktreeWait::Event);
                        (slot, outcome)
                    });
                }
            }
            if !wakes.rebuild {
                dependencies.extend(
                    std::mem::take(&mut wakes.dependencies),
                    wakes.disk_reclaimed,
                );
            }
            let mut commands = std::mem::take(&mut wakes.commands);
            commands.rebuild |= initial;
            let (next, in_flight) = self
                .read_task_wakes(&mut queue, std::mem::take(&mut wakes), in_flight, &paths)
                .await?;
            if *shutdown.borrow() {
                return Ok(());
            }
            for key in std::mem::take(&mut queue.ready) {
                queue.disarm(&key);
                if let Some((again, _)) = queue.reconciling.get_mut(&key) {
                    *again = true;
                    continue;
                }
                if queue.exits.contains_key(&key) {
                    if in_flight.contains_key(&key) {
                        queue.waiting.insert(key);
                    } else {
                        let starts = queue.exits.remove(&key).expect("pending exit");
                        self.spawn_task_recovery(&mut queue, &mut recoveries, key, starts);
                    }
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
                // A due in-memory retry rejoins selection but stays in the
                // map: the same map is the source of the dispatch wait text,
                // so removing the row would rewrite that text on every retry.
                // The Store deadline below still covers the due row with its
                // in-flight exclusion and deferred clamp, and
                // finish_task_dispatch arms the next retry.
                let now = now_ms();
                let skipped = queue
                    .suppressed
                    .get(&key)
                    .map(|rows| {
                        rows.iter()
                            .filter(|(_, row)| row.retry_ms.is_none_or(|at| at > now))
                            .map(|(key, _)| key.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                queue
                    .reconciling
                    .insert(key.clone(), (false, progress_tx.subscribe()));
                let worker = reconciles.spawn(async move {
                    router
                        .reconcile_task(&task, busy.is_none(), skipped, &bus)
                        .await
                });
                claims.insert(worker.id(), (key, busy));
            }

            // Start ready Tasks before Agent discovery or writer admission.
            self.read_command_wakes(&mut queue, commands).await?;
            if initial {
                self.note_worker_task_running(Self::TASK_CONTROLLER);
                initial = false;
            }

            // A wake during observation stays queued for a fresh read.
            let active = resource_running
                .iter()
                .filter(|slot| slot.starts_with(RESOURCE_WORKTREE_PREFIX))
                .count();
            for agent in queue
                .worktrees
                .extract_if(|key| {
                    !resource_excluded.contains(&format!("{RESOURCE_WORKTREE_PREFIX}{key}"))
                })
                .take(WORKTREE_READERS - active)
            {
                let slot = format!("{RESOURCE_WORKTREE_PREFIX}{agent}");
                resource_running.insert(slot.clone());
                let router = self.clone();
                resources.spawn(async move {
                    let outcome = router.reconcile_worktree(&agent).await;
                    (slot, outcome)
                });
            }
            // Start keyed reconciliation before independent resource discovery.
            let resource_wakes = self.read_resource_wakes(&resource_excluded).await?;
            let retry_next = resource_retry
                .values()
                .map(|at| at.saturating_duration_since(Instant::now()))
                .map(|left| {
                    now_ms().saturating_add(i64::try_from(left.as_millis()).unwrap_or(i64::MAX))
                })
                .min();
            // A repository wake cannot disarm a Task's own stop or result.
            if queue.publication_at.is_some_and(|at| at <= now_ms()) {
                self.inner.publication_wake.notify_one();
                queue.publication_at = None;
            }
            let next = next
                .into_iter()
                .chain(queue.publication_at)
                .chain(resource_wakes.next)
                .chain(retry_next)
                .chain(queue.watch_retry)
                .min();
            let deadline = async {
                if let Some(at) = next {
                    let delay =
                        Duration::from_millis(at.saturating_sub(now_ms()).max(0).unsigned_abs());
                    sleep_until(Instant::now() + delay).await;
                }
            };
            if dependency_read.is_empty() && dependencies.pending() {
                let router = self.clone();
                let deps = std::mem::take(&mut dependencies);
                dependency_read.spawn(async move {
                    router
                        .read_snapshot(move |store| {
                            store.task_dependency_keys(
                                &deps.accounts,
                                &deps.holds,
                                &deps.completed,
                                deps.disk_reclaimed,
                            )
                        })
                        .await
                });
            }
            // Don't spend a buffered ACK on a future deferral. Workers
            // already in flight keep their own cursor until finish_pass.
            if queue.deferred.is_empty() {
                journal.borrow_and_update();
            }
            tokio::select! {
                Some(result) = dependency_read.join_next(), if !dependency_read.is_empty() => {
                    let keys = result.map_err(|_| {
                        Error::new(ErrorCode::WorkerTaskFailed, "Task dependency read did not complete")
                    })??;
                    for key in keys {
                        queue.wake(&key);
                    }
                }
                () = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => return Ok(()),
                () = deadline, if next.is_some() => {
                    for common in &resource_wakes.git {
                        let slot = format!("{RESOURCE_GIT_PREFIX}{common}");
                        if !resource_running.insert(slot.clone()) {
                            continue;
                        }
                        let router = self.clone();
                        let common = common.clone();
                        resources.spawn(async move {
                            let outcome = router
                                .reconcile_git_repository(&common)
                                .await
                                .map(|()| WorktreeWait::Event);
                            (slot, outcome)
                        });
                    }
                }
                Ok(()) = progress.changed() => {}
                Ok(()) = publication.changed() => {
                    if let Some(at) = *publication.borrow_and_update() {
                        queue.arm_publication(at);
                    }
                }
                () = tokio::task::yield_now(), if !queue.commands.is_empty() => {}
                batch = CommandWakes::drains(&mut drains) => wakes.commands = batch,
                hint = changed.recv() => match hint {
                    Ok(Some(path)) => {
                        if let Some(workspace) = self.read_snapshot(move |s| s.get_workspace_by_path(&path.to_string_lossy())).await? {
                            queue.worktrees.insert(workspace.agent);
                        }
                    }
                    _ => {
                        #[cfg(any(windows, target_os = "linux"))]
                        queue.watched.clear();
                        wakes.inventory = true;
                    }
                },
                Some(result) = resources.join_next(), if !resources.is_empty() => {
                    let (slot, outcome) = result.map_err(|_| Error::new(ErrorCode::WorkerTaskFailed, "Resource reconciliation worker failed"))?;
                    resource_running.remove(&slot);
                    match outcome {
                        Err(error) => {
                            // A scoped readback or ledger failure stays with its
                            // slot and retries there. Only a faulted Store writer
                            // fails the controller closed like every other path.
                            if self.inner.store.admission().await.is_write_faulted() {
                                return Err(error);
                            }
                            let instance = {
                                #[cfg(windows)]
                                { slot.starts_with(RESOURCE_INSTANCE_PREFIX) }
                                #[cfg(not(windows))]
                                { false }
                            };
                            if !instance {
                                resource_retry.insert(slot.clone(), Instant::now() + RESOURCE_SCOPED_RETRY);
                            }
                            if let Some(agent) = slot.strip_prefix(RESOURCE_WORKTREE_PREFIX) {
                                queue.worktrees.insert(agent.to_owned());
                            }
                            let mut diagnostic = error;
                            *diagnostic.message =
                                format!("Resource {slot}: {}", diagnostic.message);
                            crate::logging::record(
                                &self.secret_policy_snapshot(),
                                "resource.reconcile_failed",
                                &[],
                                Some(&diagnostic),
                            );
                        }
                        Ok(WorktreeWait::Event) => {
                            resource_retry.remove(&slot);
                        }
                        Ok(WorktreeWait::At(instant)) => {
                            resource_retry.remove(&slot);
                            // This Agent's slot waits on the existing per-slot
                            // map until that instant, then re-reads once.
                            let wait = instant.saturating_sub(now_ms()).max(0) as u64;
                            if wait > 0 {
                                resource_retry.insert(
                                    slot.clone(),
                                    Instant::now() + Duration::from_millis(wait),
                                );
                            }
                            if let Some(agent) = slot.strip_prefix(RESOURCE_WORKTREE_PREFIX) {
                                queue.worktrees.insert(agent.to_owned());
                            }
                        }
                        Ok(WorktreeWait::Parent(parent)) => {
                            resource_retry.remove(&slot);
                            // Nobody can watch an unreadable parent, so drop
                            // that failed registration and re-arm the watch
                            // registration path instead of resubmitting.
                            #[cfg(any(windows, target_os = "linux"))]
                            {
                                queue.watched.remove(&parent);
                                queue.watch_retry.get_or_insert(now_ms().saturating_add(60_000));
                            }
                            #[cfg(not(any(windows, target_os = "linux")))]
                            let _ = parent;
                        }
                    }
                }
                (scope, identity) = self.inner.plugin_host.next_task_exit() => {
                    queue.wake(&scope.task);
                    queue.exits.entry(scope.task.clone()).or_default().push((scope, Some(identity)));
                }
                wake = queue.next_task_wake(&mut events, &mut wakes) => wake?,
                change = self.next_task_policy_change() => {
                    wakes.rebuild |= change.rebuild;
                    wakes.disk_reclaimed |= change.disk_reclaimed;
                    wakes.assignments.extend(change.assignments);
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
                        if deferred {
                            queue.deferred.insert(task.clone());
                        } else {
                            // The initial rebuild may have preceded the recovery's last write.
                            queue.wake(&task);
                        }
                        let pass = queue.reconciling.remove(&task).expect("active recovery");
                        queue.finish_pass(&task, pass);
                        completed = recoveries.try_join_next();
                    }
                }
                Some(first) = reconciles.join_next_with_id(), if !reconciles.is_empty() => {
                    let mut completed = Some(first);
                    while let Some(worker) = completed {
                        let (id, result) = joined(worker);
                        let (key, busy) = claims.remove(&id).expect("registered reconciliation");
                        wakes.refresh.insert(key.clone());
                        let pass = queue.reconciling.remove(&key).expect("active reconciliation");
                        match result {
                            Ok(Some(dispatch)) if busy.is_none() || (dispatch.control() && busy == Some(false)) => {
                                let router = self.clone();
                                let workspaces = workspaces.clone();
                                let work = dispatch.clone();
                                let task = key.clone();
                                let stop = shutdown.clone();
                                let observed = progress_tx.subscribe();
                                let worker = workers.spawn(async move {
                                    router.run_task_dispatch(&task, work, &workspaces, stop).await
                                });
                                dispatches.insert(worker.id(), (key.clone(), dispatch, observed));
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
                            // Still eligible is not a wake. A concurrent change
                            // survives in pass; otherwise wait for its source.
                            Err(error) => self.defer_task_reconcile(&key, &error, &mut queue.deferred).await?,
                        }
                        queue.finish_pass(&key, pass);
                        completed = reconciles.try_join_next_with_id();
                    }
                }
                Some(first) = workers.join_next_with_id(), if !workers.is_empty() => {
                    let mut completed = Some(first);
                    while let Some(worker) = completed {
                        let (id, result) = joined(worker);
                        let (task, dispatch, observed) = dispatches.remove(&id).expect("registered dispatch");
                        wakes.refresh.insert(task.clone());
                        let again = queue.waiting.remove(&task) || queue.reconciling.contains_key(&task);
                        self.finish_task_dispatch(&mut queue, &mut wakes, task.clone(), dispatch, result).await?;
                        queue.finish_pass(&task, (again, observed));
                        completed = workers.try_join_next_with_id();
                    }
                }
            }
        }
    }

    async fn finish_task_dispatch(
        &self,
        queue: &mut TaskQueue,
        wakes: &mut Wakes,
        task: String,
        dispatch: TaskDispatch,
        result: Result<bool>,
    ) -> Result<()> {
        // A journal barrier or a lost analyst claim is not a no-op.
        // Suppressing the unchanged row would mask the wake that unblocks it.
        if let Err(error) = &result
            && (error.failure_where.as_deref() == Some(eliot_store::Store::TASK_CONTROL_PENDING)
                || matches!(dispatch, TaskDispatch::Analysis(_))
                    && transient_admission_change(error))
        {
            return self
                .defer_task_reconcile(&task, error, &mut queue.deferred)
                .await;
        }
        let failure = result.as_ref().err().map(|error| {
            let policy = self.secret_policy_snapshot();
            let (kind, id) = dispatch.key();
            crate::logging::record(
                &policy,
                "task.dispatch_blocked",
                &[("task_id", &task), ("kind", kind), ("operation", &id)],
                Some(error),
            );
            format!(
                "{}: {}",
                error.code,
                policy.redact_bounded(&error.message, 1024)
            )
        });
        // The previous daemon cannot deliver an exit event. An inconclusive
        // custody or cleanup read has its own Store deadline. Suppression
        // would strand that exact run until an unrelated Task event.
        if matches!(&dispatch, TaskDispatch::Result(_, phase)
            if phase.starts_with("check:") || phase.starts_with("superseded_check_writer:"))
            && matches!(&result, Err(error) if error.code == ErrorCode::CustodyUnproven)
        {
            return Ok(());
        }
        // Observation already fenced this submission in Store. The worker's
        // refresh arms its deadline even if no further journal write occurs.
        if matches!(dispatch, TaskDispatch::Result(..)) && matches!(result, Ok(false)) {
            return Ok(());
        }
        if let Err(error) = &result
            && let TaskDispatch::Runtime(scope, ..) = &dispatch
            && let Err(error) = self
                .defer_task_intent(
                    scope,
                    TaskIntentWork::Readback,
                    "task.dispatch_blocked",
                    error,
                )
                .await
        {
            self.defer_task_reconcile(&task, &error, &mut queue.deferred)
                .await?;
        }
        // Read back after settlement. The snapshot fence prevents an older
        // buffered wake (including the worker's own events) from rearming it.
        let key = task.clone();
        let prior = dispatch.clone();
        let transient = matches!(&result, Err(error) if error.code.is_transient());
        let cleanup_root = crate::workspaces::task_cleanup_root_key(&self.inner.data_root);
        let readback = self
            .read_snapshot(move |store| {
                // A control journal barrier can race the worker before it
                // observes or settles done. Keep the submission eligible for
                // journal progress and its deadline, even without a Task event.
                if transient
                    && let TaskDispatch::Result(id, _) = &prior
                    && store
                        .next_task_done_submission(&key, now_ms())?
                        .is_some_and(|submission| submission.scope.op_id == *id)
                {
                    return Ok(None);
                }
                let current =
                    TaskDispatch::select(store, &key, true, &[], Some(prior.key()), &cleanup_root)?;
                (current.as_ref() == Some(&prior))
                    .then(|| store.high_water())
                    .transpose()
            })
            .await;
        match readback {
            Ok(Some(through)) => {
                // A failed result read can leave the exact submission due.
                // Suppressing its key would also filter out its only deadline.
                if let TaskDispatch::Result(_, phase) = &dispatch
                    && let Err(error) = &result
                    && error.code.is_transient()
                    && let Some(seq) = phase
                        .strip_prefix("done_submission:")
                        .and_then(|seq| seq.parse::<i64>().ok())
                {
                    if let Err(write_error) = self.defer_task_submission(&task, seq, error).await {
                        self.defer_task_reconcile(&task, &write_error, &mut queue.deferred)
                            .await?;
                    }
                    return Ok(());
                }
                // An unchanged cleanup wait without an Owner action keeps its
                // 30 s retry in memory: the Store row no longer advances, so
                // only this timer brings the row back. A wait that asks the
                // Owner for an action is retried on Task events instead. A
                // failed Owner-action read suppresses nothing: the refresh
                // below rearms the row from its Store deadline instead.
                let retry_ms = if matches!(&dispatch, TaskDispatch::Cleanup(..)) {
                    let key = dispatch.key();
                    match self.inner.store.read(|store| {
                        store.prepare_task_dispatch_wait(&task, &[(key.0, key.1.as_str(), None)])
                    }) {
                        Ok(owner_wait) => owner_wait
                            .is_some()
                            .then(|| now_ms().saturating_add(CLEANUP_UNCHANGED_RETRY_MS)),
                        Err(_) => return Ok(()),
                    }
                } else {
                    None
                };
                queue.suppressed.entry(task.clone()).or_default().insert(
                    dispatch.key(),
                    SuppressedDispatch {
                        through,
                        failure,
                        retry_ms,
                    },
                );
                queue.changed_waits.insert(task.clone());
                queue.wake(&task);
            }
            Err(error) => {
                self.defer_task_reconcile(&task, &error, &mut queue.deferred)
                    .await?
            }
            Ok(None) => match result {
                Ok(progress) => match dispatch {
                    TaskDispatch::Analysis(_) => wakes.check_intents.push(task),
                    TaskDispatch::Runtime(..) => wakes.check_results.push(task),
                    TaskDispatch::InfraProbe(_) => {}
                    TaskDispatch::Cleanup(..) if !progress => {
                        queue.deferred.insert(task);
                    }
                    _ => {
                        queue.ready.insert(task);
                    }
                },
                Err(_) if matches!(dispatch, TaskDispatch::Runtime(..)) => {}
                Err(error) => {
                    self.defer_task_reconcile(&task, &error, &mut queue.deferred)
                        .await?
                }
            },
        }
        Ok(())
    }

    async fn recover_task_starts(
        &self,
        queue: &mut TaskQueue,
        workers: &mut JoinSet<Result<(String, bool)>>,
    ) -> Result<()> {
        // Boot takes a single snapshot before any adoption changes custody.
        let starts = self
            .read_snapshot(|store| store.task_runtime_recovery_intents())
            .await?;
        let mut by_task: HashMap<String, Vec<Recovery>> = HashMap::new();
        for scope in starts {
            by_task
                .entry(scope.task.clone())
                .or_default()
                .push((scope, None));
        }
        self.inner.store.rearm_task_planned_claims_on_boot().await?;
        // Boot re-reads automation policy and restores open mode: re-arm
        // the removal rows a previous life parked as not allowed.
        self.inner
            .store
            .rearm_parked_git_resources(None, GitParkReason::NotAllowed)
            .await?;
        // Boot also re-arms the finished Task origin sweep: one origin read
        // per project answers every retained ref without a timer.
        self.inner
            .store
            .rearm_parked_git_resources(None, GitParkReason::OriginSweep)
            .await?;
        for (task, scopes) in by_task {
            self.spawn_task_recovery(queue, workers, task, scopes);
        }
        Ok(())
    }

    fn spawn_task_recovery(
        &self,
        queue: &mut TaskQueue,
        workers: &mut JoinSet<Result<(String, bool)>>,
        task: String,
        scopes: Vec<Recovery>,
    ) {
        let journal = self.inner.store.task_control_journal.progress.subscribe();
        queue.reconciling.insert(task.clone(), (false, journal));
        let router = self.clone();
        workers.spawn(async move {
            let mut failures = HashSet::new();
            for (scope, exited) in scopes {
                if let Err(error) = router
                    .recover_task_start(&scope, exited.is_none(), exited.as_ref())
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

    async fn read_task_wakes(
        &self,
        queue: &mut TaskQueue,
        mut wakes: Wakes,
        in_flight: HashMap<String, bool>,
        paths: &broadcast::Sender<Option<PathBuf>>,
    ) -> Result<(Option<i64>, HashMap<String, bool>)> {
        let durable = if wakes.rebuild {
            let boundary = self
                .read_snapshot(|store| store.pending_task_control(None))
                .await?;
            self.flush_task_controls(Ok(boundary)).await.is_ok()
        } else {
            true
        };
        if wakes.rebuild {
            queue.deferred.clear();
            let fences: HashMap<_, _> = queue
                .suppressed
                .iter()
                .filter_map(|(task, rows)| {
                    Some((task.clone(), rows.values().map(|r| r.through).min()?))
                })
                .collect();
            let waits = self
                .read_snapshot(move |store| {
                    let mut waits = Vec::new();
                    // A suppressed cleanup can own its wait directly. Its
                    // fence still needs missed-event readback after lag.
                    let mut keys: BTreeSet<_> =
                        store.task_dispatch_wait_keys()?.into_iter().collect();
                    keys.extend(fences.keys().cloned());
                    for task in keys {
                        let seq = if let Some(after) = fences.get(&task) {
                            let Some(seq) = store.task_dispatch_wake_after(&task, *after)? else {
                                continue;
                            };
                            Some(seq)
                        } else {
                            None
                        };
                        waits.push((task, seq));
                    }
                    Ok(waits)
                })
                .await?;
            for (task, seq) in waits {
                if let Some(seq) = seq {
                    queue.task_event(&task, seq);
                } else {
                    // A fresh controller rebuilds its transient guard from work.
                    queue.changed_waits.insert(task.clone());
                    queue.wake(&task);
                }
            }
        }
        for task in queue.changed_waits.drain() {
            let mut rows: Vec<_> = queue
                .suppressed
                .get(&task)
                .into_iter()
                .flat_map(|rows| {
                    rows.iter()
                        .map(|((kind, id), row)| (*kind, id.as_str(), row.failure.as_deref()))
                })
                .collect();
            rows.sort_unstable();
            let wait = if rows.is_empty() {
                None
            } else {
                self.inner
                    .store
                    .read(|store| store.prepare_task_dispatch_wait(&task, &rows))?
            };
            self.inner
                .store
                .sync_task_dispatch_wait(&task, wait.as_ref())
                .await?;
        }
        let rebuild = wakes.rebuild;
        queue.worktrees.extend(wakes.worktrees.drain());
        if !rebuild
            && !wakes.inventory
            && !wakes.disk_reclaimed
            && wakes.assignments.is_empty()
            && wakes.children.is_empty()
            && wakes.check_intents.is_empty()
            && wakes.check_results.is_empty()
            && wakes.refresh.is_empty()
        {
            return Ok((queue.drain_due(now_ms()), in_flight));
        }
        for task in &wakes.refresh {
            queue.disarm(task);
        }
        // A due retry stays in the map so the wait text does not change,
        // but it must not be skipped: selection and the Store deadline
        // below both need to see it.
        let now = now_ms();
        let deadline_bindings = |task: &String| {
            let active: HashMap<_, _> = in_flight
                .get(task)
                .map(|value| (task.clone(), *value))
                .into_iter()
                .collect();
            let skipped: Vec<_> = queue
                .suppressed
                .get(task)
                .into_iter()
                .flat_map(|rows| {
                    rows.iter()
                        .filter(|(_, row)| row.retry_ms.is_none_or(|at| at > now))
                        .map(|((kind, id), _)| (task.clone(), *kind, id.clone()))
                })
                .collect();
            (active, skipped)
        };
        let scoped_deadlines: Vec<_> = if rebuild {
            Vec::new()
        } else {
            wakes
                .refresh
                .iter()
                .map(|task| (task.clone(), deadline_bindings(task)))
                .collect()
        };
        let suppressed: Vec<_> = if rebuild {
            queue
                .suppressed
                .iter()
                .flat_map(|(task, rows)| {
                    rows.iter()
                        .filter(|(_, row)| row.retry_ms.is_none_or(|at| at > now))
                        .map(|((kind, id), _)| (task.clone(), *kind, id.clone()))
                })
                .collect()
        } else {
            Vec::new()
        };
        let cleanup_root = crate::workspaces::task_cleanup_root_key(&self.inner.data_root);
        let (keys, parents, deadlines, in_flight, through, worktrees) = self
            .read_snapshot(move |store| {
                let now = now_ms();
                let mut keys = Vec::new();
                let through = if rebuild {
                    let high_water = store.high_water()?;
                    keys = store.task_controller_keys(now, &cleanup_root)?;
                    keys.extend(store.task_aggregate_work_keys()?);
                    keys.extend(store.task_result_work_keys()?);
                    // A control may have committed after the barrier. Leave
                    // its wake pending until the journal has caught up.
                    (durable && store.pending_task_control(None)?.is_none()).then_some(high_water)
                } else {
                    None
                };
                if rebuild || wakes.disk_reclaimed {
                    keys.extend(store.task_replacement_disk_wait_keys()?);
                }
                if !rebuild && !wakes.assignments.is_empty() {
                    keys.extend(store.task_assignment_keys(&wakes.assignments)?);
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
                let deadlines = if rebuild {
                    store.task_controller_deadlines(
                        now,
                        &in_flight,
                        None,
                        &suppressed,
                        &cleanup_root,
                    )?
                } else {
                    let mut deadlines = Vec::new();
                    for (task, (active, skipped)) in scoped_deadlines {
                        deadlines.extend(store.task_controller_deadlines(
                            now,
                            &active,
                            Some(&task),
                            &skipped,
                            &cleanup_root,
                        )?);
                    }
                    deadlines
                };
                let worktrees = (wakes.rebuild || wakes.inventory)
                    .then(|| store.worktree_controller_keys())
                    .transpose()?;
                Ok((keys, parents, deadlines, in_flight, through, worktrees))
            })
            .await?;
        if let Some(bindings) = worktrees {
            queue.bind_worktrees(bindings, paths, rebuild);
        }
        if rebuild {
            queue.timers.clear();
            queue.armed.clear();
        }
        let now = now_ms();
        for (key, at) in deadlines {
            let Some(key) = key else {
                queue.arm_publication(at);
                continue;
            };
            if !queue.reconciling.contains_key(&key) {
                // A failed read or a journal barrier must not swallow a
                // retained deadline. Avoid spinning on an already-due row.
                let at = if queue.deferred.contains(&key) && at <= now {
                    now.saturating_add(eliot_store::Store::TASK_RECHECK_MS)
                } else {
                    at
                };
                queue.armed.insert(key.clone(), at);
                queue.timers.insert((at, key));
            }
        }
        // A refreshed or rebuilt Task loses its armed timer to the disarm
        // above, and a suppressed cleanup row owns no Store deadline to
        // rearm from. Restore the earlier of the armed Store deadline and
        // the row's in-memory retry so neither starves the other. Only a
        // retry still in the future is armed: a due retry stays in the map
        // (so the wait text does not change) and stays covered by the Store
        // deadline above, with its in-flight exclusion and deferred clamp.
        for (task, rows) in &queue.suppressed {
            if !rebuild && !wakes.refresh.contains(task) {
                continue;
            }
            if queue.reconciling.contains_key(task) {
                continue;
            }
            let Some(retry) = rows
                .values()
                .filter_map(|row| row.retry_ms)
                .filter(|at| *at > now)
                .min()
            else {
                continue;
            };
            let at = queue
                .armed
                .get(task)
                .map_or(retry, |armed| (*armed).min(retry));
            // The earlier retry may replace an armed Store deadline: drop
            // its timer entry instead of leaving a stray wake behind.
            if let Some(prev) = queue.armed.get(task).copied() {
                queue.timers.remove(&(prev, task.clone()));
            }
            queue.armed.insert(task.clone(), at);
            queue.timers.insert((at, task.clone()));
        }
        for key in keys {
            queue.wake(&key);
        }
        for parent in parents {
            queue.wake(&parent);
        }
        if let Some(through) = through {
            queue.shared_through = through;
        }
        Ok((queue.drain_due(now), in_flight))
    }

    async fn read_command_wakes(&self, queue: &mut TaskQueue, wakes: CommandWakes) -> Result<()> {
        if wakes.pending() {
            let ids = self
                .read_snapshot(move |store| {
                    store.command_controller_keys(
                        (!wakes.rebuild).then_some(&wakes.scopes),
                        &wakes.ids,
                    )
                })
                .await?;
            queue.commands.extend(ids);
        }
        // Admit one page per pass, including during the initial rebuild.
        if !queue.commands.is_empty() {
            let page: Vec<_> = std::iter::from_fn(|| queue.commands.pop_first())
                .take(COMMAND_PAGE)
                .collect();
            let mut store = self.inner.store.admission().await;
            let events = store.reconcile_command_evidence(&page, now_ms())?;
            if !events.is_empty() {
                self.publish_locked(&events);
                self.signal_progress();
            }
        }
        Ok(())
    }

    /// Discover due resource work outside busy slots. A discovery failure
    /// with a healthy writer skips this pass and logs; only a faulted
    /// Store writer fails the controller closed.
    async fn read_resource_wakes(&self, excluded: &HashSet<String>) -> Result<ResourceWakes> {
        let idle = ResourceWakes {
            next: None,
            git: Vec::new(),
        };
        let git_excluded: Vec<&str> = excluded
            .iter()
            .filter_map(|slot| slot.strip_prefix(RESOURCE_GIT_PREFIX))
            .collect();
        let exclude = serde_json::to_string(&git_excluded)
            .map_err(|_| Error::new(ErrorCode::Internal, "resource exclusion cannot encode"))?;
        let now = now_ms();
        let discovered = self
            .inner
            .store
            .read(|snapshot| snapshot.git_resource_wakes(now, &exclude, RESOURCE_DISCOVERY_PAGE));
        let (heads, git_next) = match discovered {
            Ok(found) => found,
            Err(error) => {
                if self.inner.store.last_write_faulted() {
                    return Err(error);
                }
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "resource.discovery_failed",
                    &[],
                    Some(&error),
                );
                return Ok(idle);
            }
        };
        let mut seen = HashSet::new();
        let mut git = Vec::new();
        for head in heads {
            // One worker per repository; the worker drains that repository.
            if seen.insert(head.common.clone()) {
                git.push(head.common);
            }
        }
        Ok(ResourceWakes {
            next: git_next,
            git,
        })
    }

    async fn run_task_dispatch(
        &self,
        task: &str,
        work: TaskDispatch,
        workspaces: &WorkspaceManager,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        match work {
            TaskDispatch::Runtime(scope, ..) => self
                .dispatch_task_intent(&scope, shutdown)
                .await
                .map(|_| true),
            TaskDispatch::Result(..) => self.drive_task_result(task, shutdown).await,
            TaskDispatch::Analysis(_) => {
                self.claim_task_analyst(task, shutdown).await.map(|_| true)
            }
            TaskDispatch::Cleanup(scope, ..) => {
                workspaces.cleanup_task_workspace(&scope, shutdown).await
            }
            TaskDispatch::InfraProbe(_) => workspaces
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

impl DependencyWakes {
    fn extend(&mut self, next: Self, disk_reclaimed: bool) {
        self.accounts.extend(next.accounts);
        self.holds.extend(next.holds);
        self.completed.extend(next.completed);
        self.disk_reclaimed |= disk_reclaimed;
    }

    fn pending(&self) -> bool {
        self.disk_reclaimed
            || !(self.accounts.is_empty() && self.holds.is_empty() && self.completed.is_empty())
    }
}

impl TaskQueue {
    fn drain_due(&mut self, now: i64) -> Option<i64> {
        while let Some((at, _)) = self.timers.first() {
            if *at > now {
                return Some(*at);
            }
            let (_, key) = self.timers.pop_first().expect("first timer");
            self.armed.remove(&key);
            self.deferred.remove(&key);
            self.ready.insert(key);
        }
        None
    }
}

fn terminal_task_event(event: &Event) -> bool {
    matches!(
        event.kind.as_str(),
        "task.done" | "task.cancelled" | "task.step_merged" | "task.integration_cancel_applied"
    ) || (event.kind.starts_with("task.")
        && matches!(event.data["status"].as_str(), Some("done" | "cancelled")))
}

//! Drives the repository publication journal from committed Task state.

mod forge;
mod prepare;
use super::task_checks::{CheckPhase, FrozenCheckInput};
use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit, PushReply};
use crate::git_integration::{IntegrationLease, PreparedSecretScan, boot_id, sender_closed};
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{
    IntegrationOutcome, IntegrationPhase, IntegrationRebuildInput, SecretScanOutcome,
    TaskCheckStep, TaskExternalCiWork, TaskForgeIntent, TaskForgeOutcome, TaskIntegrationStep,
    TaskPublicationCandidate, TaskPublicationText, TaskPublicationWork, TaskPushAdmission,
    TaskPushTarget,
};
use std::collections::{BTreeMap, HashMap};
use tokio::{
    sync::{broadcast, watch},
    task::JoinSet,
};
use ulid::Ulid;

// Only carried across immediate branch -> PR -> push handoffs, which require
// an identical Candidate (including all train members) and frozen transport.
#[derive(Default)]
struct PublicationScan {
    passed: Option<(TaskPublicationText, PreparedSecretScan)>,
}

impl PublicationScan {
    async fn text(
        &self,
        git: &PublicationGit,
        step: &TaskIntegrationStep,
    ) -> Result<TaskPublicationText> {
        if let Some((text, scan)) = &self.passed
            && scan.key.tip == outgoing_oid(step)?
        {
            return Ok(text.clone());
        }
        git.frozen_publication_text(step).await
    }
}

enum ExternalCiPreflight {
    NotRequired,
    Waiting,
    Ready(i64),
}

fn publication_stopping(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

fn committed_rebuild_for(
    event: &eliot_core::Event,
    step: &str,
    task: &str,
    rebuild: &IntegrationRebuildInput,
) -> bool {
    event.kind == "task.step_rebased"
        && event.source == "daemon"
        && event.data["review_required"].as_bool() == Some(false)
        && event.data["step_id"].as_str() == Some(step)
        && event.data["task_id"].as_str() == Some(task)
        && event.data["base"].as_str() == Some(rebuild.base.as_str())
        && event.data["tree"].as_str() == Some(rebuild.tree.as_str())
        && event.data["commit"].as_str() == Some(rebuild.commit.as_str())
}

enum PublicationProgress {
    Idle,
    CheckReady,
    Released,
    NextStep(String),
    RebuiltReady(i64),
}

enum PublicationExit {
    RecheckHead,
    Waiting(String),
    CheckReady(String),
    Rebuilt(String, i64),
    Released(String),
}

impl PublicationExit {
    fn after_step(step: Option<String>) -> Self {
        step.map_or(Self::RecheckHead, Self::Released)
    }

    async fn next_work(
        self,
        router: &Router,
        repository: &str,
    ) -> Result<Option<(TaskPublicationWork, Option<PublicationHint>)>> {
        // A committed check leaves the same Step in the repository slot.
        // The new worker reads its current phase and custody before acting.
        if !matches!(self, Self::CheckReady(_))
            && let Some(work) = router
                .lock_after_task_controls(false)
                .await?
                .0
                .activate_approved_merge_gate(repository)?
        {
            return Ok(Some((work, None)));
        }
        let repository = repository.to_owned();
        router
            .read_snapshot(move |store| {
                let repository = repository.as_str();
                let next = match self {
                    Self::CheckReady(id) => Some(TaskPublicationWork::Step {
                        id,
                        common_dir: repository.to_owned(),
                    }),
                    Self::Released(step) => {
                        store.publication_after_released_step(repository, &step)?
                    }
                    Self::RecheckHead => store.publication_after_unadmitted_wake(repository)?,
                    Self::Rebuilt(step, ticket) => {
                        if let Some((project_id, candidate)) =
                            store.publication_after_rebuild(&step, repository, ticket)?
                        {
                            let work = TaskPublicationWork::Candidate {
                                task_id: candidate.author.task.clone(),
                                project_id,
                                common_dir: repository.to_owned(),
                            };
                            return Ok(Some((work, Some((candidate, ticket)))));
                        }
                        // An older review ticket may have become eligible meanwhile.
                        store.publication_after_released_step(repository, &step)?
                    }
                    Self::Waiting(_) => None,
                };
                Ok(next.map(|work| (work, None)))
            })
            .await
    }
}

enum PublicationRepair {
    Gate(String),
    Inputs(String),
    Reservation(String),
}

struct PublicationDiscovery {
    work: Vec<TaskPublicationWork>,
    repairs: HashMap<String, Vec<PublicationRepair>>,
    due: Option<i64>,
    completed: HashMap<String, i64>,
}

#[derive(Default)]
struct PublicationSlot {
    approved_merge_wake: Option<Box<eliot_core::Event>>,
    pending: Vec<PublicationRepair>,
    reconciling: bool,
}

// The last field requests a delayed retry after a scoped repair failure.
type PublicationWorkers = JoinSet<(String, PublicationExit, bool)>;
type PublicationHint = (TaskPublicationCandidate, i64);

// At most one disposable Git result per hot repository. No ticket, check,
// permission to publish or obligation to resume work is cached here.
#[derive(Default)]
pub(super) struct Previews {
    entries: HashMap<String, Preview>,
    workers: JoinSet<()>,
}

#[derive(Default)]
struct Preview {
    step: String,
    ready: Option<(TaskPublicationCandidate, IntegrationRebuildInput)>,
    running: bool,
    pending: bool,
}

impl Router {
    pub(crate) const TASK_PUBLICATION: &str = "task_publication";

    /// Read Git independently of task.done. A whole fast-forward chain is
    /// retained by publishing its tip, including work still in progress.
    pub(crate) async fn run_task_checkpoints(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        use futures_util::{StreamExt, stream};
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        self.note_worker_task_running("task_checkpoints");
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
                _ = tick.tick() => {}
            }
            let scopes = self
                .read_snapshot(|store| store.task_branch_sources())
                .await?;
            stream::iter(scopes)
                .for_each_concurrent(4, |scope| {
                    let shutdown = shutdown.clone();
                    async move {
                        if publication_stopping(&shutdown) {
                            return;
                        }
                        if let Err(error) = self.checkpoint_task(&scope, shutdown).await {
                            self.publication_error(&scope.op_id, error);
                        }
                    }
                })
                .await;
        }
    }

    async fn checkpoint_task(
        &self,
        scope: &eliot_core::CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (input, rework) = self
            .inner
            .store
            .read(|s| s.task_submission_workspace(scope))?;
        if input.requested_branch != scope.workspace_branch(eliot_core::AttemptRole::Executor) {
            return Ok(());
        }
        let work = self
            .inner
            .workspaces
            .inspect_task_workspace_result(
                scope,
                eliot_core::AttemptRole::Executor,
                &input,
                false,
                rework.as_ref(),
            )
            .await?;
        if work.rework_complete && work.commit != input.base_oid {
            self.checkpoint_commit(scope, &input, &work.tree, &work.commit, shutdown)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn checkpoint_commit(
        &self,
        scope: &eliot_core::CommandScope,
        input: &eliot_core::WorkspacePreparationInput,
        tree: &str,
        tip: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let lane = self
            .inner
            .workspaces
            .check_lock(&format!(".task-branch/{}", scope.task));
        let _guard = lane.lock().await;
        let (definition, registration, checks) = self.inner.store.read(|store| {
            let (_, definition) = store.task_definition(&scope.task)?;
            let registration = store
                .get_project_registration("owner", &definition.project_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Missing Task Project"))?;
            Ok((
                definition,
                registration,
                store.task_launch_check_inputs(&scope.task)?,
            ))
        })?;
        if task_publication::origin_endpoint(&registration).is_none()
            || input.requested_branch != scope.workspace_branch(eliot_core::AttemptRole::Executor)
            || self
                .inner
                .store
                .read(|s| s.task_branch_confirmed(scope, tip, registration.revision))?
        {
            return Ok(());
        }
        crate::project_registration::verify_publication_registration(
            &self.inner.data_root,
            &registration,
        )
        .await?;
        let target = task_publication::freeze(&registration, &input.base_oid).await?;
        let id = Ulid::generate().to_string();
        let result = async {
            let mut git =
                PublicationGit::open_cleanup(&self.inner.data_root, &id, &target, shutdown.clone())
                    .await?;
            let project = crate::config::load_project_registration_config(&self.inner.data_root)?
                .into_iter()
                .find(|p| p.id == definition.project_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "Task Project is no longer configured",
                    )
                })?;
            let paths = git.changed_paths(&input.base_oid, tip).await?;
            if super::task_scope::task_result_finding(
                &paths,
                &definition.scope,
                project.policy.as_ref(),
                checks.as_deref(),
            )
            .is_some()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task branch exceeds the current write scope",
                ));
            }
            let scan = PreparedSecretScan::for_publication(
                &target.canonical_checkout,
                &target.common_dir,
                [&input.base_oid, tree, tip],
                None,
                None,
            )
            .await?;
            if scan
                .run(self.secret_policy_snapshot(), shutdown.clone())
                .await
                != SecretScanOutcome::Passed
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task branch requires a clean secret scan",
                ));
            }
            if publication_stopping(&shutdown)
                || !self
                    .lock_after_task_controls(false)
                    .await?
                    .0
                    .task_branch_checkpoint(scope, &target, tip, false, now_ms())?
            {
                return Ok(());
            }
            git.qualify_hardened(
                IntegrationPhase::BranchPlanned,
                self.secret_policy_snapshot(),
            )
            .await?;
            git.checkpoint_branch(scope, &input.base_oid, tip).await?;
            self.lock_after_task_controls(false)
                .await?
                .0
                .task_branch_checkpoint(scope, &target, tip, true, now_ms())?;
            Ok(())
        }
        .await;
        self.cleanup_publication_view(&id);
        result
    }

    pub(crate) async fn run_task_publication(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut workers = PublicationWorkers::new();
        let deadline = &self.inner.publication_deadline;
        let mut retry = None;
        // The Task controller owns the timer. Keep an earlier CI or review
        // wake when a repository repair fails during discovery.
        let schedule_retry = |retry: &mut Option<i64>| {
            let now = now_ms();
            let at = *retry.get_or_insert_with(|| now.saturating_add(30_000));
            deadline.send_modify(|due| {
                *due = Some(due.filter(|old| *old > now).map_or(at, |old| old.min(at)));
            });
        };
        let mut running: HashMap<String, PublicationSlot> = HashMap::new();
        let mut events = self.inner.bus.subscribe();
        let mut events_open = true;
        let mut completed = HashMap::new();
        let mut discovery = JoinSet::new();
        let wake = &self.inner.publication_wake;
        wake.notify_one();
        self.note_worker_task_running(Self::TASK_PUBLICATION);
        while !*shutdown.borrow() {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                Some(joined) = workers.join_next(), if !workers.is_empty() => {
                    let (repository, exit, failed) = joined.map_err(|_| {
                        Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
                    })?;
                    if failed {
                        schedule_retry(&mut retry);
                    }
                    let Some(slot) = running.get_mut(&repository) else {
                        continue;
                    };
                    if publication_stopping(&shutdown) {
                        continue;
                    }
                    if !slot.pending.is_empty() {
                        self.repair_publication(repository, slot, exit, &shutdown, &mut workers);
                        continue;
                    }
                    let approval = slot.approved_merge_wake.take();
                    running.remove(&repository);
                    let mut readback = false;
                    if let PublicationExit::Waiting(id) | PublicationExit::Released(id) = &exit {
                        completed.insert(id.clone(), now_ms());
                        readback = true;
                    }
                    if let Some(event) = approval
                        && let Ok(Some(work)) = self.approved_merge_work(event).await
                        && work.repository() == repository
                        && !publication_stopping(&shutdown)
                    {
                        self.spawn_publication_work(work, None, &shutdown, &mut workers, &mut running);
                        continue;
                    }
                    // A stale hint or a worker error can race a committed
                    // release. Only the Store can tell whether a head is ready.
                    let next = exit.next_work(self, &repository).await;
                    match next {
                        Ok(Some((work, hint))) if !publication_stopping(&shutdown) => {
                            self.spawn_publication_work(work, hint, &shutdown, &mut workers, &mut running);
                        }
                        Err(error) => {
                            self.publication_error(&repository, error);
                            schedule_retry(&mut retry);
                        }
                        // An eventless remote or CI wait may have a new deadline.
                        Ok(None) if readback => wake.notify_one(),
                        _ => {}
                    }
                }
                received = events.recv(), if events_open => match received {
                    Ok(event) if matches!(
                        event.kind.as_str(),
                        "task.review_accepted" | "task.checks_green" | "task.owner_resumed" | "task.gate_approved"
                        | "task.queued" | "task.stop_confirmed" | "task.custody_reaped"
                        | "task.cancel_pending" | "task.edit_pending" | "task.pause_pending"
                        | "task.infra_fixed"
                    ) && event.source == "daemon" && !publication_stopping(&shutdown) => {
                        self.admit_publication_wake(
                            event, &shutdown, &mut workers, &mut running,
                        ).await;
                    }
                    Ok(event) if event.source == "daemon" && matches!(
                        event.kind.as_str(),
                        "task.integration_requalification_required" | "task.integration_origin_restored"
                        | "task.rebuild_check_recovered" | "task.integration_train_withdrawn"
                        | "task.gate_superseded" | "task.gate_rejected" | "task.review_rejected"
                        | "task.workflow_recheck"
                    ) => wake.notify_one(),
                    Err(broadcast::error::RecvError::Lagged(_)) => wake.notify_one(),
                    Err(broadcast::error::RecvError::Closed) => events_open = false,
                    _ => {}
                },
                // Notify retains a single follow-up while the snapshot is in flight.
                () = wake.notified(), if discovery.is_empty() => {
                    retry = retry.filter(|at| *at > now_ms());
                    let router = self.clone();
                    let observed = std::mem::take(&mut completed);
                    discovery.spawn(async move { router.discover_publication(observed).await });
                }
                Some(joined) = discovery.join_next(), if !discovery.is_empty() => {
                    let found = joined.map_err(|_| {
                        Error::new(ErrorCode::WorkerPanicked, "Publication discovery exited")
                    })?;
                    let PublicationDiscovery {work, repairs, due, completed: observed} = match found {
                        Ok(found) => found,
                        Err(error) => {
                            self.publication_error("discovery", error);
                            schedule_retry(&mut retry);
                            continue;
                        }
                    };
                    deadline.send_replace(due.into_iter().chain(retry).min());
                    for item in work {
                        if publication_stopping(&shutdown) {
                            break;
                        }
                        // A worker can finish during discovery. Its newer wait
                        // wins over an older snapshot of the same operation.
                        let id = match &item {
                            TaskPublicationWork::Step { id, .. } | TaskPublicationWork::ApprovedMerge { id, .. } => id,
                            TaskPublicationWork::Candidate { task_id, .. } => task_id,
                        };
                        if completed.contains_key(id) {
                            continue;
                        }
                        // A retained Step already owns the sender fence. Defer
                        // candidate selection until repairs have committed.
                        if !running.contains_key(item.repository())
                            && (matches!(item, TaskPublicationWork::Step { .. })
                                || !repairs.contains_key(item.repository()))
                        {
                            self.spawn_publication_work(item, None, &shutdown, &mut workers, &mut running);
                        }
                    }
                    for (id, at) in observed {
                        completed.entry(id).or_insert(at);
                    }
                    for (repository, pending) in repairs {
                        if publication_stopping(&shutdown) {
                            break;
                        }
                        if let Some(slot) = running.get_mut(&repository) {
                            if !slot.reconciling {
                                slot.pending = pending;
                            }
                            continue;
                        }
                        let slot = running.entry(repository.clone()).or_default();
                        slot.pending = pending;
                        self.repair_publication(repository, slot, PublicationExit::RecheckHead, &shutdown, &mut workers);
                    }
                }
            }
        }
        while let Some(result) = workers.join_next().await {
            result.map_err(|_| {
                Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
            })?;
        }
        let mut previews = std::mem::take(&mut self.previews().workers);
        while previews.join_next().await.is_some() {}
        Ok(())
    }

    async fn admit_publication_wake(
        &self,
        event: eliot_core::Event,
        shutdown: &watch::Receiver<bool>,
        workers: &mut PublicationWorkers,
        running: &mut HashMap<String, PublicationSlot>,
    ) {
        if publication_stopping(shutdown) {
            return;
        }
        if event.kind == "task.gate_approved" {
            let integrating = event.data["status"] == "integrating";
            let Ok(Some(work)) = self.approved_merge_work(Box::new(event)).await else {
                if integrating {
                    self.inner.publication_wake.notify_one();
                }
                return;
            };
            if publication_stopping(shutdown) {
                return;
            }
            if let Some(slot) = running.get_mut(work.repository()) {
                if let TaskPublicationWork::ApprovedMerge { event, .. } = work {
                    slot.approved_merge_wake = Some(event);
                }
            } else {
                self.spawn_publication_work(work, None, shutdown, workers, running);
            }
            return;
        }
        if !matches!(
            event.kind.as_str(),
            "task.checks_green" | "task.review_accepted" | "task.owner_resumed"
        ) {
            // Custody and control changes matter only for a Task that still
            // has publication state. An ordinary stop cannot trigger a scan.
            let preview = event.kind == "task.queued";
            if let Some(task) = event.data["task_id"]
                .as_str()
                .or_else(|| event.data.pointer("/scope/task")?.as_str())
                .map(str::to_owned)
                && let Ok(Some(project)) = self
                    .read_snapshot(move |store| {
                        let (summary, _) = store.task_definition(&task)?;
                        if !preview
                            && !matches!(
                                summary.status,
                                eliot_core::api::TaskStatus::Queued
                                    | eliot_core::api::TaskStatus::Integrating
                            )
                            && !summary.held_reason.as_deref().is_some_and(|reason| {
                                reason == "gate:merge"
                                    || eliot_core::TaskExecutionState::publication_verdict(reason)
                            })
                        {
                            return Ok(None);
                        }
                        store.get_project_registration("owner", &summary.project_id)
                    })
                    .await
            {
                self.wake_preview(&project.repo_common_dir, None, shutdown);
                if !preview {
                    self.inner.publication_wake.notify_one();
                }
            }
            return;
        }
        let queued = event.data["status"] == "queued";
        let router = self.clone();
        let stop = shutdown.clone();
        let work = self
            .read_snapshot(move |store| {
                store.publication_wake_work(&event, |repository| {
                    router.wake_preview(repository, None, &stop);
                })
            })
            .await;
        if work.is_err() || (queued && matches!(work, Ok(None))) {
            // Delegated resumes and stale hints have no exact wake ticket.
            self.inner.publication_wake.notify_one();
        }
        if let Ok(Some((work, candidate, ticket))) = work
            && !running.contains_key(work.repository())
            && !publication_stopping(shutdown)
        {
            self.spawn_publication_work(
                work,
                Some((candidate, ticket)),
                shutdown,
                workers,
                running,
            );
        }
    }

    async fn approved_merge_work(
        &self,
        event: Box<eliot_core::Event>,
    ) -> Result<Option<TaskPublicationWork>> {
        let Some(task) = event.data["task_id"].as_str().map(str::to_owned) else {
            return Ok(None);
        };
        for repository in self
            .read_snapshot(move |store| store.approved_merge_repositories(Some(&task)))
            .await?
        {
            self.lock_after_task_controls(false)
                .await?
                .0
                .activate_approved_merge_gate(&repository)?;
        }
        self.read_snapshot(move |store| {
            let Some((id, _)) = store.approved_merge_gate_wake_step(&event)? else {
                return Ok(None);
            };
            let step = store.integration_step(&id)?;
            Ok(Some(TaskPublicationWork::ApprovedMerge {
                id,
                common_dir: step.transport.common_dir,
                event,
            }))
        })
        .await
    }

    async fn discover_publication(
        &self,
        mut completed: HashMap<String, i64>,
    ) -> Result<PublicationDiscovery> {
        crate::logging::record_debug(
            &self.secret_policy_snapshot(),
            "task.publication_discovery",
            &[],
            &[],
        );
        self.read_snapshot(move |store| {
            let now = now_ms();
            let mut repairs: HashMap<_, Vec<_>> = HashMap::new();
            for (repo, step) in store.invalidated_merge_gates()? {
                repairs
                    .entry(repo)
                    .or_default()
                    .push(PublicationRepair::Gate(step));
            }
            for (repo, task) in store.changed_publication_inputs()? {
                repairs
                    .entry(repo)
                    .or_default()
                    .push(PublicationRepair::Inputs(task));
            }
            let (expired, review_due) = store.integration_review_reservations(now)?;
            for (repo, task) in expired {
                repairs
                    .entry(repo)
                    .or_default()
                    .push(PublicationRepair::Reservation(task));
            }
            // RecheckHead activates the oldest approved merge before the FIFO head.
            for repo in store.approved_merge_repositories(None)? {
                repairs.entry(repo).or_default();
            }
            let (work, next) = store.task_publication_work(now, &mut completed)?;
            let due = next.into_iter().chain(review_due).min();
            Ok(PublicationDiscovery {
                work,
                repairs,
                due,
                completed,
            })
        })
        .await
    }

    fn repair_publication(
        &self,
        repository: String,
        slot: &mut PublicationSlot,
        exit: PublicationExit,
        shutdown: &watch::Receiver<bool>,
        workers: &mut PublicationWorkers,
    ) {
        slot.reconciling = true;
        let pending = std::mem::take(&mut slot.pending);
        let router = self.clone();
        let shutdown = shutdown.clone();
        workers.spawn(async move {
            let mut failed = false;
            for repair in pending {
                if publication_stopping(&shutdown) {
                    break;
                }
                // Drain pending journal ACKs before consuming a recovery hint.
                let (mut store, admission) = match router.lock_after_task_controls(false).await {
                    Ok(guards) => guards,
                    Err(error) => {
                        router.publication_error(&repository, error);
                        failed = true;
                        break;
                    }
                };
                let result = match repair {
                    PublicationRepair::Gate(id) => {
                        store.requalify_invalidated_merge_gate(&id, now_ms())
                    }
                    PublicationRepair::Inputs(task) => {
                        store.recheck_publication_inputs(&task, now_ms())
                    }
                    PublicationRepair::Reservation(task) => store
                        .release_expired_integration_review_reservation(&task, now_ms())
                        .map(|event| event.into_iter().collect()),
                };
                drop((store, admission));
                match result {
                    Ok(events) => {
                        router.publish_locked(&events);
                        // Readmission already knows its repository. Avoid another
                        // snapshot on the event receiver for every requeued Task.
                        if events
                            .iter()
                            .any(|event| event.kind == "task.publication_requeued")
                        {
                            router.wake_preview(&repository, None, &shutdown);
                        }
                    }
                    Err(error) => {
                        router.publication_error(&repository, error);
                        failed = true;
                    }
                }
            }
            (repository, exit, failed)
        });
    }

    async fn publication_step(&self, id: String) -> Result<TaskIntegrationStep> {
        self.read_snapshot(move |store| store.integration_step(&id))
            .await
    }

    fn spawn_publication_work(
        &self,
        work: TaskPublicationWork,
        hint: Option<PublicationHint>,
        shutdown: &watch::Receiver<bool>,
        workers: &mut PublicationWorkers,
        running: &mut HashMap<String, PublicationSlot>,
    ) {
        let repository = work.repository().to_owned();
        running.insert(repository.clone(), PublicationSlot::default());
        let router = self.clone();
        let shutdown = shutdown.clone();
        workers.spawn(async move {
            let scheduled_step = matches!(work, TaskPublicationWork::Step { .. });
            let (id, result) = match work {
                TaskPublicationWork::ApprovedMerge { id, event, .. } => {
                    let result = router
                        .resume_approved_merge(&id, &repository, &event, shutdown.clone())
                        .await;
                    (id, result.map(PublicationExit::after_step))
                }
                TaskPublicationWork::Step { id, .. } => {
                    let step = router.publication_step(id.clone()).await;
                    let result = match step {
                        Ok(step) if step.transport.common_dir == repository => {
                            router
                                .advance_scheduled_publication(step, &repository, shutdown.clone())
                                .await
                        }
                        Ok(_) => Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Publication Step and frozen transport name different repositories",
                        )),
                        Err(error) => Err(error),
                    };
                    (id, result)
                }
                TaskPublicationWork::Candidate {
                    task_id,
                    project_id,
                    ..
                } => {
                    let (hinted, wake_ticket) = hint.map_or((None, None), |(candidate, ticket)| {
                        (Some(candidate), Some(ticket))
                    });
                    let result = router
                        .start_publication(
                            &task_id,
                            &project_id,
                            &repository,
                            hinted,
                            wake_ticket,
                            shutdown.clone(),
                        )
                        .await;
                    (task_id, result)
                }
            };
            let exit = match result {
                Ok(exit) => exit,
                Err(error) => {
                    let error = router.publication_error(&id, error);
                    // A committed send always retains its readback path, even
                    // if the worker failed before returning its next Step.
                    if scheduled_step && !publication_stopping(&shutdown) {
                        let recorded = router
                            .inner
                            .store
                            .record_publication_failure(
                                &id,
                                publication_wait_reason(&error),
                                &error,
                            )
                            .await;
                        match recorded {
                            Ok(events) => router.publish_locked(&events),
                            Err(write_error) => crate::logging::record(
                                &router.secret_policy_snapshot(),
                                "task.publication_wait_failed",
                                &[("operation", &id)],
                                Some(&write_error),
                            ),
                        }
                    }
                    PublicationExit::Waiting(id)
                }
            };
            (repository, exit, false)
        });
    }

    async fn resume_approved_merge(
        &self,
        id: &str,
        repository: &str,
        event: &eliot_core::Event,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<String>> {
        let Some(decision) = event.data["id"].as_str() else {
            return Ok(None);
        };
        let wake = event.clone();
        let Some((step, scan)) = self
            .read_snapshot(move |store| {
                let Some((current, scan)) = store.approved_merge_gate_wake_step(&wake)? else {
                    return Ok(None);
                };
                Ok(Some((store.integration_step(&current)?, scan)))
            })
            .await?
        else {
            return Ok(None);
        };
        if step.id != id
            || step.transport.common_dir != repository
            || step.origin_wait_expired
            || step.phase != IntegrationPhase::PushPlanned
            || publication_stopping(&shutdown)
        {
            return Ok(None);
        }
        self.send_publication(
            &step,
            shutdown,
            Some((decision, &scan)),
            &mut PublicationScan::default(),
        )
        .await?;
        Ok(Some(step.id))
    }

    async fn start_publication(
        &self,
        task: &str,
        project: &str,
        repository: &str,
        hinted: Option<TaskPublicationCandidate>,
        wake_ticket: Option<i64>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationExit> {
        let key = task.to_owned();
        let candidate = self
            .read_snapshot(move |store| store.integration_candidate(&key))
            .await;
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(error) => {
                return self
                    .record_preflight_error(task, None, wake_ticket, error)
                    .await;
            }
        };
        if hinted.is_some_and(|hinted| hinted != candidate) {
            return Ok(PublicationExit::RecheckHead);
        }
        let project = project.to_owned();
        let Some(registration) = self
            .read_snapshot(move |store| store.get_project_registration("owner", &project))
            .await?
        else {
            return Ok(PublicationExit::RecheckHead);
        };
        if registration.repo_common_dir != repository {
            return Ok(PublicationExit::RecheckHead);
        }
        match self
            .prepare_publication(&candidate, &registration, wake_ticket, &shutdown)
            .await
        {
            Ok(Some(step)) => {
                self.advance_scheduled_publication(step, repository, shutdown)
                    .await
            }
            Ok(None) => Ok(PublicationExit::RecheckHead),
            Err(error) => {
                self.record_preflight_error(
                    task,
                    Some((&candidate, registration.revision)),
                    wake_ticket,
                    error,
                )
                .await
            }
        }
    }

    fn publication_error(&self, id: &str, error: Error) -> Error {
        let policy = self.secret_policy_snapshot();
        crate::logging::record(
            &policy,
            "task.publication_failed",
            &[("operation", id)],
            Some(&error),
        );
        error.sanitized(&policy)
    }

    async fn record_preflight_error(
        &self,
        task: &str,
        attempted: Option<(&TaskPublicationCandidate, i64)>,
        ticket: Option<i64>,
        error: Error,
    ) -> Result<PublicationExit> {
        let error = self.publication_error(task, error);
        let Some(reason) = publication_wait_reason(&error) else {
            return Ok(PublicationExit::Waiting(task.to_owned()));
        };
        let Some(events) = self
            .inner
            .store
            .wait_for_publication_preflight(task, attempted, ticket, reason, &error)
            .await?
        else {
            // This exact queued head is waiting for a remote probe.
            return Ok(PublicationExit::Waiting(task.to_owned()));
        };
        self.publish_locked(&events);
        Ok(PublicationExit::RecheckHead)
    }

    async fn prepare_publication(
        &self,
        candidate: &TaskPublicationCandidate,
        registration: &eliot_core::api::ProjectRegistrationView,
        wake_ticket: Option<i64>,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<TaskIntegrationStep>> {
        crate::project_registration::verify_publication_registration(
            &self.inner.data_root,
            registration,
        )
        .await
        .map_err(|error| error.with_where("publication.target.registration"))?;
        if let Some(input) = self
            .inner
            .store
            .read(|s| s.pending_task_checkpoint(candidate))?
        {
            self.checkpoint_commit(
                &candidate.author,
                &input,
                &candidate.tree,
                &candidate.commit,
                shutdown.clone(),
            )
            .await
            .map_err(|error| error.with_where("publication.origin.read"))?;
        }
        let transport = task_publication::freeze(registration, &candidate.base).await?;
        let id = Ulid::generate().to_string();
        let event = {
            let (mut store, _admission) = self.lock_after_task_controls(false).await?;
            if publication_stopping(shutdown) {
                return Ok(None);
            }
            store.plan_task_integration(&id, candidate, &transport, wake_ticket, now_ms())?
        };
        let Some(event) = event else {
            return Ok(None);
        };
        self.publish_locked(&[event]);
        self.publication_step(id).await.map(Some)
    }

    async fn advance_scheduled_publication(
        &self,
        mut step: TaskIntegrationStep,
        repository: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationExit> {
        let mut scan = PublicationScan::default();
        // Only forward phases and a first confirmed lease loss stay in this worker.
        // A new check or rebuilt head returns to the scheduler.
        while !publication_stopping(&shutdown) {
            let progress = match self
                .advance_publication_step(&step, shutdown.clone(), &mut scan)
                .await
            {
                Ok(progress) => progress,
                Err(error) if !step.phase.effect_pending() => {
                    // The Store rechecks the journal in case sending committed before the error.
                    self.defer_unsent_publication(&step, error, &shutdown)
                        .await?;
                    return Ok(PublicationExit::Released(step.id));
                }
                Err(error) => return Err(error),
            };
            let id = match progress {
                PublicationProgress::NextStep(id) => id,
                PublicationProgress::CheckReady => return Ok(PublicationExit::CheckReady(step.id)),
                PublicationProgress::RebuiltReady(ticket) => {
                    return Ok(PublicationExit::Rebuilt(step.id, ticket));
                }
                PublicationProgress::Released | PublicationProgress::Idle => {
                    return Ok(PublicationExit::Released(step.id));
                }
            };
            if publication_stopping(&shutdown) {
                break;
            }
            let next = match self.publication_step(id).await {
                Ok(next) => next,
                Err(error)
                    if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) =>
                {
                    break;
                }
                Err(error) => return Err(error),
            };
            if matches!(
                step.phase,
                IntegrationPhase::MergeTestPlanned | IntegrationPhase::MergeTestSending
            ) && matches!(
                next.phase,
                IntegrationPhase::BranchPlanned | IntegrationPhase::PushPlanned
            ) && next
                .candidate
                .train_members()
                .next()
                .is_some_and(|(head, _)| head.author == step.candidate.author)
                && next.transport.common_dir == repository
                && !next.origin_wait_expired
            {
                step = next;
                continue;
            }
            if next.candidate != step.candidate
                || next.transport != step.transport
                || next.origin_wait_expired
                || !matches!(
                    (step.phase, next.phase),
                    (
                        IntegrationPhase::MergeTestPlanned | IntegrationPhase::MergeTestSending,
                        IntegrationPhase::SquashPlanned
                    ) | (
                        IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending,
                        IntegrationPhase::PushPlanned | IntegrationPhase::BranchPlanned
                    ) | (
                        IntegrationPhase::BranchPlanned
                            | IntegrationPhase::BranchSending
                            | IntegrationPhase::BranchUnknown,
                        IntegrationPhase::BranchPlanned
                            | IntegrationPhase::PrPlanned
                            | IntegrationPhase::PushPlanned
                    ) | (
                        IntegrationPhase::PrPlanned
                            | IntegrationPhase::PrSending
                            | IntegrationPhase::PrUnknown,
                        IntegrationPhase::PushPlanned
                    )
                )
            {
                break;
            }
            step = next;
        }
        Ok(PublicationExit::RecheckHead)
    }

    async fn advance_publication_step(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        scan: &mut PublicationScan,
    ) -> Result<PublicationProgress> {
        use IntegrationPhase::*;
        if !step.phase.effect_pending() {
            let events = self
                .lock_after_task_controls(false)
                .await?
                .0
                .cancel_unpublished_integration(&step.id, now_ms())?;
            if let Some((events, released_initial)) = events {
                self.publish_locked(&events);
                self.cleanup_publication_view(&step.id);
                return Ok(if released_initial {
                    PublicationProgress::Released
                } else {
                    PublicationProgress::Idle
                });
            }
        }
        if step.origin_wait_expired {
            let task = step.candidate.author.task.clone();
            let transport = step.transport.clone();
            let target = self
                .read_snapshot(move |store| store.verify_integration_target(&task, &transport))
                .await;
            if let Err(error) = target {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
            let probe = async {
                let mut git =
                    PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await?;
                git.qualify_hardened(step.phase, self.secret_policy_snapshot())
                    .await?;
                git.qualify_target().await
            }
            .await;
            match probe {
                Ok(tip) => {
                    let events = self
                        .inner
                        .store
                        .finish_unsent_origin_wait(&step.id, &tip)
                        .await?;
                    self.publish_locked(&events);
                    self.cleanup_publication_view(&step.id);
                }
                Err(error) => {
                    self.defer_unsent_publication(step, error, &shutdown)
                        .await?;
                }
            }
            return Ok(PublicationProgress::Idle);
        }
        match step.phase {
            MergeTestPlanned | MergeTestSending => {
                return self.drive_merge_test(step, shutdown).await;
            }
            SquashPlanned | SquashSending => {
                let started = self
                    .lock_after_task_controls(false)
                    .await?
                    .0
                    .begin_integration_preparation(&step.id, now_ms());
                if let Err(error) = started {
                    return self
                        .defer_unsent_publication(step, error, &shutdown)
                        .await
                        .map(|()| PublicationProgress::Idle);
                }
                let result = async {
                    let (definition, done, checks) = self
                        .inner
                        .store
                        .read(|snapshot| snapshot.integration_squash_text_inputs(&step.id))?;
                    let mut git =
                        PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await?;
                    git.squash(
                        step,
                        &definition,
                        done.as_deref(),
                        &checks,
                        &self.secret_policy_snapshot(),
                    )
                    .await
                }
                .await;
                match result {
                    Ok(new_oid) => {
                        let next = Ulid::generate().to_string();
                        let (events, successor) = self
                            .lock_after_task_controls(false)
                            .await?
                            .0
                            .record_integration_squash(&step.id, &next, &new_oid, now_ms())?;
                        self.publish_locked(&events);
                        self.cleanup_publication_view(&step.id);
                        return Ok(successor
                            .map_or(PublicationProgress::Idle, PublicationProgress::NextStep));
                    }
                    Err(error) => {
                        self.defer_unsent_publication(step, error, &shutdown)
                            .await?;
                    }
                }
            }
            PushPlanned => {
                self.preview_parent(step, &shutdown);
                self.send_publication(step, shutdown, None, scan).await?;
            }
            PushSending | PushUnknown => self.reconcile_publication(step, shutdown).await?,
            BranchPlanned | BranchSending | BranchUnknown => {
                return self.drive_branch_publication(step, shutdown, scan).await;
            }
            PrPlanned | PrSending | PrUnknown => {
                return self.drive_pr_publication(step, shutdown, scan).await;
            }
        }
        Ok(PublicationProgress::Idle)
    }

    async fn qualify_publication_send(
        &self,
        step: &TaskIntegrationStep,
        new_oid: &str,
        shutdown: &watch::Receiver<bool>,
        existing_view_only: bool,
    ) -> Result<(PublicationGit, String)> {
        let task = step.candidate.author.task.clone();
        let transport = step.transport.clone();
        let (registration, definition, frozen_check_inputs) = self
            .read_snapshot(move |store| {
                store.verify_integration_target(&task, &transport)?;
                let (_, definition) = store.task_definition(&task)?;
                let frozen_check_inputs = store.task_launch_check_inputs(&task)?;
                let registration = store
                    .get_project_registration("owner", &definition.project_id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "Publication Project is unavailable")
                            .with_where("publication.target.registration")
                    })?;
                Ok((registration, definition, frozen_check_inputs))
            })
            .await?;
        crate::project_registration::verify_publication_registration(
            &self.inner.data_root,
            &registration,
        )
        .await
        .map_err(|error| error.with_where("publication.target.registration"))?;
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == definition.project_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "Publication Project is no longer configured",
                )
                .with_where("publication.target.registration")
            })?;
        let mut git = if existing_view_only {
            PublicationGit::open_existing(&self.inner.data_root, step, shutdown.clone()).await?
        } else {
            PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await?
        };
        if step.candidate.train_members().next().is_some() {
            for (candidate, rebuilt) in step.candidate.train_members() {
                if !self.member_in_scope(&git, candidate, rebuilt).await? {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "Train member exceeds its current write scope",
                    )
                    .with_where("publication.admission.scope"));
                }
            }
        } else {
            let paths = git.changed_paths(&step.candidate.base, new_oid).await?;
            if super::task_scope::task_result_finding(
                &paths,
                &definition.scope,
                project.policy.as_ref(),
                frozen_check_inputs.as_deref(),
            )
            .is_some()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Publication exceeds the current write scope",
                )
                .with_where("publication.admission.scope"));
            }
        }
        git.qualify_hardened(step.phase, self.secret_policy_snapshot())
            .await?;
        let observed = git.qualify_target().await?;
        Ok((git, observed))
    }

    async fn prepare_integration_scan(
        &self,
        step: &TaskIntegrationStep,
        range: [&str; 3],
        publication_text: Option<&TaskPublicationText>,
        previous: Option<PreparedSecretScan>,
    ) -> Option<(PreparedSecretScan, std::sync::Arc<eliot_core::SecretPolicy>)> {
        let rendered =
            publication_text.map(|text| format!("{}\n\n{}", text.title, text.description));
        let scan = PreparedSecretScan::for_publication(
            &step.transport.canonical_checkout,
            &step.transport.common_dir,
            range,
            rendered.as_deref(),
            previous,
        )
        .await
        .ok()?;
        let policy = self.secret_policy_snapshot();
        if rendered.is_some_and(|s| policy.contains_native_secret(&s)) {
            return None;
        }
        Some((scan, policy))
    }

    async fn scan_integration_range(
        &self,
        step: &TaskIntegrationStep,
        range: [&str; 3],
        publication_text: Option<&TaskPublicationText>,
        previous: &mut PublicationScan,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<eliot_core::api::SecretScanKey>> {
        let lock = self.inner.workspaces.check_lock(&step.transport.common_dir);
        let _guard = lock.lock().await;
        let Some((scan, policy)) = self
            .prepare_integration_scan(
                step,
                range,
                publication_text,
                previous.passed.take().map(|(_, scan)| scan),
            )
            .await
        else {
            return Ok(None);
        };
        let id = step.id.clone();
        let scope = self
            .read_snapshot(move |store| store.integration_scan_scope(&id))
            .await?;
        // Reuse only the preparation. Store still verifies scope, unresolved
        // custody and the exact clean receipt for every Step.
        if self.run_task_scan(&scope, &scan, policy, shutdown).await?
            != Some(SecretScanOutcome::Passed)
        {
            return Ok(None);
        }
        let key = scan.key.clone();
        if let Some(text) = publication_text {
            previous.passed = Some((text.clone(), scan));
        }
        Ok(Some(key))
    }

    async fn reconcile_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        match PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await {
            Ok(git) => self.read_publication(step, &git, step.access_unknown).await,
            Err(_) if *shutdown.borrow() => Ok(()),
            Err(error) if error.failure_where.as_deref() == Some("publication.target.helper") => {
                self.finish_publication(step, IntegrationOutcome::AccessUnknown, None, false)
                    .await
            }
            Err(_) => {
                self.finish_publication(step, IntegrationOutcome::OriginUnreadable, None, false)
                    .await
            }
        }
    }

    async fn defer_unsent_publication(
        &self,
        step: &TaskIntegrationStep,
        error: Error,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        if *shutdown.borrow() {
            return Ok(());
        }
        let location = error.failure_where.as_deref();
        if location == Some("publication.admission.refresh_ci") {
            // A fresh exact observation is required again before sending.
            return Ok(());
        }
        if location == Some("publication.admission.scope") && !step.origin_wait_expired {
            return self
                .finish_publication(step, IntegrationOutcome::Rejected, None, true)
                .await;
        }
        let error = self.publication_error(&step.id, error);
        let Some(reason) = publication_wait_reason(&error) else {
            // Keep the exact journal phase. Recovery will re-read custody and
            // admission on its next readback, including a send that raced us.
            return Ok(());
        };
        let remote = matches!(
            reason,
            "integration_target_access" | "integration_origin_unreadable"
        );
        let events = if remote {
            self.inner
                .store
                .wait_for_integration_origin(&step.id, reason)
                .await?
        } else {
            self.inner
                .store
                .hold_unsent_publication(&step.id, reason, &error)
                .await?
        };
        self.publish_locked(&events);
        if !remote && !events.is_empty() {
            self.cleanup_publication_view(&step.id);
        }
        Ok(())
    }

    async fn read_publication(
        &self,
        step: &TaskIntegrationStep,
        git: &PublicationGit,
        access_reported: bool,
    ) -> Result<()> {
        use IntegrationOutcome::*;
        let new_oid = outgoing_oid(step)?;
        // Old-tip evidence must be collected after sender custody closes. For
        // network remotes an armed sender may also have left a remote request.
        let gone = sender_closed(
            &step.id,
            step.sender_boot.as_deref().unwrap_or_default(),
            step.sender_armed,
            step.sender_process.as_ref(),
        )
        .unwrap_or(false);
        let absence_proven = gone && (!step.sender_started || git.local_endpoint());
        let (outcome, observed) = match git.tip().await {
            Ok(Some(tip)) if tip == step.candidate.base => {
                (if absence_proven { NotSent } else { Unknown }, Some(tip))
            }
            Ok(Some(tip)) => match git.reachability(new_oid, &tip).await {
                Ok((observed, true)) => (Published, Some(observed)),
                Ok((observed, false)) if observed == step.candidate.base && absence_proven => {
                    (NotSent, Some(observed))
                }
                // The push carries a lease on the frozen base. Once main has
                // moved to another tip without the candidate, that lease can
                // never match again (main is never rewound), so the send is
                // final once the sender has exited: re-check the candidate on
                // the new main.
                Ok((observed, false)) if observed != step.candidate.base && gone => {
                    (LeaseLost, Some(observed))
                }
                Ok((observed, false)) => (Unknown, Some(observed)),
                Err(error) if error.code == ErrorCode::AuthenticationFailed => {
                    (AccessUnknown, None)
                }
                Err(_) => (OriginUnreadable, None),
            },
            Ok(None) => (Unknown, None),
            Err(error) if error.code == ErrorCode::AuthenticationFailed => (AccessUnknown, None),
            Err(_) => (OriginUnreadable, None),
        };
        let outcome = if access_reported && matches!(outcome, Unknown | OriginUnreadable) {
            AccessUnknown
        } else {
            outcome
        };
        self.finish_publication(step, outcome, observed.as_deref(), gone)
            .await
    }

    async fn finish_publication(
        &self,
        step: &TaskIntegrationStep,
        outcome: IntegrationOutcome,
        observed: Option<&str>,
        sender_gone: bool,
    ) -> Result<()> {
        let events = self
            .inner
            .store
            .settle_task_integration(&step.id, outcome, observed, None)
            .await?;
        self.publish_locked(&events);
        if !matches!(
            outcome,
            IntegrationOutcome::Unknown
                | IntegrationOutcome::OriginUnreadable
                | IntegrationOutcome::AccessUnknown
        ) && sender_gone
        {
            self.cleanup_publication_view(&step.id);
        }
        Ok(())
    }

    fn cleanup_publication_view(&self, id: &str) {
        crate::git_actions::task_publication::cleanup(&self.inner.data_root, id);
    }
}

fn outgoing_oid(step: &TaskIntegrationStep) -> Result<&str> {
    step.new_oid.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Publication journal is missing the outgoing OID",
        )
    })
}

// None leaves the current head or Step eligible for controller readback.
fn publication_wait_reason(error: &Error) -> Option<&'static str> {
    Some(match error.failure_where.as_deref() {
        // Remote waits retain their automatic probe without blocking the Task.
        _ if error.code == ErrorCode::AuthenticationFailed => "integration_target_access",
        Some("publication.origin.read" | "publication.hardened.unreadable") => {
            "integration_origin_unreadable"
        }
        _ if error.code.is_transient() || error.code.is_stale() => return None,
        Some("publication.admission.workflow") => "integration_workflow_changed",
        Some("publication.admission.ci_configuration" | "publication.admission.external_ci") => {
            "integration_ci_configuration"
        }
        Some("publication.admission.ci_hardened") => "integration_ci_hardened",
        Some("publication.hardened.target") => "integration_hardened_target",
        Some("publication.hardened.forge_steps") => "integration_hardened_forge_steps",
        Some("publication.hardened.credential") => "integration_hardened_credential",
        Some("publication.hardened.scope") => "integration_hardened_scope",
        Some("publication.hardened.os") => "integration_hardened_os",
        Some("publication.hardened.network") => "integration_hardened_network",
        Some("publication.hardened.merge") => "integration_hardened_merge",
        Some("publication.hardened.visibility") => "integration_hardened_visibility",
        Some("publication.hardened.bypass") => "integration_hardened_bypass",
        Some("publication.hardened.policy") => "integration_hardened_policy",
        // A successful remote read with no advertised main is a definite
        // target error. Only a failed read has publication.origin.read.
        Some(
            "publication.admission.registration"
            | "publication.target.ref"
            | "publication.target.registration"
            | "publication.target.configuration"
            | "publication.target.helper",
        ) => "integration_target_configuration",
        _ => "integration_preflight",
    })
}

#[cfg(test)]
mod rebuild_continuation_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn continuation_requires_the_exact_committed_no_review_rebuild() {
        let rebuild = IntegrationRebuildInput {
            base: "base".into(),
            tree: "tree".into(),
            commit: "commit".into(),
            original_patch: None,
            rebuilt_patch: None,
        };
        let event = eliot_core::Event {
            seq: 1,
            ts: 1,
            kind: "task.step_rebased".into(),
            agent: None,
            subject: None,
            generation: None,
            source: "daemon".into(),
            native_id: None,
            cause: None,
            data: json!({
                "review_required": false, "step_id": "step", "task_id": "task",
                "base": "base", "tree": "tree", "commit": "commit"
            }),
        };
        let matches =
            |event: &eliot_core::Event| committed_rebuild_for(event, "step", "task", &rebuild);
        assert!(matches(&event));
        for (field, value) in [
            ("review_required", json!(true)),
            ("review_required", json!(null)),
            ("step_id", json!("other-step")),
            ("task_id", json!("other-task")),
            ("base", json!("other-base")),
            ("tree", json!("other-tree")),
            ("commit", json!("other-commit")),
        ] {
            let mut stale = event.clone();
            stale.data[field] = value;
            assert!(!matches(&stale));
        }
        let mut untrusted = event;
        untrusted.source = "fixture".into();
        assert!(!matches(&untrusted));
    }

    #[test]
    fn continuation_stops_on_shutdown_value_or_closed_sender() {
        let (tx, rx) = watch::channel(false);
        assert!(!publication_stopping(&rx));
        tx.send(true).unwrap();
        assert!(publication_stopping(&rx));
        let (tx, rx) = watch::channel(false);
        drop(tx);
        assert!(publication_stopping(&rx));
    }
}

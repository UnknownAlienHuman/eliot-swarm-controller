//! Drives the repository publication journal from committed Task state.

use super::task_checks::{CheckPhase, FrozenCheckInput};
use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit, PushReply};
use crate::git_integration::{
    IntegrationLease, PreparedSecretScan, boot_id, prepare_secret_scan_bound, sender_closed,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{
    IntegrationOutcome, IntegrationPhase, IntegrationRebuildInput, SecretScanOutcome,
    SecretScanWork, TaskCheckStep, TaskExternalCiWork, TaskForgeIntent, TaskForgeOutcome,
    TaskIntegrationStep, TaskPublicationCandidate, TaskPublicationText, TaskPublicationWork,
    TaskPushAdmission, TaskPushTarget,
};
use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinSet,
    time::Instant,
};
use ulid::Ulid;

const MAX_REPOSITORIES: usize = 8;
const RECHECK_INTERVAL: Duration = Duration::from_secs(5);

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
    Released,
    NextStep(String),
    RebuiltReady,
}

enum PublicationExit {
    NoProof,
    Unadmitted,
    Released(String),
}

impl PublicationExit {
    fn after_step(step: Option<String>) -> Self {
        step.map_or(Self::NoProof, Self::Released)
    }
}

struct PublicationSlot {
    recovering: bool,
    approved_merge_wake: Option<Box<eliot_core::Event>>,
    fifo_wake: bool,
    allow_unprompted_fifo: bool,
}

struct SaturatedWake {
    event: eliot_core::Event,
    // Only the exact dispatched Step identity can consume a retained approval.
    merge_step: Option<String>,
}

fn take_saturated_wake(
    pending: &mut Option<SaturatedWake>,
    running: usize,
    periodic_due: bool,
) -> Option<SaturatedWake> {
    pending.take_if(|_| running < MAX_REPOSITORIES && !periodic_due)
}

fn consume_dispatched_merge_wake(pending: &mut Option<SaturatedWake>, work: &TaskPublicationWork) {
    if let TaskPublicationWork::Step { id, .. } | TaskPublicationWork::ApprovedMerge { id, .. } =
        work
    {
        let _ = pending.take_if(|wake| wake.merge_step.as_ref() == Some(id));
    }
}

// The caller has just re-read the exact Store Gate; this only chooses its slot.
fn place_approved_merge_wake(
    running: &mut HashMap<String, PublicationSlot>,
    pending: &mut Option<SaturatedWake>,
    work: TaskPublicationWork,
    fresh: bool,
) -> Option<TaskPublicationWork> {
    let TaskPublicationWork::ApprovedMerge {
        id,
        common_dir,
        event,
    } = work
    else {
        return None;
    };
    if let Some(slot) = running.get_mut(&common_dir) {
        if fresh {
            slot.approved_merge_wake = Some(event);
        }
        return None;
    }
    if running.len() >= MAX_REPOSITORIES {
        *pending = Some(SaturatedWake {
            event: *event,
            merge_step: Some(id),
        });
        return None;
    }
    let work = TaskPublicationWork::ApprovedMerge {
        id,
        common_dir,
        event,
    };
    consume_dispatched_merge_wake(pending, &work);
    Some(work)
}

fn candidate_wake_slot(running: &mut HashMap<String, PublicationSlot>, repository: &str) -> bool {
    if let Some(slot) = running.get_mut(repository) {
        slot.fifo_wake = true;
        return false;
    }
    true
}

type PublicationHint = (TaskPublicationCandidate, i64);

impl Router {
    pub(crate) const TASK_PUBLICATION: &str = "task_publication";

    pub(crate) async fn run_task_publication(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut workers = JoinSet::new();
        let mut running: HashMap<String, PublicationSlot> = HashMap::new();
        let mut last_repository = None;
        let mut last_recovery_repository = None;
        let mut next_check = Instant::now();
        let mut events = self.inner.bus.subscribe();
        let mut events_open = true;
        // Saturation can defer one durable hint, not cached work or a new queue.
        let mut saturated_wake = None;
        self.note_worker_task_running(Self::TASK_PUBLICATION);
        let recovered = self
            .inner
            .store
            .lock()
            .await
            .recover_held_rebuilds(now_ms())?;
        self.publish_locked(&recovered);
        while !*shutdown.borrow() {
            // Don't let a steady stream of deferred candidates steal every
            // vacancy from the periodic scan (including origin recovery).
            if let Some(wake) = take_saturated_wake(
                &mut saturated_wake,
                running.len(),
                Instant::now() >= next_check,
            ) {
                self.admit_publication_wake(
                    wake.event,
                    false,
                    &mut saturated_wake,
                    &shutdown,
                    &mut workers,
                    &mut running,
                )
                .await;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                Some(joined) = workers.join_next(), if !workers.is_empty() => {
                    let (repository, exit) = joined.map_err(|_| {
                        Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
                    })?;
                    let Some(slot) = running.remove(&repository) else {
                        continue;
                    };
                    if publication_stopping(&shutdown) {
                        continue;
                    }
                    if let Some(event) = slot.approved_merge_wake
                        && let Ok(Some(work)) = self.approved_merge_work(event).await
                        && work.repository_and_recovery().0 == repository
                        && !publication_stopping(&shutdown)
                    {
                        consume_dispatched_merge_wake(&mut saturated_wake, &work);
                        self.spawn_publication_work(work, None, true, &shutdown, &mut workers, &mut running);
                        continue;
                    }
                    if slot.recovering {
                        continue;
                    }
                    let released = match exit {
                        PublicationExit::Released(step) if slot.allow_unprompted_fifo || slot.fifo_wake => Some(step),
                        PublicationExit::Unadmitted if slot.fifo_wake => None,
                        _ => continue,
                    };
                    let next = {
                        let store = self.inner.store.lock().await;
                        match released {
                            Some(step) => store.publication_after_released_step(&repository, &step),
                            None => store.publication_after_unadmitted_wake(&repository),
                        }
                    };
                    match next {
                        Ok(Some((project_id, candidate, ticket))) if !publication_stopping(&shutdown) => {
                            let work = TaskPublicationWork::Candidate {
                                task_id: candidate.author.task.clone(),
                                project_id,
                                common_dir: repository,
                            };
                            // A second head needs a new committed hint, not just another join.
                            self.spawn_publication_work(work, Some((candidate, ticket)), false,
                                &shutdown, &mut workers, &mut running);
                        }
                        Err(error) => crate::logging::record(
                            &self.secret_policy_snapshot(),
                            "task.publication_failed",
                            &[("operation", &repository)],
                            Some(&error),
                        ),
                        _ => {}
                    }
                }
                received = events.recv(), if events_open => match received {
                    Ok(event) if matches!(
                        event.kind.as_str(),
                        "task.review_accepted" | "task.checks_green" | "task.owner_resumed" | "task.gate_approved"
                    ) && event.source == "daemon" && !publication_stopping(&shutdown) => {
                        self.admit_publication_wake(
                            event, true, &mut saturated_wake, &shutdown, &mut workers, &mut running,
                        ).await;
                    }
                    Err(broadcast::error::RecvError::Closed) => events_open = false,
                    _ => {}
                },
                () = tokio::time::sleep_until(next_check) => {
                    self.schedule_publication(
                        &shutdown, &mut workers, &mut running, &mut last_repository,
                        &mut last_recovery_repository, &mut saturated_wake,
                    ).await?;
                    next_check = Instant::now() + RECHECK_INTERVAL;
                }
            }
        }
        while let Some(result) = workers.join_next().await {
            result.map_err(|_| {
                Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
            })?;
        }
        Ok(())
    }

    async fn admit_publication_wake(
        &self,
        event: eliot_core::Event,
        fresh: bool,
        saturated_wake: &mut Option<SaturatedWake>,
        shutdown: &watch::Receiver<bool>,
        workers: &mut JoinSet<(String, PublicationExit)>,
        running: &mut HashMap<String, PublicationSlot>,
    ) {
        if publication_stopping(shutdown) {
            return;
        }
        if event.kind == "task.gate_approved" {
            let Ok(Some(work)) = self.approved_merge_work(Box::new(event)).await else {
                return;
            };
            if publication_stopping(shutdown) {
                return;
            }
            if let Some(work) = place_approved_merge_wake(running, saturated_wake, work, fresh) {
                self.spawn_publication_work(work, None, true, shutdown, workers, running);
            }
            return;
        }
        let work = self
            .inner
            .store
            .lock()
            .await
            .publication_wake_work(&event, |repository| {
                candidate_wake_slot(running, repository)
            });
        if let Ok(Some((work, candidate, ticket))) = work
            && !publication_stopping(shutdown)
        {
            if running.len() >= MAX_REPOSITORIES {
                // Only an eligible FIFO head can replace a retained hint.
                // Re-read its proof on release; do not cache the work.
                *saturated_wake = Some(SaturatedWake {
                    event,
                    merge_step: None,
                });
                return;
            }
            self.spawn_publication_work(
                work,
                Some((candidate, ticket)),
                true,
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
        let store = self.inner.store.lock().await;
        let Some((id, _)) = store.approved_merge_gate_wake_step(&event)? else {
            return Ok(None);
        };
        let step = store.integration_step(&id)?;
        Ok(Some(TaskPublicationWork::ApprovedMerge {
            id,
            common_dir: step.transport.common_dir,
            event,
        }))
    }

    async fn schedule_publication(
        &self,
        shutdown: &watch::Receiver<bool>,
        workers: &mut JoinSet<(String, PublicationExit)>,
        running: &mut HashMap<String, PublicationSlot>,
        last_repository: &mut Option<String>,
        last_recovery_repository: &mut Option<String>,
        saturated_wake: &mut Option<SaturatedWake>,
    ) -> Result<()> {
        let (recovery, work) = {
            let mut store = self.inner.store.lock().await;
            let now = now_ms();
            let events = store.release_expired_integration_review_reservations(now)?;
            self.publish_locked(&events);
            // One expired-origin probe can make progress under load while
            // leaving the other slots available for regular publication.
            let recovery = if running.values().any(|slot| slot.recovering) {
                None
            } else {
                store.expired_origin_step(now, last_recovery_repository.as_deref())?
            };
            (
                recovery,
                store.task_publication_work(last_repository.as_deref())?,
            )
        };
        for work in recovery.into_iter().chain(work) {
            if publication_stopping(shutdown) || running.len() >= MAX_REPOSITORIES {
                break;
            }
            let (repository, recovering) = work.repository_and_recovery();
            // Rotation must advance even if this Step cannot be decoded or its
            // repository already has a worker.
            if recovering {
                *last_recovery_repository = Some(repository.to_owned());
            }
            if running.contains_key(repository) {
                continue;
            }
            // Move past every regular dispatch, including a Step that only
            // checks a blocker. The reserved origin probe is outside the rotation.
            if !recovering {
                *last_repository = Some(repository.to_owned());
            }
            // This worker now owns the exact Step, even if it makes no progress.
            consume_dispatched_merge_wake(saturated_wake, &work);
            self.spawn_publication_work(work, None, true, shutdown, workers, running);
        }
        Ok(())
    }

    fn spawn_publication_work(
        &self,
        work: TaskPublicationWork,
        hint: Option<PublicationHint>,
        allow_unprompted_fifo: bool,
        shutdown: &watch::Receiver<bool>,
        workers: &mut JoinSet<(String, PublicationExit)>,
        running: &mut HashMap<String, PublicationSlot>,
    ) {
        let (repository, recovering) = work.repository_and_recovery();
        let repository = repository.to_owned();
        running.insert(
            repository.clone(),
            PublicationSlot {
                recovering,
                approved_merge_wake: None,
                fifo_wake: false,
                allow_unprompted_fifo,
            },
        );
        let router = self.clone();
        let shutdown = shutdown.clone();
        workers.spawn(async move {
            let (id, result) = match work {
                TaskPublicationWork::ApprovedMerge { id, event, .. } => {
                    let result = router
                        .resume_approved_merge(&id, &repository, &event, shutdown.clone())
                        .await;
                    (id, result.map(PublicationExit::after_step))
                }
                TaskPublicationWork::Step { id, .. } => {
                    let step = router.inner.store.lock().await.integration_step(&id);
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
                    // Keep the repository's journal fence. A failed operation
                    // must not drop publication workers for other repositories.
                    crate::logging::record(
                        &router.secret_policy_snapshot(),
                        "task.publication_failed",
                        &[("operation", &id)],
                        Some(&error),
                    );
                    PublicationExit::NoProof
                }
            };
            (repository, exit)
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
        let (step, scan) = {
            let store = self.inner.store.lock().await;
            let Some((current, scan)) = store.approved_merge_gate_wake_step(event)? else {
                return Ok(None);
            };
            if current != id {
                return Ok(None);
            }
            (store.integration_step(id)?, scan)
        };
        if step.transport.common_dir != repository
            || step.origin_wait_expired
            || step.phase != IntegrationPhase::PushPlanned
            || publication_stopping(&shutdown)
        {
            return Ok(None);
        }
        self.send_publication(&step, shutdown, Some((decision, &scan)))
            .await?;
        Ok(Some(step.id))
    }

    async fn advance_scheduled_publication(
        &self,
        step: TaskIntegrationStep,
        repository: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationExit> {
        let ticket = if step.rebuild.is_some() {
            self.inner
                .store
                .lock()
                .await
                .integration_rebuild_ticket(&step)?
                .map(|ticket| (step.id.clone(), ticket))
        } else {
            None
        };
        let (rebuilt_ready, possibly_released_step) =
            self.advance_publication(step, shutdown.clone()).await?;
        if let Some((id, ticket)) = ticket
            && rebuilt_ready
            && !publication_stopping(&shutdown)
        {
            let next = self
                .inner
                .store
                .lock()
                .await
                .publication_after_rebuild(&id, repository, ticket)?;
            if let Some((project, candidate)) = next
                && !publication_stopping(&shutdown)
            {
                let task = candidate.author.task.clone();
                // One continuation keeps this repository's running slot. The
                // ordinary preflight re-verifies the Candidate and that ticket
                // before writing a new Step.
                return self
                    .start_publication(
                        &task,
                        &project,
                        repository,
                        Some(candidate),
                        Some(ticket),
                        shutdown,
                    )
                    .await;
            }
        }
        Ok(PublicationExit::after_step(possibly_released_step))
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
        let candidate = match self.inner.store.lock().await.integration_candidate(task) {
            Ok(candidate) => candidate,
            Err(error) if publication_preflight_wait(&error) => {
                return Ok(PublicationExit::Unadmitted);
            }
            Err(error) => return Err(error),
        };
        if hinted.is_some_and(|hinted| hinted != candidate) {
            return Ok(PublicationExit::Unadmitted);
        }
        match self
            .prepare_publication(&candidate, project, repository, wake_ticket, &shutdown)
            .await
        {
            Ok(Some(step)) => self
                .advance_publication(step, shutdown)
                .await
                .map(|(_, step)| PublicationExit::after_step(step)),
            Ok(None) => Ok(PublicationExit::Unadmitted),
            // An old hint cannot record a wait. An error may also have come
            // from decoding a Step after commit, so it is not no-effect proof.
            Err(error) if wake_ticket.is_some() && publication_preflight_wait(&error) => {
                Ok(PublicationExit::NoProof)
            }
            Err(error) if publication_preflight_wait(&error) => self
                .inner
                .store
                .lock()
                .await
                .wait_for_publication_preflight(
                    &candidate,
                    publication_wait_reason(&error),
                    now_ms(),
                )
                .map(|()| PublicationExit::NoProof),
            Err(error) => Err(error),
        }
    }

    async fn prepare_publication(
        &self,
        candidate: &TaskPublicationCandidate,
        project: &str,
        repository: &str,
        wake_ticket: Option<i64>,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<TaskIntegrationStep>> {
        let registration = {
            let store = self.inner.store.lock().await;
            let registration = store
                .get_project_registration("owner", project)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Publication Project is unavailable")
                        .with_where("publication.target.registration")
                })?;
            if registration.repo_common_dir != repository {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "Publication Project changed repository before preflight",
                )
                .with_where("publication.target.registration"));
            }
            registration
        };
        crate::project_registration::verify_project_registration(
            &self.inner.data_root,
            &registration,
        )
        .await
        .map_err(|error| error.with_where("publication.target.registration"))?;
        let transport = task_publication::freeze(&registration, &candidate.base).await?;
        let id = Ulid::generate().to_string();
        let mut store = self.inner.store.lock().await;
        if publication_stopping(shutdown) {
            return Ok(None);
        }
        let Some(event) =
            store.plan_task_integration(&id, candidate, &transport, wake_ticket, now_ms())?
        else {
            return Ok(None);
        };
        self.publish_locked(&[event]);
        store.integration_step(&id).map(Some)
    }

    async fn advance_publication(
        &self,
        mut step: TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(bool, Option<String>)> {
        // At most merge test -> squash -> branch -> PR -> main push.
        // Each handoff stays within the same repository worker and frozen Candidate.
        const MAX_IMMEDIATE_HANDOFFS: usize = 4;
        for handoffs in 0..=MAX_IMMEDIATE_HANDOFFS {
            if handoffs != 0 && publication_stopping(&shutdown) {
                break;
            }
            let id = match self
                .advance_publication_step(&step, shutdown.clone())
                .await?
            {
                PublicationProgress::NextStep(id) => id,
                PublicationProgress::RebuiltReady => return Ok((true, None)),
                PublicationProgress::Released => return Ok((false, Some(step.id))),
                PublicationProgress::Idle => {
                    return Ok((
                        false,
                        matches!(
                            step.phase,
                            IntegrationPhase::PushPlanned
                                | IntegrationPhase::PushSending
                                | IntegrationPhase::PushUnknown
                        )
                        .then_some(step.id),
                    ));
                }
            };
            if handoffs == MAX_IMMEDIATE_HANDOFFS || publication_stopping(&shutdown) {
                break;
            }
            let next = match self.inner.store.lock().await.integration_step(&id) {
                Ok(next) => next,
                Err(error)
                    if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) =>
                {
                    break;
                }
                Err(error) => return Err(error),
            };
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
                        IntegrationPhase::PrPlanned | IntegrationPhase::PushPlanned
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
        Ok((false, None))
    }

    async fn advance_publication_step(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        use IntegrationPhase::*;
        if !step.phase.effect_pending() {
            let events = self
                .inner
                .store
                .lock()
                .await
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
            let target = self
                .inner
                .store
                .lock()
                .await
                .verify_integration_target(step);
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
                    let events = self.inner.store.lock().await.finish_unsent_origin_wait(
                        &step.id,
                        &tip,
                        now_ms(),
                    )?;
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
                    .inner
                    .store
                    .lock()
                    .await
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
                        .lock()
                        .await
                        .integration_squash_text_inputs(&step.id)?;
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
                            .inner
                            .store
                            .lock()
                            .await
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
            PushPlanned => self.send_publication(step, shutdown, None).await?,
            PushSending | PushUnknown => self.reconcile_publication(step, shutdown).await?,
            BranchPlanned | BranchSending | BranchUnknown => {
                return self.drive_branch_publication(step, shutdown).await;
            }
            PrPlanned | PrSending | PrUnknown => {
                return self.drive_pr_publication(step, shutdown).await;
            }
        }
        Ok(PublicationProgress::Idle)
    }

    async fn drive_merge_test(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        match self.prepare_or_check_rebuild(step, shutdown.clone()).await {
            Ok(successor) => Ok(successor),
            Err(error) => self
                .defer_unsent_publication(step, error, &shutdown)
                .await
                .map(|()| PublicationProgress::Idle),
        }
    }

    async fn prepare_or_check_rebuild(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        if let Some(rebuild) = &step.rebuild {
            let work = self
                .inner
                .store
                .lock()
                .await
                .integration_check_work(&step.id)?;
            return Ok(
                if self
                    .drive_rebuild_checks(step, rebuild, work, shutdown)
                    .await?
                {
                    PublicationProgress::RebuiltReady
                } else {
                    PublicationProgress::Idle
                },
            );
        }
        if let Some(detail) = self
            .disk_reserve_blocker(Some(std::path::Path::new(
                &step.transport.canonical_checkout,
            )))
            .await?
        {
            return Err(Error::new(ErrorCode::InsufficientDiskSpace, detail));
        }
        self.inner
            .store
            .lock()
            .await
            .begin_integration_preparation(&step.id, now_ms())?;
        let mut git = PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await?;
        let before = git.qualify_target().await?;
        let base = if step.candidate.base == before {
            before
        } else {
            git.fetch_tip().await?
        };
        if step.candidate.base == base {
            let next = Ulid::generate().to_string();
            let (events, successor) = self
                .inner
                .store
                .lock()
                .await
                .record_integration_current_base(&step.id, &next, &base, now_ms())?;
            self.publish_locked(&events);
            self.cleanup_publication_view(&step.id);
            return Ok(successor.map_or(PublicationProgress::Idle, PublicationProgress::NextStep));
        }
        let Some(rebuild) = git.rebuild(step, &base).await? else {
            self.finish_publication(step, IntegrationOutcome::Rejected, Some(&base), true)
                .await?;
            return Ok(PublicationProgress::Idle);
        };
        let (definition, frozen_check_inputs) = {
            let store = self.inner.store.lock().await;
            let (_, definition) = store.task_definition(&step.candidate.author.task)?;
            let frozen_check_inputs =
                store.task_launch_check_inputs(&step.candidate.author.task)?;
            (definition, frozen_check_inputs)
        };
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == definition.project_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "The Task project is no longer configured",
                )
            })?;
        let paths = git.rebuilt_paths(&rebuild).await?;
        if super::goal_scope::task_result_finding(
            &paths,
            &definition.scope,
            project.policy.as_ref(),
            frozen_check_inputs.as_deref(),
        )
        .is_some()
        {
            self.finish_publication(step, IntegrationOutcome::Rejected, Some(&base), true)
                .await?;
            return Ok(PublicationProgress::Idle);
        }
        let (prepared, work) = {
            let mut store = self.inner.store.lock().await;
            let events = store.record_integration_rebuild(&step.id, rebuild, now_ms())?;
            self.publish_locked(&events);
            if publication_stopping(&shutdown)
                || !events.iter().any(|event| {
                    event.kind == "task.integration_rebuild_prepared"
                        && event.source == "daemon"
                        && event.data["task_id"].as_str()
                            == Some(step.candidate.author.task.as_str())
                        && event.data["step_id"].as_str() == Some(step.id.as_str())
                })
            {
                return Ok(PublicationProgress::Idle);
            }
            let prepared = store.integration_step(&step.id)?;
            if prepared.id != step.id
                || prepared.phase != IntegrationPhase::MergeTestSending
                || prepared.candidate != step.candidate
                || prepared.transport != step.transport
                || prepared.origin_wait_expired
                || prepared.access_unknown
                || prepared.rebuild.is_none()
            {
                return Ok(PublicationProgress::Idle);
            }
            let work = store.integration_check_work(&prepared.id)?;
            (prepared, work)
        };
        // Only the first queued local check can continue here. Finishing a
        // rebuild stays on the scheduler path that retains its FIFO ticket.
        if matches!(&work, TaskCheckStep::Run(run) if !run.running)
            && !publication_stopping(&shutdown)
            && let Some(rebuild) = &prepared.rebuild
        {
            self.drive_rebuild_checks(&prepared, rebuild, work, shutdown)
                .await?;
        }
        Ok(PublicationProgress::Idle)
    }

    async fn drive_rebuild_checks(
        &self,
        step: &TaskIntegrationStep,
        rebuild: &IntegrationRebuildInput,
        mut work: TaskCheckStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        if let TaskCheckStep::Run(run) = &work
            && run.running
        {
            if let Some(outcome) = self.recover_frozen_check(run).await? {
                let (events, _) = self.inner.store.lock().await.settle_integration_check(
                    &step.id,
                    run,
                    outcome,
                    now_ms(),
                )?;
                self.publish_locked(&events);
            }
            return Ok(false);
        }
        // At most one extra ready check on this repository worker turn.
        for allow_followup in [true, false] {
            if publication_stopping(&shutdown) {
                return Ok(false);
            }
            // A retained CheckRun is reconciled first. Starting further work still
            // requires the selected target and publication admissions to be current.
            self.inner
                .store
                .lock()
                .await
                .begin_integration_preparation(&step.id, now_ms())?;
            let Some(scan) = self
                .scan_integration_range(
                    step,
                    &rebuild.base,
                    &rebuild.tree,
                    &rebuild.commit,
                    None,
                    shutdown.clone(),
                )
                .await?
            else {
                return if *shutdown.borrow() {
                    Ok(false)
                } else {
                    self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                        .await
                        .map(|()| false)
                };
            };
            match work {
                TaskCheckStep::Run(mut run) => {
                    let Some(outcome) = self
                        .execute_frozen_check(
                            CheckPhase::Rebuild(&step.id),
                            &mut run,
                            FrozenCheckInput {
                                checkout: &step.transport.canonical_checkout,
                                common_dir: &step.transport.common_dir,
                                base: &rebuild.base,
                                tree: &rebuild.tree,
                                commit: &rebuild.commit,
                            },
                            shutdown.clone(),
                        )
                        .await?
                    else {
                        return Ok(false);
                    };
                    let mut store = self.inner.store.lock().await;
                    let (events, passed) =
                        store.settle_integration_check(&step.id, &run, outcome, now_ms())?;
                    self.publish_locked(&events);
                    if allow_followup && passed && !publication_stopping(&shutdown) {
                        let current = match store.integration_step(&step.id) {
                            Ok(current) => current,
                            Err(error)
                                if matches!(
                                    error.code,
                                    ErrorCode::NotFound | ErrorCode::StaleSubject
                                ) =>
                            {
                                return Ok(false);
                            }
                            Err(error) => return Err(error),
                        };
                        if current.id == step.id
                            && current.phase == IntegrationPhase::MergeTestSending
                            && current.candidate == step.candidate
                            && current.transport == step.transport
                            && !current.origin_wait_expired
                            && !current.access_unknown
                            && current.rebuild.as_ref() == Some(rebuild)
                        {
                            let next = store.integration_check_work(&current.id)?;
                            if matches!(&next, TaskCheckStep::Run(next) if !next.running) {
                                work = next;
                                continue;
                            }
                        }
                    }
                }
                TaskCheckStep::Empty => {
                    let events = self.inner.store.lock().await.finish_integration_rebuild(
                        &step.id,
                        &scan,
                        now_ms(),
                    )?;
                    let rebuilt_ready = events.iter().any(|event| {
                        committed_rebuild_for(event, &step.id, &step.candidate.author.task, rebuild)
                    });
                    self.publish_locked(&events);
                    self.cleanup_publication_view(&step.id);
                    return Ok(rebuilt_ready);
                }
                TaskCheckStep::Rejected(_) => {
                    self.finish_publication(
                        step,
                        IntegrationOutcome::Rejected,
                        Some(&rebuild.base),
                        true,
                    )
                    .await?;
                }
                TaskCheckStep::Missing(detail) => {
                    let detail = self.secret_policy_snapshot().redact_bounded(&detail, 4096);
                    let events = self.inner.store.lock().await.settle_task_integration(
                        &step.id,
                        IntegrationOutcome::Unexpected,
                        Some(&rebuild.base),
                        Some(&detail),
                        now_ms(),
                    )?;
                    self.publish_locked(&events);
                    self.cleanup_publication_view(&step.id);
                }
            }
            break;
        }
        Ok(false)
    }

    async fn send_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        approved_wake: Option<(&str, &eliot_core::api::SecretScanKey)>,
    ) -> Result<()> {
        let expected_merge_decision = approved_wake.map(|(decision, _)| decision);
        if expected_merge_decision.is_none() {
            let refreshed = self
                .inner
                .store
                .lock()
                .await
                .refresh_task_publication_gate(step, now_ms())?;
            self.publish_locked(&refreshed);
        }
        let new_oid = outgoing_oid(step)?;
        let ci_observed_at = if approved_wake.is_some() {
            // Selection required an exact gate with no external CI. If the
            // policy changes now, transactional admission still fails closed.
            None
        } else {
            match self
                .external_ci_preflight(step, new_oid, shutdown.clone())
                .await
            {
                Ok(ExternalCiPreflight::NotRequired) => None,
                Ok(ExternalCiPreflight::Ready(observed_at)) => Some(observed_at),
                Ok(ExternalCiPreflight::Waiting) => return Ok(()),
                Err(error) => {
                    return self
                        .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                        .await;
                }
            }
        };
        let old_oid = &step.candidate.base;
        let (mut git, before) = match self
            .qualify_publication_send(step, new_oid, &shutdown, approved_wake.is_some())
            .await
        {
            Ok(qualified) => qualified,
            Err(error) => {
                return self
                    .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                    .await;
            }
        };
        let text = match git.frozen_publication_text(step).await {
            Ok(text) => text,
            Err(error) => {
                return self
                    .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                    .await;
            }
        };
        let scan = if let Some((_, expected_scan)) = approved_wake {
            let lock = self.inner.workspaces.check_lock(&step.transport.common_dir);
            let _guard = lock.lock().await;
            self.prepare_integration_scan(step, old_oid, &step.candidate.tree, new_oid, Some(&text))
                .await
                .filter(|(scan, _)| scan.key == *expected_scan)
                .map(|(scan, _)| scan.key)
        } else {
            self.scan_integration_range(
                step,
                old_oid,
                &step.candidate.tree,
                new_oid,
                Some(&text),
                shutdown.clone(),
            )
            .await?
        };
        let Some(scan) = scan else {
            return if *shutdown.borrow() || expected_merge_decision.is_some() {
                Ok(())
            } else {
                self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                    .await
            };
        };
        match git.ancestor(old_oid, new_oid).await {
            Ok(true) => {}
            Ok(false) if expected_merge_decision.is_some() => return Ok(()),
            Ok(false) => {
                return self
                    .finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                    .await;
            }
            Err(error) => {
                return self
                    .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                    .await;
            }
        }
        if &before != old_oid {
            if expected_merge_decision.is_some() {
                return Ok(());
            }
            return self
                .finish_publication(step, IntegrationOutcome::LeaseLost, Some(&before), true)
                .await;
        }
        let owner_mode = self
            .inner
            .store
            .lock()
            .await
            .publication_owner_tree_required()?;
        let origin_tree = if owner_mode {
            match git.commit_tree_oid(&before).await {
                Ok(tree) => Some(tree),
                Err(error) => {
                    return self
                        .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                        .await;
                }
            }
        } else {
            None
        };
        let sender_boot = boot_id()?;
        let committed = {
            let mut store = self.inner.store.lock().await;
            if publication_stopping(&shutdown) {
                return Ok(());
            }
            store.begin_integration_push(
                &step.id,
                TaskPushTarget {
                    transport: &step.transport,
                    old_oid: &before,
                    origin_tree: origin_tree.as_deref(),
                    hardened_receipt: git.hardened_receipt(),
                    expected_merge_decision,
                },
                &scan,
                &sender_boot,
                ci_observed_at,
                now_ms(),
            )
        };
        match committed {
            Ok(TaskPushAdmission::Sending(events)) => self.publish_locked(&events),
            Ok(TaskPushAdmission::Waiting(events)) => {
                self.publish_locked(&events);
                return Ok(());
            }
            Ok(TaskPushAdmission::Settled(events)) => {
                self.publish_locked(&events);
                self.cleanup_publication_view(&step.id);
                return Ok(());
            }
            Err(error) => {
                return self
                    .defer_main_push_preflight(step, error, &shutdown, expected_merge_decision)
                    .await;
            }
        }
        let lease = IntegrationLease::for_task_step(&self.inner.store, &step.id);
        let reply = git
            .push(old_oid, new_oid, lease, self.secret_policy_snapshot())
            .await;
        if matches!(reply, Ok(PushReply::LeaseLost)) {
            let observed = git.tip().await.ok().flatten();
            return self
                .finish_publication(
                    step,
                    IntegrationOutcome::LeaseLost,
                    observed.as_deref(),
                    true,
                )
                .await;
        }
        let current = self.inner.store.lock().await.integration_step(&step.id)?;
        self.read_publication(&current, &git, matches!(reply, Ok(PushReply::AccessDenied)))
            .await
    }

    async fn defer_main_push_preflight(
        &self,
        step: &TaskIntegrationStep,
        error: Error,
        shutdown: &watch::Receiver<bool>,
        expected_merge_decision: Option<&str>,
    ) -> Result<()> {
        if expected_merge_decision.is_some() {
            // This early wake is not permission to settle or rewrite a Step.
            return Ok(());
        }
        self.defer_unsent_publication(step, error, shutdown).await
    }

    async fn external_ci_preflight(
        &self,
        step: &TaskIntegrationStep,
        new_oid: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<ExternalCiPreflight> {
        let work = self
            .inner
            .store
            .lock()
            .await
            .external_ci_work(&step.id, now_ms())?;
        let probe = match work {
            TaskExternalCiWork::NotRequired => return Ok(ExternalCiPreflight::NotRequired),
            TaskExternalCiWork::Waiting => return Ok(ExternalCiPreflight::Waiting),
            TaskExternalCiWork::Probe(probe) => probe,
        };

        let timeout = Duration::from_millis(probe.timeout_ms);
        let deadline = Instant::now() + timeout;
        let policy = self.secret_policy_snapshot();
        let repository_id = if timeout.is_zero() {
            None
        } else {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match task_publication::task_github_repository(
                &probe.github,
                &step.transport.endpoint,
                &step.transport.canonical_checkout,
                &policy,
                remaining,
                shutdown.clone(),
            )
            .await
            {
                Ok(repository_id)
                    if probe
                        .expected_repository_id
                        .is_none_or(|expected| expected == repository_id) =>
                {
                    Some(repository_id)
                }
                _ => None,
            }
        };
        let observations = if repository_id.is_some() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                BTreeMap::new()
            } else {
                task_publication::read_task_external_ci(
                    &probe.github,
                    new_oid,
                    &probe.requirements,
                    &step.transport.canonical_checkout,
                    &policy,
                    remaining,
                    shutdown.clone(),
                )
                .await
            }
        } else {
            BTreeMap::new()
        };
        if *shutdown.borrow() {
            return Ok(ExternalCiPreflight::Waiting);
        }
        let observed_at = self.inner.store.lock().await.record_external_ci(
            &step.id,
            &probe,
            repository_id,
            &observations,
            now_ms(),
        )?;
        Ok(match observed_at {
            Some(observed_at) => ExternalCiPreflight::Ready(observed_at),
            None => ExternalCiPreflight::Waiting,
        })
    }

    async fn drive_branch_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        if !matches!(step.phase, IntegrationPhase::BranchPlanned) {
            let TaskForgeIntent::Branch { head_ref, .. } =
                step.forge.as_ref().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Branch publication intent is missing",
                    )
                })?
            else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Branch publication has the wrong forge intent",
                ));
            };
            let git = match PublicationGit::open(&self.inner.data_root, step, shutdown).await {
                Ok(git) => git,
                Err(_) => return self.settle_forge(step, TaskForgeOutcome::Unreadable).await,
            };
            let new_oid = outgoing_oid(step)?;
            return self
                .reconcile_branch_forge(step, &git, head_ref, new_oid, false)
                .await;
        }
        let new_oid = outgoing_oid(step)?.to_owned();
        let (mut git, observed_main) = match self
            .qualify_publication_send(step, &new_oid, &shutdown, false)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        if observed_main != step.candidate.base {
            return self
                .requalify_moved_publication(step)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let text = match git.frozen_publication_text(step).await {
            Ok(text) => text,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let scan = match self
            .scan_integration_range(
                step,
                &step.candidate.base,
                &step.candidate.tree,
                &new_oid,
                Some(&text),
                shutdown.clone(),
            )
            .await
        {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let Some(scan) = scan else {
            return self
                .finish_unsent_forge_scan(step, &shutdown)
                .await
                .map(|()| PublicationProgress::Idle);
        };
        if !match git.ancestor(&step.candidate.base, &new_oid).await {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        } {
            return self
                .finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let plan = self
            .inner
            .store
            .lock()
            .await
            .integration_branch_plan(&step.id);
        let (head_ref, expected_old) = match plan {
            Ok(plan) => plan,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let observed_branch = match git.branch_tip(&head_ref).await {
            Ok(tip) => tip,
            Err(_) => return self.settle_forge(step, TaskForgeOutcome::Unreadable).await,
        };
        if observed_branch != expected_old {
            return self.settle_forge(step, TaskForgeOutcome::LeaseLost).await;
        }
        let intent = TaskForgeIntent::Branch {
            head_ref: head_ref.clone(),
            old_oid: expected_old.clone(),
        };
        let sender_boot = boot_id()?;
        let committed = self.inner.store.lock().await.begin_integration_forge(
            &step.id,
            &intent,
            &observed_main,
            &scan,
            &sender_boot,
            now_ms(),
        );
        if let Err(error) = committed {
            return self
                .defer_unsent_publication(step, error, &shutdown)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let lease = IntegrationLease::for_task_step(&self.inner.store, &step.id);
        let result = git
            .push_branch(
                &step.candidate.author.task,
                &head_ref,
                expected_old.as_deref(),
                &new_oid,
                lease,
                self.secret_policy_snapshot(),
            )
            .await;
        self.reconcile_branch_forge(
            step,
            &git,
            &head_ref,
            &new_oid,
            matches!(result, Ok(PushReply::LeaseLost)),
        )
        .await
    }

    async fn reconcile_branch_forge(
        &self,
        step: &TaskIntegrationStep,
        git: &PublicationGit,
        head_ref: &str,
        new_oid: &str,
        lease_rejected: bool,
    ) -> Result<PublicationProgress> {
        let current = self.inner.store.lock().await.integration_step(&step.id)?;
        let sender_gone = sender_closed(
            &current.id,
            current.sender_boot.as_deref().unwrap_or_default(),
            current.sender_armed,
            current.sender_process.as_ref(),
        )
        .unwrap_or(false);
        let expected_old = match current.forge.as_ref() {
            Some(TaskForgeIntent::Branch { old_oid, .. }) => old_oid.as_deref(),
            _ => None,
        };
        let settle = |outcome| self.settle_forge(&current, outcome);
        match git.branch_tip(head_ref).await {
            Ok(Some(tip)) => match git.branch_reachability(head_ref, new_oid, &tip).await {
                Ok((observed, true)) => settle(TaskForgeOutcome::BranchPublished(observed)).await,
                Ok((_, false)) if lease_rejected => settle(TaskForgeOutcome::LeaseLost).await,
                Ok((observed, false))
                    if observed == expected_old.unwrap_or_default()
                        && sender_gone
                        && (!current.sender_started || git.local_endpoint()) =>
                {
                    settle(TaskForgeOutcome::NotSent).await
                }
                Ok(_) => settle(TaskForgeOutcome::Unknown).await,
                Err(_) => settle(TaskForgeOutcome::Unreadable).await,
            },
            Ok(None) if lease_rejected => settle(TaskForgeOutcome::LeaseLost).await,
            Ok(None)
                if expected_old.is_none()
                    && sender_gone
                    && (!current.sender_started || git.local_endpoint()) =>
            {
                settle(TaskForgeOutcome::NotSent).await
            }
            Ok(None) => settle(TaskForgeOutcome::Unknown).await,
            Err(_) => settle(TaskForgeOutcome::Unreadable).await,
        }
    }

    async fn drive_pr_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        if !matches!(step.phase, IntegrationPhase::PrPlanned) {
            let TaskForgeIntent::PullRequest { github, intent } =
                step.forge.as_ref().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "PR publication intent is missing",
                    )
                })?
            else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "PR publication has the wrong forge intent",
                ));
            };
            return self
                .reconcile_pr_forge(step, github, intent, shutdown)
                .await;
        }
        let new_oid = outgoing_oid(step)?.to_owned();
        let (git, observed_main) = match self
            .qualify_publication_send(step, &new_oid, &shutdown, false)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        if observed_main != step.candidate.base {
            return self
                .requalify_moved_publication(step)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let text = match git.frozen_publication_text(step).await {
            Ok(text) => text,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let scan = match self
            .scan_integration_range(
                step,
                &step.candidate.base,
                &step.candidate.tree,
                &new_oid,
                Some(&text),
                shutdown.clone(),
            )
            .await
        {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let Some(scan) = scan else {
            return self
                .finish_unsent_forge_scan(step, &shutdown)
                .await
                .map(|()| PublicationProgress::Idle);
        };
        if !match git.ancestor(&step.candidate.base, &new_oid).await {
            Ok(value) => value,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        } {
            return self
                .finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let config = self
            .inner
            .store
            .lock()
            .await
            .integration_pr_config(&step.id);
        let gh = match config {
            Ok(config) => config,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let policy = self.secret_policy_snapshot();
        let repository_id = match task_publication::task_pr_repository(
            &gh,
            &step.transport.endpoint,
            &step.transport.canonical_checkout,
            &policy,
            shutdown.clone(),
        )
        .await
        {
            Ok(id) => id,
            Err(_) => return self.settle_forge(step, TaskForgeOutcome::Unreadable).await,
        };
        let plan = self
            .inner
            .store
            .lock()
            .await
            .integration_pr_plan(&step.id, repository_id, text);
        let intent = match plan {
            Ok(plan) => plan,
            Err(error) => {
                return self
                    .defer_unsent_publication(step, error, &shutdown)
                    .await
                    .map(|()| PublicationProgress::Idle);
            }
        };
        let full_ref = format!("refs/heads/{}", intent.head_ref);
        match git.branch_tip(&full_ref).await {
            Ok(tip) if tip.as_deref() == Some(new_oid.as_str()) => {}
            Ok(_) => return self.settle_forge(step, TaskForgeOutcome::Conflict).await,
            Err(_) => return self.settle_forge(step, TaskForgeOutcome::Unreadable).await,
        }
        let preflight = task_publication::read_task_pr(
            &gh,
            &intent,
            &step.transport.canonical_checkout,
            &policy,
            shutdown.clone(),
        )
        .await;
        let preflight = match preflight {
            Ok(value) => value,
            Err(_) => return self.settle_forge(step, TaskForgeOutcome::Unreadable).await,
        };
        if matches!(preflight, task_publication::TaskPrRead::Match(_))
            || matches!(preflight, task_publication::TaskPrRead::Conflict)
            || matches!(
                (&preflight, &intent.previous),
                (task_publication::TaskPrRead::Prior, None)
                    | (task_publication::TaskPrRead::Absent, Some(_))
            )
        {
            return self.settle_forge(step, TaskForgeOutcome::Conflict).await;
        }
        let forge_intent = TaskForgeIntent::PullRequest {
            github: gh.clone(),
            intent: Box::new(intent.clone()),
        };
        let sender_boot = boot_id()?;
        let committed = self.inner.store.lock().await.begin_integration_forge(
            &step.id,
            &forge_intent,
            &observed_main,
            &scan,
            &sender_boot,
            now_ms(),
        );
        if let Err(error) = committed {
            return self
                .defer_unsent_publication(step, error, &shutdown)
                .await
                .map(|()| PublicationProgress::Idle);
        }
        let lease = IntegrationLease::for_task_step(&self.inner.store, &step.id);
        let _ = task_publication::send_task_pr(
            &gh,
            &intent,
            &step.transport.canonical_checkout,
            &policy,
            shutdown.clone(),
            lease,
        )
        .await;
        self.reconcile_pr_forge(step, &gh, &intent, shutdown).await
    }

    async fn reconcile_pr_forge(
        &self,
        step: &TaskIntegrationStep,
        gh: &eliot_core::api::ProjectGitHubCliView,
        intent: &eliot_store::TaskPrIntent,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        let current = self.inner.store.lock().await.integration_step(&step.id)?;
        let policy = self.secret_policy_snapshot();
        let read = task_publication::read_task_pr(
            gh,
            intent,
            &step.transport.canonical_checkout,
            &policy,
            shutdown,
        )
        .await;
        let outcome = match read {
            Ok(task_publication::TaskPrRead::Match(receipt)) => {
                if self.confirm_pr_sender_closed(&current).await? {
                    TaskForgeOutcome::PrPublished(receipt)
                } else {
                    TaskForgeOutcome::Unknown
                }
            }
            Ok(task_publication::TaskPrRead::Conflict) => TaskForgeOutcome::Conflict,
            Ok(task_publication::TaskPrRead::Prior) | Ok(task_publication::TaskPrRead::Absent)
                if !current.sender_started =>
            {
                TaskForgeOutcome::NotSent
            }
            Ok(task_publication::TaskPrRead::Prior) | Ok(task_publication::TaskPrRead::Absent) => {
                TaskForgeOutcome::Unknown
            }
            Err(_) => TaskForgeOutcome::Unreadable,
        };
        self.settle_forge(&current, outcome).await
    }

    async fn confirm_pr_sender_closed(&self, step: &TaskIntegrationStep) -> Result<bool> {
        if !step.pr_sender_leased {
            // A legacy generic GitHub process never used this Step's named
            // Job, and a cleared marker does not prove its earlier exit.
            return Ok(!step.sender_started && !step.sender_armed && step.sender_process.is_none());
        }
        if !step.sender_armed {
            return Ok(step.sender_process.is_none());
        }
        let Some(boot) = step.sender_boot.as_deref() else {
            return Ok(false);
        };
        if !sender_closed(&step.id, boot, true, step.sender_process.as_ref()).unwrap_or(false) {
            return Ok(false);
        }
        self.inner.store.lock().await.close_observed_pr_sender(
            &step.id,
            boot,
            step.sender_process.as_ref(),
        )
    }

    async fn requalify_moved_publication(&self, step: &TaskIntegrationStep) -> Result<()> {
        let events = self
            .inner
            .store
            .lock()
            .await
            .requalify_unpublished_integration(&step.id, "integration_origin_changed", now_ms())?;
        self.publish_locked(&events);
        self.cleanup_publication_view(&step.id);
        Ok(())
    }

    async fn finish_unsent_forge_scan(
        &self,
        step: &TaskIntegrationStep,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        if *shutdown.borrow() {
            return Ok(());
        }
        self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
            .await
    }

    async fn settle_forge(
        &self,
        step: &TaskIntegrationStep,
        outcome: TaskForgeOutcome,
    ) -> Result<PublicationProgress> {
        let retain_view = matches!(
            &outcome,
            TaskForgeOutcome::Unknown | TaskForgeOutcome::Unreadable | TaskForgeOutcome::Conflict
        );
        let (events, successor) =
            self.inner
                .store
                .lock()
                .await
                .settle_integration_forge(&step.id, outcome, now_ms())?;
        let settled = !events.is_empty();
        self.publish_locked(&events);
        if settled && !retain_view {
            self.cleanup_publication_view(&step.id);
        }
        Ok(successor.map_or(PublicationProgress::Idle, PublicationProgress::NextStep))
    }

    async fn qualify_publication_send(
        &self,
        step: &TaskIntegrationStep,
        new_oid: &str,
        shutdown: &watch::Receiver<bool>,
        existing_view_only: bool,
    ) -> Result<(PublicationGit, String)> {
        let (registration, definition, frozen_check_inputs) = {
            let store = self.inner.store.lock().await;
            store.verify_integration_target(step)?;
            let (_, definition) = store.task_definition(&step.candidate.author.task)?;
            let frozen_check_inputs =
                store.task_launch_check_inputs(&step.candidate.author.task)?;
            let registration = store
                .get_project_registration("owner", &definition.project_id)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Publication Project is unavailable")
                        .with_where("publication.target.registration")
                })?;
            (registration, definition, frozen_check_inputs)
        };
        crate::project_registration::verify_project_registration(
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
        let paths = git.changed_paths(&step.candidate.base, new_oid).await?;
        if super::goal_scope::task_result_finding(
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
        git.qualify_hardened(step.phase, self.secret_policy_snapshot())
            .await?;
        let observed = git.qualify_target().await?;
        Ok((git, observed))
    }

    async fn prepare_integration_scan(
        &self,
        step: &TaskIntegrationStep,
        base: &str,
        tree: &str,
        oid: &str,
        publication_text: Option<&TaskPublicationText>,
    ) -> Option<(PreparedSecretScan, std::sync::Arc<eliot_core::SecretPolicy>)> {
        let mut scan = prepare_secret_scan_bound(
            &step.transport.canonical_checkout,
            Some(&step.transport.common_dir),
            base,
            tree,
            oid,
        )
        .await
        .ok()?;
        let policy = self.secret_policy_snapshot();
        if let Some(text) = publication_text {
            let rendered = format!("{}\n\n{}", text.title, text.description);
            if policy.contains_native_secret(&rendered) {
                return None;
            }
            scan = scan.with_publication_text(rendered.into_bytes());
        }
        Some((scan, policy))
    }

    async fn scan_integration_range(
        &self,
        step: &TaskIntegrationStep,
        base: &str,
        tree: &str,
        oid: &str,
        publication_text: Option<&TaskPublicationText>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<eliot_core::api::SecretScanKey>> {
        let lock = self.inner.workspaces.check_lock(&step.transport.common_dir);
        let _guard = lock.lock().await;
        let Some((scan, policy)) = self
            .prepare_integration_scan(step, base, tree, oid, publication_text)
            .await
        else {
            return Ok(None);
        };
        let scope = self
            .inner
            .store
            .lock()
            .await
            .integration_scan_scope(&step.id)?;
        let attempt_id = Ulid::generate().to_string();
        let work = self.inner.store.lock().await.begin_secret_scan(
            &scope,
            &scan.key,
            &attempt_id,
            now_ms(),
        )?;
        let unfinished = || {
            Error::new(
                ErrorCode::CustodyUnproven,
                "The previous secret scanner has no confirmed process exit",
            )
        };
        let passed = match work {
            Some(SecretScanWork::Settled(outcome)) => outcome == SecretScanOutcome::Passed,
            Some(SecretScanWork::Run(id)) => {
                let outcome = scan
                    .run_with_custody(policy, shutdown, None)
                    .await
                    .ok_or_else(unfinished)?;
                let saved = self.inner.store.lock().await.settle_secret_scan(
                    &scope,
                    &scan.key,
                    &id,
                    outcome,
                    now_ms(),
                )?;
                saved && outcome == SecretScanOutcome::Passed
            }
            Some(SecretScanWork::Interrupted(_)) => return Err(unfinished()),
            None => false,
        };
        Ok(passed.then_some(scan.key))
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
        let reason = publication_wait_reason(&error);
        let location = error.failure_where.as_deref();
        if matches!(
            location,
            Some(
                "publication.admission.external_ci"
                    | "publication.admission.ci_configuration"
                    | "publication.admission.ci_hardened"
            )
        ) {
            return Ok(());
        }
        if location == Some("publication.admission.scope") && !step.origin_wait_expired {
            return self
                .finish_publication(step, IntegrationOutcome::Rejected, None, true)
                .await;
        }
        let refresh = matches!(
            reason,
            "integration_target_configuration" | "integration_workflow_changed"
        ) && location != Some("publication.target.ref");
        let events = if refresh {
            self.inner
                .store
                .lock()
                .await
                .requalify_unpublished_integration(&step.id, reason, now_ms())?
        } else if matches!(
            reason,
            "integration_target_access" | "integration_origin_unreadable"
        ) || location == Some("publication.target.ref")
            || reason.starts_with("integration_hardened_")
        {
            self.inner
                .store
                .lock()
                .await
                .wait_for_integration_origin(&step.id, reason, now_ms())?
        } else if publication_preflight_wait(&error) {
            return self
                .finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                .await;
        } else {
            return Err(error);
        };
        self.publish_locked(&events);
        if refresh {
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
        let events = self.inner.store.lock().await.settle_task_integration(
            &step.id,
            outcome,
            observed,
            None,
            now_ms(),
        )?;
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

fn publication_preflight_wait(error: &Error) -> bool {
    publication_wait_reason(error) != "integration_preflight"
        || matches!(
            error.code,
            ErrorCode::StaleSubject
                | ErrorCode::StaleRevision
                | ErrorCode::Unavailable
                | ErrorCode::NotFound
                | ErrorCode::NotAllowed
                | ErrorCode::Busy
                | ErrorCode::IdentityChanged
                | ErrorCode::SecretInConfig
                | ErrorCode::UnsafeDataDir
                | ErrorCode::UnsafePrivateFile
        )
}

fn publication_wait_reason(error: &Error) -> &'static str {
    match error.failure_where.as_deref() {
        Some("publication.admission.workflow") => "integration_workflow_changed",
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
        Some(location) if location.starts_with("publication.target.") => {
            "integration_target_configuration"
        }
        _ if error.code == ErrorCode::AuthenticationFailed => "integration_target_access",
        _ if error.code == ErrorCode::Unavailable => "integration_origin_unreadable",
        _ => "integration_preflight",
    }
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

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
    NoProof,
    Unadmitted,
    CheckReady(String),
    Rebuilt(String, i64),
    Released(String),
}

impl PublicationExit {
    fn after_step(step: Option<String>) -> Self {
        step.map_or(Self::NoProof, Self::Released)
    }

    fn next_head(
        &self,
        store: &eliot_store::Store,
        repository: &str,
    ) -> Result<Option<PublicationHint>> {
        let next = match self {
            Self::Released(step) => store.publication_after_released_step(repository, step)?,
            Self::Unadmitted => store.publication_after_unadmitted_wake(repository)?,
            Self::Rebuilt(step, ticket) => store
                .publication_after_rebuild(step, repository, *ticket)?
                .map(|(project, candidate)| (project, candidate, *ticket)),
            Self::NoProof | Self::CheckReady(_) => None,
        };
        Ok(next.map(|(_, candidate, ticket)| (candidate, ticket)))
    }
}

#[derive(Default)]
struct PublicationSchedule {
    last_repository: Option<String>,
    last_recovery_repository: Option<String>,
    // Between polls remember only the proof needed to revisit a repository.
    // NoProof keeps unrelated advances from repeating an external probe.
    exits: HashMap<String, PublicationExit>,
    refill: bool,
    recovery_due: bool,
    // Saturation can defer one durable hint. Re-read its proof on admission.
    saturated_wake: Option<SaturatedWake>,
}

struct PublicationSlot {
    recovering: bool,
    approved_merge_wake: Option<Box<eliot_core::Event>>,
    fifo_wake: bool,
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
        let mut schedule = PublicationSchedule::default();
        let mut next_check = Instant::now();
        let mut events = self.inner.bus.subscribe();
        let mut events_open = true;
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
                &mut schedule.saturated_wake,
                running.len(),
                schedule.recovery_due || Instant::now() >= next_check,
            ) {
                self.admit_publication_wake(
                    wake.event,
                    false,
                    &mut schedule.saturated_wake,
                    &shutdown,
                    &mut workers,
                    &mut running,
                )
                .await;
            }
            if schedule.refill && running.len() < MAX_REPOSITORIES && Instant::now() < next_check {
                self.schedule_publication(
                    &shutdown,
                    &mut workers,
                    &mut running,
                    &mut schedule,
                    false,
                )
                .await?;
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
                        consume_dispatched_merge_wake(&mut schedule.saturated_wake, &work);
                        self.spawn_publication_work(work, None, &shutdown, &mut workers, &mut running);
                        continue;
                    }
                    let exit = match exit {
                        _ if slot.recovering => PublicationExit::NoProof,
                        PublicationExit::Unadmitted if !slot.fifo_wake => PublicationExit::NoProof,
                        exit => exit,
                    };
                    schedule.refill |= !matches!(exit, PublicationExit::NoProof);
                    schedule.exits.insert(repository, exit);
                }
                received = events.recv(), if events_open => match received {
                    Ok(event) if matches!(
                        event.kind.as_str(),
                        "task.review_accepted" | "task.checks_green" | "task.owner_resumed" | "task.gate_approved"
                    ) && event.source == "daemon" && !publication_stopping(&shutdown) => {
                        self.admit_publication_wake(
                            event, true, &mut schedule.saturated_wake, &shutdown, &mut workers, &mut running,
                        ).await;
                    }
                    Err(broadcast::error::RecvError::Closed) => events_open = false,
                    _ => {}
                },
                () = tokio::time::sleep_until(next_check) => {
                    self.schedule_publication(
                        &shutdown, &mut workers, &mut running, &mut schedule, true,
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
                self.spawn_publication_work(work, None, shutdown, workers, running);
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
        schedule: &mut PublicationSchedule,
        periodic: bool,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        if periodic {
            schedule.exits.clear();
            let events = store.release_expired_integration_review_reservations(now_ms())?;
            self.publish_locked(&events);
            schedule.recovery_due = !running.values().any(|slot| slot.recovering);
        }
        // Keep a due periodic probe for the next vacancy under sustained load.
        schedule.refill = running.len() >= MAX_REPOSITORIES;
        if schedule.refill {
            return Ok(());
        }
        let mut recovery = if std::mem::take(&mut schedule.recovery_due) {
            store.expired_origin_step(now_ms(), schedule.last_recovery_repository.as_deref())?
        } else {
            None
        };
        let start = schedule.last_repository.clone();
        let mut after = start.clone();
        let mut first = None;
        loop {
            let work = store.task_publication_work(after.as_deref())?;
            if work.is_empty() && recovery.is_none() {
                return Ok(());
            }
            for work in recovery.take().into_iter().chain(work) {
                if publication_stopping(shutdown) {
                    return Ok(());
                }
                let (repository, recovering) = work.repository_and_recovery();
                if recovering {
                    schedule.last_recovery_repository = Some(repository.to_owned());
                } else {
                    // Store pages wrap around. Skip blocked repositories even
                    // across page boundaries, stopping after one full rotation.
                    if first.as_deref() == Some(repository) {
                        return Ok(());
                    }
                    first.get_or_insert_with(|| repository.to_owned());
                    after = Some(repository.to_owned());
                }
                if running.contains_key(repository) {
                    continue;
                }
                if running.len() >= MAX_REPOSITORIES {
                    schedule.refill = true;
                    return Ok(());
                }
                let hint = match schedule.exits.get(repository) {
                    None => None,
                    Some(PublicationExit::NoProof) => continue,
                    Some(PublicationExit::CheckReady(step)) => {
                        if !matches!(&work, TaskPublicationWork::Step { id, .. } if id == step) {
                            continue;
                        }
                        None
                    }
                    Some(exit) => {
                        let TaskPublicationWork::Candidate { task_id, .. } = &work else {
                            continue;
                        };
                        match exit.next_head(&store, repository) {
                            Ok(Some(hint)) if hint.0.author.task == *task_id => Some(hint),
                            Ok(_) => continue,
                            Err(error) => {
                                crate::logging::record(
                                    &self.secret_policy_snapshot(),
                                    "task.publication_failed",
                                    &[("operation", repository)],
                                    Some(&error),
                                );
                                continue;
                            }
                        }
                    }
                };
                if !recovering {
                    schedule.last_repository = Some(repository.to_owned());
                }
                consume_dispatched_merge_wake(&mut schedule.saturated_wake, &work);
                self.spawn_publication_work(work, hint, shutdown, workers, running);
            }
            if after == start {
                return Ok(());
            }
        }
    }

    fn spawn_publication_work(
        &self,
        work: TaskPublicationWork,
        hint: Option<PublicationHint>,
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
            Ok(Some(step)) => {
                self.advance_scheduled_publication(step, repository, shutdown)
                    .await
            }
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

    async fn advance_scheduled_publication(
        &self,
        mut step: TaskIntegrationStep,
        repository: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationExit> {
        let mut scan = PublicationScan::default();
        // Only forward, same-publication phase edges stay in this worker.
        // A new check or rebuilt head competes for a slot through the scheduler.
        while !publication_stopping(&shutdown) {
            let id = match self
                .advance_publication_step(&step, shutdown.clone(), &mut scan)
                .await?
            {
                PublicationProgress::NextStep(id) => id,
                PublicationProgress::CheckReady => return Ok(PublicationExit::CheckReady(step.id)),
                PublicationProgress::RebuiltReady(ticket) => {
                    return Ok(PublicationExit::Rebuilt(step.id, ticket));
                }
                PublicationProgress::Released => return Ok(PublicationExit::Released(step.id)),
                PublicationProgress::Idle => {
                    return Ok(PublicationExit::after_step(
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
            if publication_stopping(&shutdown) {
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
        Ok(PublicationExit::NoProof)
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
            PushPlanned => self.send_publication(step, shutdown, None, scan).await?,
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
        let scope = self
            .inner
            .store
            .lock()
            .await
            .integration_scan_scope(&step.id)?;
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

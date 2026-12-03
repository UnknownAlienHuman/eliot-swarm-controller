//! Drives the repository publication journal from committed Task state.

use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit, PushReply};
use crate::git_integration::{IntegrationLease, boot_id, prepare_secret_scan, sender_closed};
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{
    IntegrationOutcome, IntegrationPhase, SecretScanOutcome, SecretScanWork, TaskIntegrationStep,
};
use std::{collections::HashSet, time::Duration};
use tokio::{sync::watch, task::JoinSet, time::Instant};
use ulid::Ulid;

const MAX_REPOSITORIES: usize = 8;
const RECHECK_INTERVAL: Duration = Duration::from_secs(5);

impl Router {
    pub(crate) const TASK_PUBLICATION: &str = "task_publication";

    pub(crate) async fn run_task_publication(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut workers = JoinSet::new();
        let mut running = HashSet::new();
        let mut next_check = Instant::now();
        self.note_worker_task_running(Self::TASK_PUBLICATION);
        while !*shutdown.borrow() {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                Some(joined) = workers.join_next(), if !workers.is_empty() => {
                    let (repository, result) = joined.map_err(|_| {
                        Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
                    })?;
                    running.remove(&repository);
                    result?;
                }
                () = tokio::time::sleep_until(next_check) => {
                    self.schedule_publication(&shutdown, &mut workers, &mut running).await?;
                    next_check = Instant::now() + RECHECK_INTERVAL;
                }
            }
        }
        while let Some(result) = workers.join_next().await {
            result
                .map_err(|_| {
                    Error::new(ErrorCode::WorkerPanicked, "Task publication worker exited")
                })?
                .1?;
        }
        Ok(())
    }

    async fn schedule_publication(
        &self,
        shutdown: &watch::Receiver<bool>,
        workers: &mut JoinSet<(String, Result<()>)>,
        running: &mut HashSet<String>,
    ) -> Result<()> {
        let (steps, candidates) = {
            let store = self.inner.store.lock().await;
            (store.integration_steps()?, store.integration_candidates()?)
        };
        for step in steps {
            if running.len() >= MAX_REPOSITORIES {
                return Ok(());
            }
            let repository = step.transport.common_dir.clone();
            if !running.insert(repository.clone()) {
                continue;
            }
            let router = self.clone();
            let shutdown = shutdown.clone();
            workers.spawn(async move {
                let result = router.advance_publication(step, shutdown).await;
                (repository, result)
            });
        }
        for (task, project) in candidates {
            if running.len() >= MAX_REPOSITORIES {
                break;
            }
            let plan = self.prepare_publication(&task, &project, running).await;
            match plan {
                Ok(Some(step)) => {
                    let repository = step.transport.common_dir.clone();
                    running.insert(repository.clone());
                    let router = self.clone();
                    let shutdown = shutdown.clone();
                    workers.spawn(async move {
                        let result = router.advance_publication(step, shutdown).await;
                        (repository, result)
                    });
                }
                Ok(None) => {}
                Err(error) if publication_preflight_wait(&error) => {
                    self.inner
                        .store
                        .lock()
                        .await
                        .wait_for_publication_preflight(&task, now_ms())?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn prepare_publication(
        &self,
        task: &str,
        project: &str,
        running: &HashSet<String>,
    ) -> Result<Option<TaskIntegrationStep>> {
        let (candidate, registration) = {
            let store = self.inner.store.lock().await;
            let registration = store
                .get_project_registration("owner", project)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Publication Project is unavailable")
                })?;
            if running.contains(&registration.repo_common_dir) {
                return Ok(None);
            }
            (store.integration_candidate(task)?, registration)
        };
        crate::automation::verify_project_registration(&self.inner.data_root, &registration)
            .await?;
        let transport = task_publication::freeze(&registration, &candidate.base).await?;
        let id = Ulid::new().to_string();
        let mut store = self.inner.store.lock().await;
        let event = store.plan_task_integration(&id, &candidate, &transport, now_ms())?;
        self.publish_locked(&[event]);
        store.integration_step(&id).map(Some)
    }

    async fn advance_publication(
        &self,
        step: TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        use IntegrationPhase::*;
        match step.phase {
            SquashPlanned | SquashSending => {
                let started = self
                    .inner
                    .store
                    .lock()
                    .await
                    .begin_integration_squash(&step.id, now_ms());
                if let Err(error) = started {
                    return if publication_preflight_wait(&error) {
                        self.finish_publication(&step, IntegrationOutcome::Unexpected, None, true)
                            .await
                    } else {
                        Err(error)
                    };
                }
                let result = async {
                    let mut git =
                        PublicationGit::open(&self.inner.data_root, &step, shutdown.clone())
                            .await?;
                    git.squash(&step).await
                }
                .await;
                match result {
                    Ok(new_oid) => {
                        let next = Ulid::new().to_string();
                        self.inner.store.lock().await.record_integration_squash(
                            &step.id,
                            &next,
                            &new_oid,
                            now_ms(),
                        )?;
                        self.cleanup_publication_view(&step.id);
                    }
                    Err(_) if *shutdown.borrow() => {}
                    Err(_) => {
                        self.finish_publication(&step, IntegrationOutcome::Unexpected, None, true)
                            .await?
                    }
                }
            }
            PushPlanned => self.send_publication(&step, shutdown).await?,
            PushSending | PushUnknown => self.reconcile_publication(&step, shutdown).await?,
        }
        Ok(())
    }

    async fn send_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let new_oid = outgoing_oid(step)?;
        let old_oid = &step.candidate.base;
        let mut git =
            match PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await {
                Ok(git) => git,
                Err(_) if *shutdown.borrow() => return Ok(()),
                Err(_) => {
                    return self
                        .finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                        .await;
                }
            };
        let scan = self
            .scan_publication(step, new_oid, shutdown.clone())
            .await?;
        let Some(scan) = scan else {
            return if *shutdown.borrow() {
                Ok(())
            } else {
                self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                    .await
            };
        };
        if !git.ancestor(old_oid, new_oid).await.unwrap_or(false) {
            return if *shutdown.borrow() {
                Ok(())
            } else {
                self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                    .await
            };
        }
        let Ok(before) = git.tip().await else {
            return Ok(());
        };
        if before.as_deref() != Some(old_oid) {
            return self
                .finish_publication(step, IntegrationOutcome::LeaseLost, before.as_deref(), true)
                .await;
        }
        let sender_boot = boot_id()?;
        let committed = self.inner.store.lock().await.begin_integration_push(
            &step.id,
            &scan,
            &sender_boot,
            now_ms(),
        );
        if let Err(error) = committed {
            return if publication_preflight_wait(&error) {
                self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                    .await
            } else {
                Err(error)
            };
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
        self.read_publication(&current, &git).await
    }

    async fn scan_publication(
        &self,
        step: &TaskIntegrationStep,
        oid: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<eliot_core::api::SecretScanKey>> {
        let lock = self.workspace_check_lock(&step.transport.common_dir);
        let _guard = lock.lock().await;
        let Ok(scan) = prepare_secret_scan(
            &step.transport.canonical_checkout,
            &step.candidate.base,
            &step.candidate.tree,
            oid,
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
        let attempt_id = Ulid::new().to_string();
        let work = self.inner.store.lock().await.begin_secret_scan(
            &scope,
            &scan.key,
            &attempt_id,
            now_ms(),
        )?;
        let passed = match work {
            Some(SecretScanWork::Settled(outcome)) => outcome == SecretScanOutcome::Passed,
            Some(SecretScanWork::Run(id)) => {
                let outcome = scan.run(self.secret_policy_snapshot(), shutdown).await;
                let saved = self.inner.store.lock().await.settle_secret_scan(
                    &scope,
                    &scan.key,
                    &id,
                    outcome,
                    now_ms(),
                )?;
                saved && outcome == SecretScanOutcome::Passed
            }
            Some(SecretScanWork::Interrupted(id)) => {
                self.inner.store.lock().await.settle_secret_scan(
                    &scope,
                    &scan.key,
                    &id,
                    SecretScanOutcome::Unavailable,
                    now_ms(),
                )?;
                false
            }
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
            Ok(git) => self.read_publication(step, &git).await,
            Err(_) if *shutdown.borrow() => Ok(()),
            Err(_) => {
                self.finish_publication(step, IntegrationOutcome::Unknown, None, false)
                    .await
            }
        }
    }

    async fn read_publication(
        &self,
        step: &TaskIntegrationStep,
        git: &PublicationGit,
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
                Err(_) => (Unknown, Some(tip)),
            },
            _ => (Unknown, None),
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
        let event = self.inner.store.lock().await.settle_task_integration(
            &step.id,
            outcome,
            observed,
            now_ms(),
        )?;
        if let Some(event) = event {
            self.publish_locked(&[event]);
        }
        if outcome != IntegrationOutcome::Unknown && sender_gone {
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
    matches!(
        error.code,
        ErrorCode::StaleSubject
            | ErrorCode::StaleRevision
            | ErrorCode::Unavailable
            | ErrorCode::NotFound
            | ErrorCode::NotAllowed
            | ErrorCode::Busy
            | ErrorCode::IdentityChanged
    )
}

//! Direct-child completion handling in the existing K69 sweep.

use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_store::{ChildCleanupJob, ChildCleanupOutcome, ChildCleanupState};

const CHILD_CLEANUP_RECHECK_MS: i64 = 60_000;

impl Router {
    pub(super) async fn sweep_child_worktree_cleanup(&self) -> Result<Option<i64>> {
        if !self.child_cleanup_enabled()? {
            return Ok(None);
        }
        let now = now_ms();
        let mut after = None;
        let mut pending = futures_util::stream::FuturesUnordered::new();
        let mut more = true;
        let mut failure = None;
        while more || !pending.is_empty() {
            tokio::select! {
                Some(result) = pending.next(), if !pending.is_empty() => {
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                    }
                }
                () = tokio::task::yield_now(), if more => {
                    match self.inner.store.read(|store| store.child_cleanup_due(now, after.as_ref(), MAX_CLEANUP_ITEMS)) {
                        Ok(jobs) => {
                            more = jobs.len() == MAX_CLEANUP_ITEMS;
                            after = jobs.last().cloned();
                            for job in jobs {
                                pending.push(self.cleanup_due_child(job));
                            }
                        }
                        Err(error) => {
                            more = false;
                            failure.get_or_insert(error);
                        }
                    }
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        // Include deferrals and pending notices written during this pass.
        self.inner.store.read(|store| {
            Ok(store
                .child_cleanup_due(i64::MAX, None, 1)?
                .first()
                .map(|job| job.not_before))
        })
    }

    async fn cleanup_due_child(&self, job: ChildCleanupJob) -> Result<()> {
        self.check_child_cleanup_enabled()?;
        let mut job = self
            .inner
            .store
            .reserve_child_cleanup_ids(&job.child, job.child_generation)
            .await?;
        if job.state == ChildCleanupState::Pending {
            match self.clean_completed_child_worktree(&job).await {
                Ok(()) => {
                    self.inner
                        .store
                        .finish_child_cleanup(
                            &job.child,
                            job.child_generation,
                            ChildCleanupOutcome::Removed,
                            "removed",
                            None,
                        )
                        .await?;
                    return Ok(());
                }
                Err(error) if error.code == ErrorCode::Interrupted => return Err(error),
                Err(error) if error.code == ErrorCode::ChildCleanupRebound => return Ok(()),
                Err(error)
                    if error.code == ErrorCode::Busy
                        && matches!(
                            error.message.as_str(),
                            "worktree has not been quiet for the required removal period"
                                | "worktree cache cleanup is in progress"
                        ) =>
                {
                    self.defer_child_cleanup(&job, &error.message).await?;
                    return Ok(());
                }
                Err(error) => {
                    job.reason = error.code.as_str().to_owned();
                    job.detail = Some(
                        self.secret_policy_snapshot()
                            .redact_bounded(&error.message, 512),
                    );
                    self.inner
                        .store
                        .finish_child_cleanup(
                            &job.child,
                            job.child_generation,
                            ChildCleanupOutcome::Kept,
                            &job.reason,
                            job.detail.as_deref(),
                        )
                        .await?;
                }
            }
        }
        if let Err(error) = self.send_child_cleanup_notice(&job).await
            && error.code != ErrorCode::StaleGeneration
        {
            self.defer_child_cleanup(&job, error.code.as_str()).await?;
        }
        Ok(())
    }

    fn child_cleanup_enabled(&self) -> Result<bool> {
        self.check_cleanup_worker_shutdown()?;
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        Ok(config.auto_cleanup_policy() == AutomaticCleanupPolicy::Enabled)
    }

    fn check_child_cleanup_enabled(&self) -> Result<()> {
        if !self.child_cleanup_enabled()? {
            return Err(Error::new(
                ErrorCode::Interrupted,
                "Owner paused automatic cleanup",
            ));
        }
        Ok(())
    }

    async fn defer_child_cleanup(&self, job: &ChildCleanupJob, reason: &str) -> Result<()> {
        self.inner
            .store
            .retry_child_cleanup_after(
                &job.child,
                job.child_generation,
                now_ms().saturating_add(CHILD_CLEANUP_RECHECK_MS),
                reason,
            )
            .await
    }

    async fn clean_completed_child_worktree(&self, job: &ChildCleanupJob) -> Result<()> {
        let (child, workspace) = {
            let store = self.inner.store.readers().snapshot()?;
            store.verify_child_cleanup_manager(job)?;
            let child = store
                .get_agent(&job.child)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "child missing"))?;
            let parent = store
                .get_agent(&job.parent)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "manager missing"))?;
            if child.generation != job.child_generation
                || child.parent.as_deref() != Some(&job.parent)
                || parent.generation != job.parent_generation
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "child or manager binding changed",
                ));
            }
            if child.archived {
                return Err(Error::new(ErrorCode::OwnerHold, "the child is archived"));
            }
            let workspace = store
                .get_workspace(&job.child)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "managed worktree missing"))?;
            (child, workspace)
        };
        if workspace.target_generation != job.child_generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "worktree generation changed",
            ));
        }
        if workspace.phase == eliot_core::WorkspacePhase::Removed {
            return Ok(());
        }
        if child.state != AgentState::Stopped {
            return Err(Error::new(
                ErrorCode::ChildNotQuiescent,
                "child is no longer stopped",
            ));
        }
        let mut artifact = self
            .inner
            .store
            .read(|snapshot| snapshot.known_artifact_path(&workspace.worktree_path))?;
        if artifact.is_none() {
            self.record_agent_artifacts(&child).await?;
            artifact = self
                .inner
                .store
                .read(|snapshot| snapshot.known_artifact_path(&workspace.worktree_path))?;
        }
        let artifact = artifact.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "worktree artifact ownership is unavailable",
            )
        })?;
        if artifact.kind != ArtifactKind::Worktree
            || artifact.generation != job.child_generation
            || artifact.agent != job.child
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "worktree artifact owner changed",
            ));
        }
        if artifact.state != "registered" {
            return Err(super::super::error_from_wire_code(
                &artifact.state,
                "worktree artifact is not registered",
            ));
        }
        if artifact
            .expires_at
            .is_some_and(|expires| expires > now_ms())
        {
            return Err(Error::new(
                ErrorCode::NotExpired,
                "worktree is held until its recorded expiry",
            ));
        }
        if let Some(reason) = self
            .inner
            .store
            .read(|snapshot| snapshot.retirement_plan_gate(&artifact))?
        {
            return Err(Error::new(
                reason,
                "worktree did not pass the guarded retirement preflight",
            ));
        }
        self.apply_completed_child_plan(job, artifact).await
    }

    async fn apply_completed_child_plan(
        &self,
        job: &ChildCleanupJob,
        mut artifact: ArtifactView,
    ) -> Result<()> {
        let plan_id = child_cleanup_id(&job.plan_id)?;
        let apply = CleanupApplyRequest {
            id: child_cleanup_id(&job.apply_id)?.to_owned(),
            plan_id: plan_id.to_owned(),
            artifacts: None,
            delete_remote: false,
        };
        let existing = self
            .inner
            .store
            .read(|snapshot| snapshot.cleanup_plan("owner", plan_id));
        match existing {
            Ok(_) => {}
            Err(error) if error.code == ErrorCode::NotFound => {
                let tip = self
                    .worktree_cleanup_preflight(
                        &artifact,
                        false,
                        Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
                    )
                    .await?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::MergeProofUnavailable, "no current worktree tip")
                    })?;
                if let Some(git) = artifact.git.as_mut() {
                    git.planned_tip = Some(tip);
                }
                let plan = CleanupPlan {
                    plan_id: plan_id.to_owned(),
                    created_at: now_ms(),
                    items: vec![CleanupCandidate {
                        native_cascade: None,
                        stopped_retirement: None,
                        artifact,
                        bytes: None,
                        verdict: "safe".to_owned(),
                        reason: "clean_worktree".to_owned(),
                        detail: None,
                    }],
                    worktree_caches: Vec::new(),
                    held_worktrees: Vec::new(),
                    inventory_issues: Vec::new(),
                    truncated: false,
                    continuation: None,
                };
                self.inner.store.retain_cleanup_plan("owner", &plan).await?;
            }
            Err(error) => return Err(error),
        }
        let (plan, mut response, attempt) = {
            let mut store = self.inner.store.admission().await;
            store.verify_child_cleanup_manager(job)?;
            store.begin_cleanup_apply("owner", &apply, now_ms(), false)?
        };
        if let Some(_attempt) = attempt {
            self.apply_cleanup_artifacts(
                "owner",
                &apply,
                &plan,
                &mut response,
                CleanupApplyMode::ChildCompletion(job),
            )
            .await?;
        }
        let outcome = response.items.first().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "cleanup apply returned no worktree result",
            )
        })?;
        if outcome.outcome == "removed" {
            return Ok(());
        }
        let code = outcome
            .reason
            .as_deref()
            .unwrap_or(outcome.outcome.as_str());
        Err(super::super::error_from_wire_code(
            code,
            outcome
                .detail
                .as_deref()
                .unwrap_or("guarded cleanup kept the worktree"),
        ))
    }

    pub(super) async fn child_completion_effect_gate(
        &self,
        job: &ChildCleanupJob,
        artifact: &ArtifactView,
    ) -> Result<()> {
        self.check_child_cleanup_enabled()?;
        if artifact.kind != ArtifactKind::Worktree
            || artifact.agent != job.child
            || artifact.generation != job.child_generation
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "cleanup plan does not match the completed child",
            ));
        }
        {
            let store = self.inner.store.readers().snapshot()?;
            let child = store
                .get_agent(&job.child)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "child missing"))?;
            let parent = store.get_agent(&job.parent)?;
            if child.generation != job.child_generation
                || child.parent.as_deref() != Some(&job.parent)
                || parent.is_none_or(|parent| parent.generation != job.parent_generation)
                || child.state != AgentState::Stopped
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "child cleanup binding changed",
                ));
            }
            if child.archived
                || artifact
                    .expires_at
                    .is_some_and(|expires| expires > now_ms())
            {
                return Err(Error::new(ErrorCode::OwnerHold, "worktree is held"));
            }
        }
        Ok(())
    }

    async fn send_child_cleanup_notice(&self, job: &ChildCleanupJob) -> Result<()> {
        // The sweep may have cached this row before a project transfer
        // rebound it. Refresh immediately before binding the notice ID so the
        // retained mail payload names the current manager.
        let job = self
            .inner
            .store
            .reserve_child_cleanup_ids(&job.child, job.child_generation)
            .await?;
        let request = MailSendRequest {
            id: child_cleanup_id(&job.notice_id)?.to_owned(),
            to: vec![job.parent.clone()],
            text: format!(
                "Swarm kept the worktree for child {} generation {} ({}). {}",
                job.child,
                job.child_generation,
                job.reason,
                job.detail.as_deref().unwrap_or("")
            ),
            mode: MailMode::Queue,
            wake: true,
            thread: None,
            reply_to_delivery: None,
        };
        let change = {
            let mut store = self.inner.store.admission().await;
            let parent = store.get_agent(&job.parent)?;
            let child = store.get_agent(&job.child)?;
            let in_scope = parent.is_some_and(|agent| agent.generation == job.parent_generation)
                && child.is_some_and(|agent| {
                    agent.parent.as_deref() == Some(&job.parent)
                        && agent.generation == job.child_generation
                });
            if !in_scope {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "child cleanup parent binding changed before notice submission",
                ));
            }
            self.mail_send_locked(&mut store, SWARM_MAIL_SENDER, &request)?
        };
        self.mail_send_finish(&request, change).await?;
        self.inner
            .store
            .mark_child_cleanup_notice_delivered(&job.child, job.child_generation)
            .await
    }
}

fn child_cleanup_id(id: &Option<String>) -> Result<&str> {
    id.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "child cleanup action ID missing",
        )
    })
}

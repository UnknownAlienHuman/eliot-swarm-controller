use super::*;

impl Router {
    pub(super) async fn send_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        approved_wake: Option<(&str, &eliot_core::api::SecretScanKey)>,
        previous: &mut PublicationScan,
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
                Ok(ExternalCiPreflight::Waiting) => {
                    // Speculation never settles a Step or delays a due send.
                    let _ = self.preview_next(step, shutdown).await;
                    return Ok(());
                }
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
        let text = match previous.text(&git, step).await {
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
            self.prepare_integration_scan(
                step,
                [old_oid, &step.candidate.tree, new_oid],
                Some(&text),
                None,
            )
            .await
            .filter(|(scan, _)| scan.key == *expected_scan)
            .map(|(scan, _)| scan.key)
        } else {
            self.scan_integration_range(
                step,
                [old_oid, &step.candidate.tree, new_oid],
                Some(&text),
                previous,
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
            TaskExternalCiWork::Settled(events) => {
                self.publish_locked(&events);
                self.cleanup_publication_view(&step.id);
                return Ok(ExternalCiPreflight::Waiting);
            }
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
        let (observed_at, events) = self.inner.store.lock().await.record_external_ci(
            &step.id,
            &probe,
            repository_id,
            &observations,
            now_ms(),
        )?;
        self.publish_locked(&events);
        if !events.is_empty() {
            // Nonterminal probes only update the wait. Events here close
            // the planned Step, including a policy change during readback.
            self.cleanup_publication_view(&step.id);
        }
        Ok(match observed_at {
            Some(observed_at) => ExternalCiPreflight::Ready(observed_at),
            None => ExternalCiPreflight::Waiting,
        })
    }

    pub(super) async fn drive_branch_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        previous: &mut PublicationScan,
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
        let text = match previous.text(&git, step).await {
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
                [&step.candidate.base, &step.candidate.tree, &new_oid],
                Some(&text),
                previous,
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
                &step.candidate.author,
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

    pub(super) async fn drive_pr_publication(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        previous: &mut PublicationScan,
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
        let text = match previous.text(&git, step).await {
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
                [&step.candidate.base, &step.candidate.tree, &new_oid],
                Some(&text),
                previous,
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
            TaskForgeOutcome::Unknown | TaskForgeOutcome::Unreadable
        ) || (step.phase.effect_pending()
            && matches!(&outcome, TaskForgeOutcome::Conflict));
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
}

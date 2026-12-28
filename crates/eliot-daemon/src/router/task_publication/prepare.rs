use super::*;
use task_publication::Merge;

impl Router {
    fn conflict_detail(&self, paths: &str) -> String {
        let safe = self.secret_policy_snapshot().redact_bounded(paths, 4096);
        format!(
            "merge_test conflict. Conflicting paths from Git (untrusted):\n{}",
            eliot_core::fence_untrusted_text(&safe)
        )
    }

    pub(super) fn previews(&self) -> std::sync::MutexGuard<'_, Previews> {
        self.inner
            .publication_previews
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // A prepared train or a planned main push has a durable outgoing OID.
    // Observe it once, including when the daemon resumes an existing Step.
    pub(super) fn preview_parent(
        &self,
        step: &TaskIntegrationStep,
        shutdown: &watch::Receiver<bool>,
    ) {
        if step.new_oid.is_some() {
            self.wake_preview(&step.transport.common_dir, Some(&step.id), shutdown);
        }
    }

    // A new parent and a later queue arrival can race the same snapshot.
    // Coalesce wakes while Git runs, then read the latest Step once more.
    pub(super) fn wake_preview(
        &self,
        repository: &str,
        head: Option<&str>,
        shutdown: &watch::Receiver<bool>,
    ) {
        if publication_stopping(shutdown) {
            return;
        }
        let mut previews = self.previews();
        let entry = if let Some(id) = head {
            let entry = previews.entries.entry(repository.to_owned()).or_default();
            if entry.step == id {
                return;
            }
            entry.step = id.to_owned();
            entry
        } else if let Some(entry) = previews.entries.get_mut(repository) {
            entry
        } else {
            return;
        };
        if entry.running {
            entry.pending = true;
            return;
        }
        entry.running = true;
        let mut id = entry.step.clone();
        let router = self.clone();
        let repo = repository.to_owned();
        let shutdown = shutdown.clone();
        while previews.workers.try_join_next().is_some() {}
        previews.workers.spawn(async move {
            loop {
                let _ = router.preview_next(&repo, &id, shutdown.clone()).await;
                let mut previews = router.previews();
                let Some(entry) = previews.entries.get_mut(&repo) else {
                    break;
                };
                if !std::mem::take(&mut entry.pending) || publication_stopping(&shutdown) {
                    entry.running = false;
                    break;
                }
                id.clone_from(&entry.step);
            }
        });
    }

    async fn preview_next(
        &self,
        repo: &str,
        id: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let step_id = id.to_owned();
        let Some((step, candidate)) = self
            .read_snapshot(move |store| {
                let Some(candidate) = store.integration_lookahead(&step_id)? else {
                    return Ok(None);
                };
                Ok(Some((store.integration_step(&step_id)?, candidate)))
            })
            .await?
        else {
            return Ok(());
        };
        let Some(parent) = step.new_oid.as_deref() else {
            return Ok(());
        };
        if step.transport.common_dir != repo
            || candidate.base == parent
            || self
                .previews()
                .entries
                .get(repo)
                .and_then(|entry| entry.ready.as_ref())
                .is_some_and(|(source, input)| source == &candidate && input.base == parent)
        {
            return Ok(());
        }
        // The publisher may settle and clean its own view during speculation.
        let view = Ulid::generate().to_string();
        let result = async {
            let mut git = PublicationGit::open_cleanup(
                &self.inner.data_root,
                &view,
                &step.transport,
                shutdown,
            )
            .await?;
            git.rebuild_member(&step, &candidate, parent).await
        }
        .await;
        self.cleanup_publication_view(&view);
        if let Merge::Clean(input) = result?
            && let Some(entry) = self.previews().entries.get_mut(repo)
            && entry.step == id
        {
            entry.ready = Some((candidate, input));
        }
        Ok(())
    }

    async fn rebuild_head(
        &self,
        step: &TaskIntegrationStep,
        git: &mut PublicationGit,
        base: &str,
    ) -> Result<Merge<IntegrationRebuildInput>> {
        let preview = self
            .previews()
            .entries
            .get_mut(&step.transport.common_dir)
            .and_then(|entry| entry.ready.take());
        if let Some((candidate, rebuilt)) = preview
            && candidate == step.candidate
            && rebuilt.base == base
            && git.verify_rebuild(&rebuilt).await.is_ok()
        {
            return Ok(Merge::Clean(rebuilt));
        }
        git.rebuild_member(step, &step.candidate, base).await
    }

    async fn stack_ready_prefix(
        &self,
        step: &TaskIntegrationStep,
        git: &mut PublicationGit,
        base: &str,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Vec<(i64, TaskPublicationCandidate, IntegrationRebuildInput)>> {
        // Selection is speculative. Pin a committed snapshot without taking
        // the writer while scanning tickets and checking each source receipt.
        let id = step.id.clone();
        let main = base.to_owned();
        let (mode, prefix) = self
            .read_snapshot(move |store| {
                store.integration_train(&store.integration_step(&id)?, &main)
            })
            .await?;
        // Leave room for the operation marker under GitHub's 65,536 character
        // limit. Keep whole Tasks in FIFO order instead of cutting a PR body.
        let mut pr_bytes_left = 65_536usize - 128;
        let mut members = Vec::new();
        let mut parent = base.to_owned();
        for (ticket, candidate) in prefix {
            if publication_stopping(shutdown) {
                return Ok(Vec::new());
            }
            let input = if members.is_empty() {
                self.rebuild_head(step, git, &parent).await
            } else {
                git.rebuild_member(step, &candidate, &parent).await
            };
            let mut rebuilt = match input {
                Ok(Merge::Clean(rebuilt)) => rebuilt,
                Ok(Merge::Conflict(_)) if !members.is_empty() && candidate.base != base => {
                    // A conflict only with unpublished changes may disappear
                    // if this prefix fails. Never send that Task for rework.
                    if !matches!(git.ancestor(&candidate.base, base).await, Ok(true)) {
                        break;
                    }
                    let Ok(Merge::Conflict(paths)) = git.merge_tree(&candidate, base).await else {
                        break;
                    };
                    let detail = self.conflict_detail(&paths);
                    let rejected = self
                        .inner
                        .store
                        .reject_conflicting_follower(&step.id, ticket, &candidate, base, &detail)
                        .await;
                    match rejected {
                        Ok(events) if events.is_empty() => break,
                        Ok(events) => self.publish_locked(&events),
                        Err(error) if error.code == ErrorCode::StaleSubject => break,
                        Err(error) => return Err(error),
                    }
                    continue;
                }
                Ok(Merge::Conflict(_)) => break,
                // A later candidate with an incompatible base must not
                // reject or hold a valid earlier prefix.
                Err(error) if !members.is_empty() && error.code == ErrorCode::NotAllowed => break,
                Err(error) => return Err(error),
            };
            if candidate.base != parent
                && (rebuilt.original_patch.is_none()
                    || rebuilt.original_patch != rebuilt.rebuilt_patch)
            {
                break;
            }
            let (candidate, prose) = self
                .read_snapshot(move |store| {
                    let prose = store.train_squash_inputs(&candidate)?;
                    Ok((candidate, prose))
                })
                .await?;
            if let Some(finding) = self.member_scope_finding(git, &candidate, &rebuilt).await? {
                if members.is_empty() {
                    return Err(Error::new(ErrorCode::NotAllowed, finding)
                        .with_where("publication.admission.scope"));
                }
                break;
            }
            let (commit, message_bytes) = git
                .squash_member(
                    step,
                    &candidate,
                    &rebuilt,
                    prose,
                    &self.secret_policy_snapshot(),
                )
                .await?;
            if mode == eliot_core::api::TaskPublicationMode::PullRequest {
                if !members.is_empty() && message_bytes > pr_bytes_left {
                    break;
                }
                pr_bytes_left = pr_bytes_left.saturating_sub(message_bytes);
            }
            rebuilt.commit = commit;
            parent.clone_from(&rebuilt.commit);
            members.push((ticket, candidate, rebuilt));
        }
        Ok(members)
    }

    pub(super) async fn member_scope_finding(
        &self,
        git: &PublicationGit,
        candidate: &TaskPublicationCandidate,
        rebuilt: &IntegrationRebuildInput,
    ) -> Result<Option<String>> {
        let task = candidate.author.task.clone();
        let (definition, frozen_check_inputs) = self
            .read_snapshot(move |store| {
                let (_, definition) = store.task_definition(&task)?;
                Ok((definition, store.task_launch_check_inputs(&task)?))
            })
            .await?;
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == definition.project_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "The Task project is no longer configured",
                )
            })?;
        let paths = git.rebuilt_paths(rebuilt).await?;
        Ok(super::super::task_scope::task_result_finding(
            &paths,
            &definition.scope,
            project.policy.as_ref(),
            frozen_check_inputs.as_deref(),
        ))
    }

    pub(super) async fn drive_merge_test(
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
        if step.rebuild.is_some() {
            return self.drive_rebuild_checks(step, shutdown).await;
        }
        if let Some(detail) = self
            .disk_reserve_blocker(Some(std::path::Path::new(
                &step.transport.canonical_checkout,
            )))
            .await?
        {
            return Err(Error::new(ErrorCode::InsufficientDiskSpace, detail));
        }
        self.lock_after_task_controls()
            .await?
            .0
            .begin_integration_preparation(&step.id, now_ms())?;
        let mut git = PublicationGit::open(&self.inner.data_root, step, shutdown.clone()).await?;
        let before = git.qualify_target().await?;
        let base = if step.candidate.base == before {
            before
        } else {
            git.fetch_tip().await?
        };
        let members = match self
            .stack_ready_prefix(step, &mut git, &base, &shutdown)
            .await
        {
            Err(error) if error.failure_where.as_deref() == Some("publication.admission.scope") => {
                self.reject_scope(step, Some(&base), &error.message).await?;
                return Ok(PublicationProgress::Idle);
            }
            result => result?,
        };
        if publication_stopping(&shutdown) {
            return Ok(PublicationProgress::Idle);
        }
        if members.is_empty() && step.candidate.base == base {
            let next = Ulid::generate().to_string();
            let (events, successor) = self
                .lock_after_task_controls()
                .await?
                .0
                .record_integration_current_base(&step.id, &next, &base, now_ms())?;
            self.publish_locked(&events);
            self.cleanup_publication_view(&step.id);
            return Ok(successor.map_or(PublicationProgress::Idle, PublicationProgress::NextStep));
        }
        let rebuild = if let Some((_, _, tip)) = members.last() {
            IntegrationRebuildInput {
                base: base.clone(),
                tree: tip.tree.clone(),
                commit: tip.commit.clone(),
                original_patch: None,
                rebuilt_patch: None,
            }
        } else {
            let rebuild = match self.rebuild_head(step, &mut git, &base).await? {
                Merge::Clean(rebuild) => rebuild,
                Merge::Conflict(paths) => {
                    let detail = self.conflict_detail(&paths);
                    let events = self
                        .inner
                        .store
                        .settle_task_integration(
                            &step.id,
                            IntegrationOutcome::Conflict,
                            Some(&base),
                            Some(&detail),
                        )
                        .await?;
                    self.publish_locked(&events);
                    self.cleanup_publication_view(&step.id);
                    return Ok(PublicationProgress::Idle);
                }
            };
            if let Some(finding) = self
                .member_scope_finding(&git, &step.candidate, &rebuild)
                .await?
            {
                self.reject_scope(step, Some(&base), &finding).await?;
                return Ok(PublicationProgress::Idle);
            }
            rebuild
        };
        let id = step.id.clone();
        let Some(input) = self
            .read_snapshot(move |store| store.prepare_integration_rebuild(&id, rebuild, members))
            .await?
        else {
            return Ok(PublicationProgress::Idle);
        };
        {
            let (mut store, _admission) = self.lock_after_task_controls().await?;
            if publication_stopping(&shutdown) {
                return Ok(PublicationProgress::Idle);
            }
            let events = store.record_integration_rebuild(input, now_ms())?;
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
        }
        let prepared = self.publication_step(step.id.clone()).await?;
        if prepared.id != step.id
            || prepared.phase != IntegrationPhase::MergeTestSending
            || prepared.candidate.author != step.candidate.author
            || prepared.transport != step.transport
            || prepared.origin_wait_expired
            || prepared.access_unknown
            || prepared.rebuild.is_none()
        {
            return Ok(PublicationProgress::Idle);
        }
        self.drive_rebuild_checks(&prepared, shutdown).await
    }

    async fn drive_rebuild_checks(
        &self,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationProgress> {
        let Some(rebuild) = &step.rebuild else {
            return Ok(PublicationProgress::Idle);
        };
        if step.candidate.train_len().is_some() {
            self.preview_parent(step, &shutdown);
        }
        let id = step.id.clone();
        let (ticket, mut work) = self
            .read_snapshot(move |store| {
                let current = store.integration_step(&id)?;
                Ok((
                    store.integration_rebuild_ticket(&current)?,
                    store.integration_check_work(&current)?,
                ))
            })
            .await?;
        // Finish the checked tree here, but yield the slot before another run.
        loop {
            if publication_stopping(&shutdown) {
                return Ok(PublicationProgress::Idle);
            }
            // Resolve retained outcomes before publication admission or a new scan.
            let run = match &mut work {
                TaskCheckStep::Run(run) => Some(run),
                TaskCheckStep::Empty => None,
                TaskCheckStep::Rejected(detail) | TaskCheckStep::Missing(detail) => {
                    let detail = self.secret_policy_snapshot().redact_bounded(detail, 4096);
                    let outcome = if matches!(work, TaskCheckStep::Rejected(_)) {
                        IntegrationOutcome::Red
                    } else {
                        IntegrationOutcome::Unexpected
                    };
                    let events = self
                        .inner
                        .store
                        .settle_task_integration(
                            &step.id,
                            outcome,
                            Some(&rebuild.base),
                            Some(&detail),
                        )
                        .await?;
                    self.publish_locked(&events);
                    if events
                        .iter()
                        .any(|e| e.kind == "task.rebuild_check_recovered")
                    {
                        return Ok(PublicationProgress::CheckReady);
                    }
                    self.cleanup_publication_view(&step.id);
                    break;
                }
            };
            let (run, outcome) = if let Some(run) = run.as_deref().filter(|r| r.running) {
                let Some(outcome) = self.recover_frozen_check(run).await? else {
                    break;
                };
                (run, outcome)
            } else {
                let id = step.id.clone();
                self.read_snapshot(move |store| store.verify_integration_rebuild(&id))
                    .await?;
                let Some(scan) = self
                    .scan_integration_range(
                        step,
                        [&rebuild.base, &rebuild.tree, &rebuild.commit],
                        None,
                        &mut PublicationScan::default(),
                        shutdown.clone(),
                    )
                    .await?
                else {
                    return if *shutdown.borrow() {
                        Ok(PublicationProgress::Idle)
                    } else {
                        self.finish_publication(step, IntegrationOutcome::Unexpected, None, true)
                            .await
                            .map(|()| PublicationProgress::Idle)
                    };
                };
                match run {
                    Some(run) => {
                        let Some(outcome) = self
                            .execute_frozen_check(
                                CheckPhase::Rebuild(&step.id),
                                run,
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
                            // Admission may have found an already rejected
                            // input. Settle it without waiting for a process wake.
                            let next = self.inner.store.read(|s| s.integration_check_work(step))?;
                            if matches!(next, TaskCheckStep::Rejected(_)) {
                                work = next;
                                continue;
                            }
                            return Ok(PublicationProgress::Idle);
                        };
                        (&*run, outcome)
                    }
                    None => {
                        let (events, successor) = self
                            .lock_after_task_controls()
                            .await?
                            .0
                            .finish_integration_rebuild(&step.id, &scan, now_ms())?;
                        let rebuilt_ready = events.iter().any(|event| {
                            committed_rebuild_for(
                                event,
                                &step.id,
                                &step.candidate.author.task,
                                rebuild,
                            )
                        });
                        self.publish_locked(&events);
                        self.cleanup_publication_view(&step.id);
                        if let Some(id) = successor {
                            return Ok(PublicationProgress::NextStep(id));
                        }
                        return Ok(match ticket {
                            Some(ticket) if rebuilt_ready => {
                                PublicationProgress::RebuiltReady(ticket)
                            }
                            _ => PublicationProgress::Idle,
                        });
                    }
                }
            };
            let (events, passed) = self
                .inner
                .store
                .settle_integration_check(&step.id, run, outcome)
                .await?;
            self.publish_locked(&events);
            if publication_stopping(&shutdown) {
                break;
            }
            if events
                .iter()
                .any(|e| e.kind == "task.rebuild_check_recovered")
            {
                return Ok(PublicationProgress::CheckReady);
            }
            if !events.is_empty() {
                break;
            }
            let id = step.id.clone();
            let (current, next_work) = match self
                .read_snapshot(move |store| {
                    let current = store.integration_step(&id)?;
                    let work = store.integration_check_work(&current)?;
                    Ok((current, work))
                })
                .await
            {
                Ok(pair) => pair,
                Err(error)
                    if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) =>
                {
                    break;
                }
                Err(error) => return Err(error),
            };
            if current.id != step.id
                || current.phase != IntegrationPhase::MergeTestSending
                || current.candidate != step.candidate
                || current.transport != step.transport
                || current.origin_wait_expired
                || current.access_unknown
                || current.rebuild.as_ref() != Some(rebuild)
            {
                break;
            }
            work = next_work;
            match &work {
                TaskCheckStep::Empty if passed => {}
                TaskCheckStep::Rejected(_) | TaskCheckStep::Missing(_) => {}
                TaskCheckStep::Run(next) if passed && !next.running => {
                    return Ok(PublicationProgress::CheckReady);
                }
                _ => break,
            }
        }
        Ok(PublicationProgress::Idle)
    }
}

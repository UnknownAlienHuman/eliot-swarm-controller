use super::*;

impl Router {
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
        let (mode, prefix) = self
            .read_snapshot(move |store| store.integration_train(&store.integration_step(&id)?))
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
            let mut rebuilt = match git.rebuild_member(step, &candidate, &parent).await {
                Ok(Some(rebuilt)) => rebuilt,
                Ok(None) => break,
                // A later candidate with an incompatible base must not
                // reject or hold a valid earlier prefix.
                Err(error) if !members.is_empty() && error.code == ErrorCode::NotAllowed => break,
                Err(error) => return Err(error),
            };
            if candidate.base != parent
                && (rebuilt.original_patch.is_none()
                    || rebuilt.original_patch != rebuilt.rebuilt_patch
                    || !candidate.has_checks())
            {
                break;
            }
            let (candidate, prose) = self
                .read_snapshot(move |store| {
                    let prose = store.train_squash_inputs(&candidate)?;
                    Ok((candidate, prose))
                })
                .await?;
            if !self.member_in_scope(git, &candidate, &rebuilt).await? {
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

    pub(super) async fn member_in_scope(
        &self,
        git: &PublicationGit,
        candidate: &TaskPublicationCandidate,
        rebuilt: &IntegrationRebuildInput,
    ) -> Result<bool> {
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
        )
        .is_none())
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
        let members = self
            .stack_ready_prefix(step, &mut git, &base, &shutdown)
            .await?;
        if publication_stopping(&shutdown) {
            return Ok(PublicationProgress::Idle);
        }
        if members.is_empty() && step.candidate.base == base {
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
        let rebuild = if let Some((_, _, tip)) = members.last() {
            IntegrationRebuildInput {
                base: base.clone(),
                tree: tip.tree.clone(),
                commit: tip.commit.clone(),
                original_patch: None,
                rebuilt_patch: None,
            }
        } else {
            let Some(rebuild) = git.rebuild(step, &base).await? else {
                self.finish_publication(step, IntegrationOutcome::Conflict, Some(&base), true)
                    .await?;
                return Ok(PublicationProgress::Idle);
            };
            if !self
                .member_in_scope(&git, &step.candidate, &rebuild)
                .await?
            {
                self.finish_publication(step, IntegrationOutcome::Rejected, Some(&base), true)
                    .await?;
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
            let mut store = self.inner.store.lock().await;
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
        let id = step.id.clone();
        let (ticket, mut work) = self
            .read_snapshot(move |store| {
                let current = store.integration_step(&id)?;
                Ok((
                    store.integration_rebuild_ticket(&current)?,
                    store.integration_check_work(&id)?,
                ))
            })
            .await?;
        // Finish the checked tree here, but yield the slot before another run.
        loop {
            if publication_stopping(&shutdown) {
                return Ok(PublicationProgress::Idle);
            }
            // Reconcile retained custody before attempting any new work.
            let (run, outcome) = if let TaskCheckStep::Run(run) = &work
                && run.running
            {
                let Some(outcome) = self.recover_frozen_check(run).await? else {
                    break;
                };
                (run, outcome)
            } else {
                self.inner
                    .store
                    .lock()
                    .await
                    .begin_integration_preparation(&step.id, now_ms())?;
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
                match &mut work {
                    TaskCheckStep::Run(run) => {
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
                            return Ok(PublicationProgress::Idle);
                        };
                        (&*run, outcome)
                    }
                    TaskCheckStep::Empty => {
                        let (events, successor) = self
                            .inner
                            .store
                            .lock()
                            .await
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
                    TaskCheckStep::Rejected(detail) | TaskCheckStep::Missing(detail) => {
                        let detail = self.secret_policy_snapshot().redact_bounded(detail, 4096);
                        let outcome = if matches!(work, TaskCheckStep::Rejected(_)) {
                            IntegrationOutcome::Red
                        } else {
                            IntegrationOutcome::Unexpected
                        };
                        let events = self.inner.store.lock().await.settle_task_integration(
                            &step.id,
                            outcome,
                            Some(&rebuild.base),
                            Some(&detail),
                            now_ms(),
                        )?;
                        self.publish_locked(&events);
                        self.cleanup_publication_view(&step.id);
                        break;
                    }
                }
            };
            let mut store = self.inner.store.lock().await;
            let (events, passed) =
                store.settle_integration_check(&step.id, run, outcome, now_ms())?;
            self.publish_locked(&events);
            if !passed || publication_stopping(&shutdown) {
                break;
            }
            drop(store);
            let id = step.id.clone();
            let (current, next_work) = match self
                .read_snapshot(move |store| {
                    Ok((
                        store.integration_step(&id)?,
                        store.integration_check_work(&id)?,
                    ))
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
                TaskCheckStep::Empty => {}
                TaskCheckStep::Run(next) if !next.running => {
                    return Ok(PublicationProgress::CheckReady);
                }
                _ => break,
            }
        }
        Ok(PublicationProgress::Idle)
    }
}

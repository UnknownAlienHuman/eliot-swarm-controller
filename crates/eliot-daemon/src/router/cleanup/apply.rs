use super::*;
use crate::git_actions::task_publication::{self, PublicationGit, PushReply};
use crate::workspace_git::branch_retirement::GitRemovalFailure;
impl Router {
    /// Drain the due ledger rows of one repository. Each row re-selects at
    /// dispatch and settles or fences itself out of the due set, so the
    /// drain ends; a row this worker cannot decode is fenced by id while
    /// the repository's other rows still settle.
    pub(crate) async fn reconcile_git_repository(&self, common: &str) -> Result<()> {
        loop {
            let now = now_ms();
            let Some((id, raw)) = self
                .inner
                .store
                .read(|snapshot| snapshot.due_git_resource_raw_in(now, common))?
            else {
                return Ok(());
            };
            let row: eliot_store::GitResource = match serde_json::from_str(&raw) {
                Ok(row) => row,
                Err(_) => {
                    let error =
                        Error::new(ErrorCode::SourceIntegrity, "Git resource row cannot decode");
                    self.inner
                        .store
                        .defer_git_resource(
                            &id,
                            &OwnerWait {
                                reason: format!(
                                    "git resource {id} retained ({})",
                                    error.code.as_str()
                                ),
                                next_step:
                                    "Recheck the frozen Git resource and its owner before removal."
                                        .into(),
                                next_at_ms: Some(now.saturating_add(60_000)),
                                owner_action: None,
                            },
                        )
                        .await?;
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "resource.git_unreadable",
                        &[("operation", &id), ("repository", common)],
                        Some(&error),
                    );
                    continue;
                }
            };
            self.reconcile_one_git_resource(row).await?;
        }
    }

    async fn reconcile_one_git_resource(&self, row: eliot_store::GitResource) -> Result<()> {
        // Only a row without delete authority needs no Git process here: one
        // origin read answers every such parked ref of its project. A Ready
        // row always takes the ordinary delete path below, even when retained.
        if let Some(sweep) = self
            .inner
            .store
            .read(|snapshot| snapshot.origin_sweep_input_for_row(&row))?
        {
            return self.sweep_finished_task_project(&sweep).await;
        }
        let removal = self.remove_git_resource(&row).await;
        // Final facts settle the row; conditional facts park without a
        // clock until their deciding input re-arms them. Only genuinely
        // transient failures keep a bounded recheck delay.
        let outcome = match removal {
            Ok(()) => eliot_store::GitRemovalOutcome::Removed,
            Err(GitRemovalFailure::ForeignTip(error)) => {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "resource.git_foreign",
                    &[("operation", &row.id)],
                    Some(&error),
                );
                eliot_store::GitRemovalOutcome::Foreign
            }
            Err(GitRemovalFailure::PublicationRegistrationMissing(project)) => {
                eliot_store::GitRemovalOutcome::RegistrationMissing {
                    project,
                    wait: OwnerWait {
                        reason: format!(
                            "{} {} retained (publication registration missing)",
                            row.kind, row.reference
                        ),
                        next_step: "Recheck after the exact project's registration is restored."
                            .into(),
                        next_at_ms: None,
                        owner_action: None,
                    },
                }
            }
            Err(GitRemovalFailure::Failed(error)) => {
                let wait_for = |next_at_ms: Option<i64>| {
                    OwnerWait {
                    reason: format!(
                        "{} {} retained ({})",
                        row.kind,
                        row.reference,
                        error.code.as_str()
                    ),
                    next_step: match &error.code {
                        ErrorCode::BranchAbsent => {
                            "Recheck for the missing pin at its recorded OID before authorizing cleanup."
                        }
                        ErrorCode::MergeProofUnavailable => {
                            "Recheck whether the retained commit is reachable from main."
                        }
                        ErrorCode::IdentityChanged => {
                            "Recheck the published head and endpoint. Preserve foreign tips."
                        }
                        _ => "Recheck the frozen Git resource and its owner before removal.",
                    }
                    .into(),
                    next_at_ms,
                    owner_action: None,
                }
                };
                match &error.code {
                    ErrorCode::NotAllowed => eliot_store::GitRemovalOutcome::Retained {
                        wait: wait_for(None),
                        parked: Some(eliot_store::GitParkReason::NotAllowed),
                    },
                    ErrorCode::BranchAbsent if row.removal.is_none() => {
                        eliot_store::GitRemovalOutcome::Lost
                    }
                    ErrorCode::MergeProofUnavailable => eliot_store::GitRemovalOutcome::Retained {
                        wait: wait_for(None),
                        parked: Some(eliot_store::GitParkReason::MergeProof),
                    },
                    _ => eliot_store::GitRemovalOutcome::Retained {
                        wait: wait_for(Some(now_ms().saturating_add(60_000))),
                        parked: None,
                    },
                }
            }
        };
        if let Some(event) = self.inner.store.settle_git_removal(&row, &outcome).await? {
            self.publish_locked(&[event]);
        }
        Ok(())
    }

    /// Close refs without delete authority from one origin read. A ref the
    /// origin no longer advertises closes locally; a present or unreadable
    /// origin keeps the record parked. Nothing is deleted on the origin.
    async fn sweep_finished_task_project(
        &self,
        sweep: &eliot_store::OriginSweepInput,
    ) -> Result<()> {
        self.check_cleanup_worker_shutdown()?;
        let shutdown = self.operation_cancellation_receiver();
        let listing = crate::git_actions::run_cleanup_transport(
            &sweep.checkout,
            "origin",
            &sweep.endpoint,
            None,
            crate::git_actions::CleanupTransportOp::ListHeads,
            Some(shutdown),
        )
        .await;
        let heads = match listing {
            Ok(output)
                if output.quiescent && !output.interrupted && output.exit_code == Some(0) =>
            {
                crate::git_actions::parse_remote_heads(&output.stdout).ok()
            }
            _ => None,
        };
        if heads.is_none() {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "resource.origin_sweep_unavailable",
                &[("project", &sweep.project)],
                None,
            );
        }
        let mut left = Vec::new();
        for row in &sweep.rows {
            let outcome = match &heads {
                Some(present) if !present.contains(&row.reference) => {
                    eliot_store::GitRemovalOutcome::Removed
                }
                _ => {
                    left.push(row.id.clone());
                    continue;
                }
            };
            if let Some(event) = self.inner.store.settle_git_removal(row, &outcome).await? {
                self.publish_locked(&[event]);
            }
        }
        if !left.is_empty() {
            self.inner
                .store
                .park_origin_sweep_project(&sweep.project, &left)
                .await?;
        }
        Ok(())
    }

    async fn remove_git_resource(
        &self,
        row: &eliot_store::GitResource,
    ) -> std::result::Result<(), GitRemovalFailure> {
        use crate::git_integration::{IntegrationLease, boot_id, sender_closed};
        let failed = GitRemovalFailure::Failed;
        let id = ulid::Ulid::generate().to_string();
        let boot = boot_id()?;
        let root = &self.inner.data_root;
        let authorize = async || {
            self.check_cleanup_worker_shutdown()?;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
                || (row.remote.is_none()
                    && crate::config::load_automation_config(root)?.auto_cleanup_policy()
                        != AutomaticCleanupPolicy::Enabled)
            {
                return Err(Error::new(ErrorCode::NotAllowed, "Resource removal paused"));
            }
            self.inner.store.begin_git_removal(row, &id, &boot).await
        };
        if !matches!(row.kind.as_str(), "remote_branch" | "pull_request") {
            return crate::workspace_git::branch_retirement::retire_pin(
                row,
                self.operation_cancellation_receiver(),
                authorize,
            )
            .await;
        }
        let changed = || {
            Error::new(
                ErrorCode::IdentityChanged,
                "Remote publication identity changed",
            )
        };
        if let Some(old) = &row.removal
            && !sender_closed(
                old,
                row.boot.as_deref().ok_or_else(changed)?,
                row.armed,
                row.process.as_ref(),
            )?
        {
            return Err(failed(Error::new(
                ErrorCode::Unknown,
                "Previous Git sender is still active",
            )));
        }
        let (scope, frozen, github) = if let Some(remote) = &row.remote {
            (None, self.agent_cleanup_transport(row, remote).await?, None)
        } else {
            if eliot_store::can_park_missing_cleanup_registration(row) {
                match self
                    .inner
                    .store
                    .read(|snapshot| snapshot.publication_removal_read(row))?
                {
                    eliot_store::PublicationRemovalRead::Ready(scope, frozen, github) => {
                        (Some(scope), *frozen, github)
                    }
                    eliot_store::PublicationRemovalRead::RegistrationMissing { project } => {
                        return Err(GitRemovalFailure::PublicationRegistrationMissing(project));
                    }
                }
            } else {
                let (scope, frozen, github) = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.publication_removal(row))?;
                (Some(scope), frozen, github)
            }
        };
        let head = row
            .reference
            .strip_prefix("refs/heads/")
            .ok_or_else(changed)?;
        let policy = Arc::new(eliot_core::SecretPolicy::default());
        let shutdown = self.operation_cancellation_receiver();
        let mut git = PublicationGit::open(&frozen, shutdown.clone()).await?;
        let observed = git.remote_tip(&row.reference).await?;
        if observed.as_ref().is_some_and(|oid| oid != &row.oid) {
            return Err(GitRemovalFailure::ForeignTip(changed()));
        }
        let closing = row
            .pr
            .zip(row.repository_id)
            .map(|(number, repo)| (number, repo, None));
        if row.kind == "pull_request" && closing.is_none() {
            return Err(changed().into());
        }
        let read_pr = async || {
            let gh = github.as_ref().ok_or_else(changed)?;
            task_publication::read_cleanup_pr(
                gh,
                &frozen,
                head,
                &row.oid,
                closing,
                &policy,
                shutdown.clone(),
            )
            .await
        };
        if github.is_some() {
            match (row.pr, read_pr().await?) {
                (Some(_), None) => return Ok(()),
                (expected, found) if expected != found => {
                    return Err(GitRemovalFailure::ForeignTip(changed()));
                }
                _ => {}
            }
        }
        if row.pr.is_none() && observed.is_none() {
            return Ok(());
        }
        if let Some(remote) = &row.remote {
            let (protected, _) = crate::git_actions::containment::branch_default(
                &row.repo,
                remote,
                &frozen.endpoint,
                Some(shutdown.clone()),
            )
            .await?;
            if protected == head {
                return Err(failed(Error::new(
                    ErrorCode::NotAllowed,
                    "Protected remote branch",
                )));
            }
        }
        if row.kind == "remote_branch" && row.task.is_some() {
            let hold = shutdown.clone();
            crate::workspace_git::branch_retirement::ensure_task_tip_held(row, hold, || async {
                self.inner
                    .store
                    .record_task_tip_archive(row)
                    .await
                    .map(|_| ())
            })
            .await?;
        }
        authorize().await?;
        let lease = IntegrationLease::for_resource(&self.inner.store, &id);
        let absent = if let Some(number) = row.pr {
            let gh = github.as_ref().ok_or_else(changed)?;
            task_publication::close_cleanup_pr(
                gh,
                number,
                &frozen.canonical_checkout,
                &policy,
                shutdown.clone(),
                lease,
            )
            .await?;
            read_pr().await?.is_none()
        } else {
            let reply = git
                .delete_branch(
                    scope.as_ref(),
                    &row.reference,
                    &row.oid,
                    lease,
                    policy.clone(),
                )
                .await?;
            if reply == PushReply::Unsettled {
                return Err(failed(Error::new(
                    ErrorCode::Unknown,
                    "Git sender custody is unsettled",
                )));
            }
            git.remote_tip(&row.reference).await?.is_none()
        };
        if !absent {
            return Err(failed(Error::new(
                ErrorCode::RemoteCheckFailed,
                "Publication removal not confirmed",
            )));
        }
        Ok(())
    }

    async fn agent_cleanup_transport(
        &self,
        row: &eliot_store::GitResource,
        remote: &str,
    ) -> std::result::Result<PublicationTarget, GitRemovalFailure> {
        // Frozen-vs-live divergence means someone else owns this head now.
        let changed = || {
            GitRemovalFailure::ForeignTip(Error::new(
                ErrorCode::IdentityChanged,
                "Remote branch or endpoint moved",
            ))
        };
        let artifact = row.branch.as_ref().ok_or_else(changed)?;
        let branch = artifact.git.as_ref().ok_or_else(changed)?;
        if row.reference != format!("refs/heads/{}", branch.branch)
            || artifact.identity != row.oid
            || row.common != branch.common
            || row.repo != branch.repo
        {
            return Err(changed());
        }
        let endpoint = crate::git_actions::containment::branch_remote_url(
            &crate::git_monitor::GitProbe::new()?,
            Path::new(&row.common),
            remote,
            None,
        )
        .await?;
        if row.endpoint_digest.as_ref()
            != Some(&eliot_core::task_revision_digest(endpoint.as_bytes()))
        {
            return Err(changed());
        }
        Ok(PublicationTarget {
            repository: artifact.project.clone(),
            registration_revision: 0,
            canonical_checkout: row.repo.clone(),
            common_dir: row.common.clone(),
            endpoint,
        })
    }
}

use super::*;
use crate::git_actions::task_publication::{PublicationGit, PushReply};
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
                    self.inner.store.write(|s, committed_at| {
                        s.defer_git_resource(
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
                            committed_at,
                        )
                    })?;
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
        let _repo = self
            .inner
            .workspaces
            .check_lock(&row.common)
            .lock_owned()
            .await;
        let removal = self.remove_git_resource(&row).await;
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
        if let Some(event) = self
            .inner
            .store
            .write(|s, now| s.settle_git_removal(&row, &outcome, now))?
        {
            self.publish_locked(&[event]);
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
            self.inner
                .store
                .write(|s, _| s.begin_git_removal(row, &id, &boot))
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
        let Some(remote) = row.remote.as_ref() else {
            return Err(failed(Error::new(
                ErrorCode::SourceIntegrity,
                "Task remote resources use direct cleanup",
            )));
        };
        if row.pr.is_some() || row.kind == "pull_request" {
            return Err(failed(changed()));
        }
        let frozen = self.agent_cleanup_transport(row, remote).await?;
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
        if observed.is_none() {
            return Ok(());
        }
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
        authorize().await?;
        let lease = IntegrationLease::for_resource(&self.inner.store, &id);
        let reply = git
            .delete_branch(None, &row.reference, &row.oid, Some(lease), policy)
            .await?;
        match reply {
            PushReply::Succeeded | PushReply::AlreadyPresent => Ok(()),
            PushReply::LeaseLost => Err(GitRemovalFailure::ForeignTip(changed())),
            PushReply::Unsettled => Err(failed(Error::new(
                ErrorCode::Unknown,
                "Git sender custody is unsettled",
            ))),
            PushReply::AccessDenied => Err(failed(Error::new(
                ErrorCode::NotAllowed,
                "Remote branch deletion was denied",
            ))),
            PushReply::RemoteRejected | PushReply::Other => Err(failed(Error::new(
                ErrorCode::RemoteCheckFailed,
                "Publication removal not confirmed",
            ))),
        }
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

use super::*;
use crate::git_actions::task_publication::{self, PublicationGit, PushReply};
use crate::rpc_latency::StoreChecks as _;
use crate::workspace_git::branch_retirement::{
    BranchRetirement, GitRemovalFailure, delete_local_branch,
};

pub(super) const CLEANUP_ABSENCE_OBSERVATION_BUDGET: Duration = Duration::from_secs(25);

#[derive(Clone, Copy)]
pub(super) enum CleanupApplyMode<'a> {
    Manual,
    Recovery,
    Automatic,
    ChildCompletion(&'a eliot_store::ChildCleanupJob),
    AgentTree,
    Bulk(&'a HashSet<String>),
}

pub(super) enum CleanupRemoval {
    Removed(u64),
    AlreadyAbsent {
        archive: Option<String>,
    },
    NativeSessionsDeleted,
    NativeCascade {
        confirmed: Vec<String>,
        complete: bool,
    },
}

impl CleanupRemoval {
    fn outcome(self, item: &CleanupCandidate) -> CleanupItemOutcome {
        let mut detail = None;
        let (bytes_reclaimed, reason, native_effects, complete) = match self {
            Self::Removed(bytes) => (bytes, None, Vec::new(), true),
            Self::AlreadyAbsent { archive } => {
                if let (Some(oid), Some(git)) = (archive, &item.artifact.git) {
                    detail = Some(format!(
                        "branch archive refs/eliot/archive/{} at {oid}",
                        git.branch
                    ));
                }
                (0, Some("already_absent".to_owned()), Vec::new(), true)
            }
            Self::NativeSessionsDeleted => (
                0,
                Some("native_session_deleted".to_owned()),
                Vec::new(),
                true,
            ),
            Self::NativeCascade {
                confirmed,
                complete,
            } => {
                let reason = if complete {
                    "native_session_deleted"
                } else {
                    "native_cascade_unproved"
                };
                (0, Some(reason.to_owned()), confirmed, complete)
            }
        };
        CleanupItemOutcome {
            native_effects,
            native_cascade: item.native_cascade.clone(),
            artifact_id: item.artifact.id.clone(),
            outcome: if complete { "removed" } else { "unknown" }.to_owned(),
            reason,
            detail,
            bytes_reclaimed,
        }
    }
}

pub(super) fn encoded(value: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

pub(super) fn cleanup_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

pub(super) fn cleanup_tree_root(artifact: &ArtifactView) -> Option<&str> {
    let (agent, _) = artifact.tree.last()?.split_once(':')?;
    Some(agent)
}

pub(super) fn cleanup_operation_failed(code: &str) -> bool {
    matches!(
        code,
        "internal" | "platform_io" | "store_io" | "source_integrity" | "native_delete_failed"
    )
}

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
        let removal: std::result::Result<(), GitRemovalFailure> = if let Some(branch) = &row.branch
            && row.state == "planned"
        {
            let git = branch
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing branch binding"))?;
            match crate::workspace_git::branch_retirement::confirm_retirement(git, &row.oid).await {
                Ok(()) => match self
                    .inner
                    .store
                    .confirm_branch_retirement(&row, branch)
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(error) => Err(error.into()),
                },
                Err(error) => Err(error.into()),
            }
        } else {
            self.remove_git_resource(&row).await
        };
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
                let historical_branch = error.failure_where.as_deref()
                    == Some("publication.admission.registration")
                    && eliot_store::can_park_missing_cleanup_registration(&row);
                let (error, observation_failed) = if error.code == ErrorCode::StaleSubject
                    && row.state == "retained"
                    && (row.kind == "pull_request" || historical_branch)
                {
                    match self.observe_finished_task_pr(&row).await {
                        Ok(Some(proof)) => {
                            if let Some(event) = self
                                .inner
                                .store
                                .settle_finished_task_pr(&row, &proof)
                                .await?
                            {
                                self.publish_locked(&[event]);
                            }
                            return Ok(());
                        }
                        Ok(None) => (error, false),
                        Err(error) => (error, true),
                    }
                } else {
                    (error, false)
                };
                let wait_for = |next_at_ms: Option<i64>| {
                    OwnerWait {
                    reason: format!(
                        "{} {} retained ({})",
                        row.kind,
                        row.reference,
                        error.code.as_str()
                    ),
                    next_step: match (observation_failed, &error.code) {
                        (true, _) => "Verify the original PR is closed and its exact branch is absent. The daemon rechecks on restart.",
                        (_, ErrorCode::BranchAbsent) => {
                            "Recheck for the missing pin at its recorded OID before authorizing cleanup."
                        }
                        (_, ErrorCode::MergeProofUnavailable) => {
                            "Recheck whether the retained commit is reachable from main."
                        }
                        (_, ErrorCode::IdentityChanged) => {
                            "Recheck the published head and endpoint. Preserve foreign tips."
                        }
                        _ => "Recheck the frozen Git resource and its owner before removal.",
                    }
                    .into(),
                    next_at_ms,
                    owner_action: None,
                }
                };
                match (observation_failed, &error.code) {
                    (true, _) | (_, ErrorCode::NotAllowed) => {
                        eliot_store::GitRemovalOutcome::Retained {
                            wait: wait_for(None),
                            parked: Some(eliot_store::GitParkReason::NotAllowed),
                        }
                    }
                    (_, ErrorCode::BranchAbsent) if row.removal.is_none() => {
                        eliot_store::GitRemovalOutcome::Lost
                    }
                    (_, ErrorCode::MergeProofUnavailable) => {
                        eliot_store::GitRemovalOutcome::Retained {
                            wait: wait_for(None),
                            parked: Some(eliot_store::GitParkReason::MergeProof),
                        }
                    }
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

    /// A retained PR or its published head can be settled from readback.
    /// The receipt is a read target, never a write lease.
    async fn observe_finished_task_pr(
        &self,
        row: &eliot_store::GitResource,
    ) -> Result<Option<eliot_store::FinishedTaskPrReadback>> {
        let Some(proof) = self
            .inner
            .store
            .read(|store| store.finished_task_pr_readback(row))?
        else {
            return Ok(None);
        };
        self.check_cleanup_worker_shutdown()?;
        let root = &self.inner.data_root;
        let id = ulid::Ulid::generate().to_string();
        let shutdown = self.operation_cancellation_receiver();
        let result = async {
            let policy = Arc::new(eliot_core::SecretPolicy::default());
            let closing = Some((
                proof.receipt.number,
                proof.receipt.repository_id,
                Some(proof.receipt.id),
            ));
            if task_publication::read_cleanup_pr(
                &proof.github,
                &proof.transport,
                &proof.receipt.head_ref,
                &proof.receipt.head_oid,
                closing,
                &policy,
                shutdown.clone(),
            )
            .await?
            .is_some()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Original pull request is still open",
                ));
            }
            // Check the head last, so a branch recreated while the forge
            // response was pending still keeps the record open.
            if PublicationGit::finished_pr_branch_tip(root, &id, &proof, shutdown)
                .await?
                .is_some()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Published branch still exists",
                ));
            }
            Ok(proof)
        }
        .await;
        // This view holds no publication sender lease. Unknown local process
        // custody still requires leaving the private view for reconciliation.
        if !matches!(&result, Err(error) if error.code == ErrorCode::Unknown) {
            task_publication::cleanup(root, &id);
        }
        result.map(Some)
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
        if let Some(old) = &row.removal {
            if !sender_closed(
                old,
                row.boot.as_deref().ok_or_else(changed)?,
                row.armed,
                row.process.as_ref(),
            )? {
                return Err(failed(Error::new(
                    ErrorCode::Unknown,
                    "Previous Git sender is still active",
                )));
            }
            task_publication::cleanup(root, old);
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
        let mut git = PublicationGit::open_cleanup(root, &id, &frozen, shutdown.clone()).await?;
        let mut sending = false;
        let result = async {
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
                    root,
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
            } else {
                git.qualify_hardened(eliot_store::IntegrationPhase::BranchPlanned, policy.clone())
                    .await?;
            }
            authorize().await?;
            sending = true;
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
                sending = false;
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
                sending = false;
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
        .await;
        if !sending {
            task_publication::cleanup(root, &id);
        }
        result
    }

    async fn agent_cleanup_transport(
        &self,
        row: &eliot_store::GitResource,
        remote: &str,
    ) -> std::result::Result<FrozenGitFetch, GitRemovalFailure> {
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
        Ok(FrozenGitFetch {
            repository: artifact.project.clone(),
            registration_revision: 0,
            canonical_checkout: row.repo.clone(),
            common_dir: row.common.clone(),
            remote: remote.to_owned(),
            endpoint,
            source_ref: row.reference.clone(),
            advertised_oid: row.oid.clone(),
            tracking_ref: format!("refs/remotes/{remote}/{}", branch.branch),
            expected_old_oid: Some(row.oid.clone()),
            legacy_timeout_ms: (),
            credential_helper: None,
            hardened: None,
        })
    }

    pub(super) async fn apply_cleanup_artifacts(
        &self,
        name: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &mut CleanupApplyResponse,
        mode: CleanupApplyMode<'_>,
    ) -> Result<()> {
        let mut page_error = None;
        // A native reader may need the managed workspace as its directory.
        let (sessions, other): (Vec<_>, Vec<_>) = plan
            .items
            .iter()
            .enumerate()
            .partition(|(_, item)| item.artifact.kind == ArtifactKind::NativeSession);
        let mut ordered = sessions.into_iter().chain(other);
        let automatic = matches!(
            mode,
            CleanupApplyMode::Automatic | CleanupApplyMode::ChildCompletion(_)
        );
        let mut pending = futures_util::stream::FuturesUnordered::new();
        if automatic {
            // Automatic plans never select native sessions or branches. The
            // Store has reserved each leaf, skipping roots with descendants.
            for (index, item) in ordered.by_ref() {
                if item.verdict != "safe" || response.items[index].outcome != "unknown" {
                    continue;
                }
                pending.push(async move {
                    let gate = match mode {
                        CleanupApplyMode::ChildCompletion(job) => {
                            self.child_completion_effect_gate(job, &item.artifact).await
                        }
                        _ => self.automatic_cleanup_effect_gate(item),
                    };
                    let result = match gate {
                        Ok(()) => self.cleanup_remove(name, item, request, true).await,
                        Err(error) => Err(error),
                    };
                    let settlement = self.cleanup_settlement(item, mode, result).await;
                    (index, item, settlement)
                });
            }
        }
        // One writer merges completions into the original receipt by index.
        // Drain dispatched effects even if another item fails settlement.
        loop {
            let (index, item, settlement) = if let Some(result) = pending.next().await {
                result
            } else if let Some((index, item)) = ordered.next() {
                if item.artifact.kind == ArtifactKind::ProjectRegistration
                    || item.verdict != "safe"
                    || response.items[index].outcome != "unknown"
                    || response.items[index].reason.as_deref() == Some("native_cascade")
                {
                    continue;
                }
                let recovery = matches!(mode, CleanupApplyMode::Recovery);
                if recovery
                    && (!item.artifact.workspace_native_session()
                        || response.items[index].native_cascade.is_none())
                {
                    continue;
                }
                if self.is_force_requested()
                    && matches!(mode, CleanupApplyMode::Manual | CleanupApplyMode::Bulk(_))
                {
                    return Err(Error::new(
                        ErrorCode::Interrupted,
                        "forced shutdown interrupted cleanup",
                    ));
                }
                let workspace = item.artifact.kind == ArtifactKind::Worktree
                    || item.artifact.purpose == "Swarm chat directory";
                let blocked_workspace =
                    workspace
                        && item.reason != "already_absent"
                        && (matches!(mode, CleanupApplyMode::Bulk(blocked) if blocked.contains(
                            cleanup_tree_root(&item.artifact).unwrap_or(&item.artifact.agent)
                        )) || plan.items.iter().zip(&response.items).any(
                            |(session, outcome)| {
                                session.artifact.kind == ArtifactKind::NativeSession
                                    && outcome.outcome != "removed"
                                    && (session.artifact.state == "unknown"
                                        || outcome.outcome == "unknown"
                                        || request.selects(&session.artifact.id)
                                            && (session.verdict == "safe"
                                                || session.verdict == "failed"
                                                    && (matches!(mode, CleanupApplyMode::Bulk(_))
                                                        || session.reason
                                                            == ErrorCode::NativeDeleteRefused
                                                                .as_str())))
                                    && (matches!(mode, CleanupApplyMode::AgentTree)
                                        || session.artifact.agent == item.artifact.agent
                                        || cleanup_tree_root(&session.artifact).is_some_and(
                                            |root| cleanup_tree_root(&item.artifact) == Some(root),
                                        ))
                            },
                        ));
                let removal = if recovery {
                    let prior = &response.items[index].native_effects;
                    match self.cleanup_native_session(name, item, false, prior).await {
                        Ok(CleanupRemoval::NativeCascade {
                            confirmed,
                            complete,
                        }) if prior.iter().all(|id| confirmed.contains(id)) => {
                            Ok(CleanupRemoval::NativeCascade {
                                confirmed,
                                complete,
                            })
                        }
                        // A refusal only covers this dispatch. The Store carries
                        // forward prior proof. A lost response alone proves nothing.
                        Err(error)
                            if error.code == ErrorCode::NativeDeleteRefused
                                && !prior.is_empty() =>
                        {
                            Err(error)
                        }
                        _ => continue,
                    }
                } else if blocked_workspace {
                    Err(Error::new(
                        ErrorCode::NativeSessionKept,
                        "The tree's native session cleanup did not complete",
                    ))
                } else {
                    self.cleanup_remove(name, item, request, false).await
                };
                let settlement = self.cleanup_settlement(item, mode, removal).await;
                (index, item, settlement)
            } else {
                break;
            };
            let (outcome, preserved_archive, mut store) = match settlement {
                Ok(ready) => ready,
                Err(error) if automatic => {
                    page_error.get_or_insert(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            let previous = std::mem::replace(&mut response.items[index], outcome.clone());
            let settled = store.settle_cleanup_item(
                name,
                request,
                response,
                &item.artifact,
                &outcome,
                preserved_archive.as_deref(),
            );
            if item.artifact.kind == ArtifactKind::Branch {
                self.signal_progress();
            }
            if let Err(error) = settled {
                response.items[index] = previous;
                response.bytes_reclaimed -= outcome.bytes_reclaimed;
                if !automatic
                    && (!matches!(mode, CleanupApplyMode::Bulk(_)) || store.is_write_faulted())
                {
                    return Err(error);
                }
                page_error.get_or_insert(error);
            } else if !automatic && outcome.outcome == "removed" {
                self.cleanup_wake().notify_one();
            }
        }
        page_error.map_or(Ok(()), Err)
    }

    // A sibling removal may already be first in the Store admission queue.
    // Acquire inside the polled future so the driver never stops polling that
    // sibling while waiting for the writer. Once ready, settlement is synchronous.
    async fn cleanup_settlement(
        &self,
        item: &CleanupCandidate,
        mode: CleanupApplyMode<'_>,
        removal: Result<CleanupRemoval>,
    ) -> Result<(
        CleanupItemOutcome,
        Option<String>,
        crate::rpc_latency::StoreAdmission<'_>,
    )> {
        let automatic = matches!(
            mode,
            CleanupApplyMode::Automatic | CleanupApplyMode::ChildCompletion(_)
        );
        if let Err(error) = &removal
            && error.code == ErrorCode::Interrupted
        {
            return Err(error.clone());
        }
        if automatic && let Err(error) = &removal {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.auto_cleanup_item_failed",
                &[
                    ("artifact_id", &item.artifact.id),
                    ("agent", &item.artifact.agent),
                ],
                Some(error),
            );
        }
        if matches!(removal, Ok(CleanupRemoval::Removed(_))) {
            self.signal_disk_reclaimed();
        }
        let preserved_archive = match &removal {
            Ok(CleanupRemoval::AlreadyAbsent { archive }) => archive.clone(),
            _ => None,
        };
        let outcome = match removal {
            Ok(removal) => removal.outcome(item),
            Err(error) => CleanupItemOutcome {
                native_cascade: item.native_cascade.clone(),
                native_effects: Vec::new(),
                artifact_id: item.artifact.id.clone(),
                detail: (matches!(
                    item.artifact.kind,
                    ArtifactKind::Branch | ArtifactKind::NativeSession | ArtifactKind::Worktree
                ) || matches!(mode, CleanupApplyMode::ChildCompletion(_)))
                .then(|| {
                    let secrets: Vec<_> =
                        self.inner.secrets.lock_recover().iter().cloned().collect();
                    eliot_core::SecretPolicy::new(secrets).redact_bounded(&error.message, 512)
                }),
                outcome: if error.code == ErrorCode::Unknown {
                    "unknown"
                } else if cleanup_operation_failed(error.code.as_str()) {
                    "failed"
                } else {
                    "skipped"
                }
                .to_owned(),
                reason: Some(error.code.as_str().to_owned()),
                bytes_reclaimed: 0,
            },
        };
        Ok((
            outcome,
            preserved_archive,
            self.inner.store.admission().await,
        ))
    }

    async fn cleanup_remove(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        request: &CleanupApplyRequest,
        automatic: bool,
    ) -> Result<CleanupRemoval> {
        let artifact = &item.artifact;
        let retired_store = ownership::is_retired_opencode_store(artifact);
        if retired_store
            && (automatic
                || principal != "owner"
                || !request
                    .artifacts
                    .as_ref()
                    .is_some_and(|ids| ids.contains(&artifact.id)))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "retired native store removal requires explicit Owner selection",
            ));
        }
        let owned_path = self
            .require_cleanup_ownership(artifact)
            .map_err(|error| before_native_cascade_dispatch(item, error))?;
        if artifact.kind == ArtifactKind::Branch {
            let git = artifact
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch binding absent"))?;
            {
                let store = self.inner.store.readers().snapshot()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "branch authority changed",
                    ));
                }
            }
            self.require_detached_cleanup_branch(artifact, git)?;
            // Explicit remote deletion still requires live containment proof.
            let remote_classification = if request.delete_remote {
                let classification = self.cleanup_branch_classification(git).await?;
                if classification.tip != artifact.identity {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "branch tip moved since the plan was retained",
                    ));
                }
                Some(classification)
            } else {
                None
            };
            let expected = (item.reason != "already_absent").then_some(artifact.identity.as_str());
            self.check_cleanup_worker_shutdown()?;
            let retirement = delete_local_branch(
                git,
                expected,
                self.operation_cancellation_receiver(),
                async |creating| {
                    self.inner
                        .store
                        .reserve_branch_retirement(
                            &request.id,
                            artifact,
                            creating,
                            remote_classification
                                .as_ref()
                                .filter(|c| c.present)
                                .map(|c| (c.remote.as_str(), c.url.as_str())),
                        )
                        .await
                },
            )
            .await?;
            return match retirement {
                BranchRetirement::Deleted => Ok(CleanupRemoval::Removed(0)),
                BranchRetirement::AlreadyAbsent(_) if request.delete_remote => Err(Error::new(
                    ErrorCode::BranchAbsent,
                    "local branch is absent",
                )),
                BranchRetirement::AlreadyAbsent(archive) => {
                    Ok(CleanupRemoval::AlreadyAbsent { archive })
                }
            };
        }
        if artifact.kind == ArtifactKind::NativeSession {
            return self
                .cleanup_native_session(principal, item, automatic, &[])
                .await;
        }
        if artifact.kind == ArtifactKind::Worktree {
            return self
                .cleanup_remove_worktree(principal, item, &request.id, automatic)
                .await
                .map(|bytes| {
                    if item.reason == "already_absent" {
                        CleanupRemoval::AlreadyAbsent { archive: None }
                    } else {
                        CleanupRemoval::Removed(bytes)
                    }
                });
        }
        if let Some((missing, parent)) = self.observe_cleanup_directory_absence(artifact)? {
            if item.reason != "already_absent" && missing != Path::new(&artifact.path) {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact ancestor disappeared after planning",
                ));
            }
            let absence_deadline = Instant::now() + CLEANUP_ABSENCE_OBSERVATION_BUDGET;
            {
                let store = self.inner.store.readers().snapshot()?;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            if !eliot_store::Store::generation_directory(artifact) {
                crate::workspace_git::wait_for_absence_grace(absence_deadline).await?;
            }
            let store = self.inner.store.readers().snapshot()?;
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "cleanup authority or generation changed",
                ));
            }
            drop(store);
            crate::workspace_git::confirm_worktree_absence(&missing, &parent).map_err(|error| {
                if error.code == ErrorCode::WorktreePresent {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "artifact reappeared during absence verification",
                    )
                } else {
                    error
                }
            })?;
            return Ok(CleanupRemoval::AlreadyAbsent { archive: None });
        }
        if let Some(expires_at) = artifact.expires_at
            && now_ms() < expires_at
        {
            return Err(Error::new(
                if is_stand_artifact(artifact) {
                    ErrorCode::StandNotExpired
                } else {
                    ErrorCode::NotExpired
                },
                "artifact has not expired",
            ));
        }
        if item.reason == "already_absent" {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "artifact directory reappeared after planning",
            ));
        }
        let retired_anchor = if retired_store {
            Some(self.recheck_retired_opencode_store(artifact).await?)
        } else {
            None
        };
        if is_stand_artifact(artifact) {
            if !cfg!(windows) {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "handle deletion is unavailable on this platform",
                ));
            }
            owned_path
                .as_ref()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "stand directory is no longer held",
                    )
                })?
                .require_identity(&artifact.identity)?;
        }
        let (path, workspace) = self.inner.store.read(|store| {
            let agent = store
                .get_agent(&artifact.agent)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
            let path = self.checked_cleanup_artifact_path(store, &agent, artifact, true)?;
            let workspace = Self::cleanup_git_workspace(
                store,
                &agent,
                retired_store || artifact.is_owned_cleanup_child(),
            )?;
            Ok((path, workspace))
        })?;
        let owned_path = require_same_cleanup_path(owned_path, &path)?;
        Self::check_cleanup_git_paths(&path, workspace).await?;
        if is_stand_artifact(artifact) {
            Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            {
                let store = self.inner.store.readers().snapshot()?;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            return crate::stand_cleanup::apply_stand_artifact(
                &self.inner.data_root,
                owned_path,
                &artifact.identity,
            )
            .await
            .map(CleanupRemoval::Removed);
        }
        #[cfg(windows)]
        {
            let tree = open_cleanup_tree(
                owned_path,
                Duration::from_secs(120),
                is_cargo_target_artifact(artifact),
            )
            .await?;
            if tree.identity != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact directory was substituted",
                ));
            }
            if artifact.kind == ArtifactKind::DataDir {
                // Re-verify at apply time: a live private daemon or a process
                // holding the directory keeps it, even if the lock lapsed at
                // plan time.
                Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            }
            {
                let store = self.inner.store.readers().snapshot()?;
                self.check_cleanup_worker_shutdown()?;
                if let Some(anchor) = &retired_anchor {
                    let current = store.retired_native_store_anchor(&artifact.agent)?;
                    if current.generation != artifact.generation
                        || current.native_scope != anchor.native_scope
                        || current.native_ref != anchor.native_ref
                    {
                        return Err(Error::new(
                            ErrorCode::NativeScopeUnverified,
                            "retired store binding changed after verification",
                        ));
                    }
                }
                let owned_tree =
                    artifact.state == "ownership_root" || artifact.is_owned_cleanup_child();
                if (owned_tree || retired_store) && tree.contains_daemon_lock {
                    return Err(Error::new(
                        ErrorCode::NestedDaemonLock,
                        "owned artifact root contains a private daemon.lock marker",
                    ));
                }
                if store.cleanup_root_has_descendants(artifact)? {
                    return Err(Error::new(
                        ErrorCode::ArtifactRootHasDescendants,
                        "owned artifact root still has retained descendants",
                    ));
                }
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            // The reservation fences resume and competing cleanup while
            // the pinned tree is removed outside Store.
            let router = self.clone();
            tokio::task::spawn_blocking(move || tree.remove(|| router.is_force_requested()))
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Unknown, "cleanup deletion worker did not settle")
                })?
                .map(CleanupRemoval::Removed)
        }
        #[cfg(not(windows))]
        {
            let _ = owned_path;
            let _ = retired_anchor;
            Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ))
        }
    }

    /// Classify one retirement artifact: the planning gate (quiescence,
    /// then the bound-worktree blocker) runs before any preflight, so a
    /// borrowed or assignment-bound worktree stays `keep` and its row is
    /// never fenced `unknown` across a restart. The apply-time recheck in
    /// `cleanup_remove` stays as the second gate.
    async fn classify_retirement_artifact(&self, artifact: ArtifactView) -> CleanupCandidate {
        let mut candidate = CleanupCandidate {
            native_cascade: None,
            stopped_retirement: None,
            artifact,
            bytes: None,
            verdict: "keep".to_owned(),
            reason: "retirement_preflight".to_owned(),
            detail: None,
        };
        if let Err(error) = self.require_cleanup_ownership(&candidate.artifact) {
            candidate.reason = error.code.as_str().to_owned();
            return candidate;
        }
        if candidate.artifact.kind == ArtifactKind::Worktree {
            self.classify_worktree(
                &mut candidate,
                None,
                Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
            )
            .await;
            return candidate;
        }
        let gate = self
            .inner
            .store
            .read(|snapshot| snapshot.retirement_plan_gate(&candidate.artifact));
        match gate {
            Ok(None) => match self
                .cleanup_preflight(&candidate.artifact, CLEANUP_PLAN_MAX_PREFLIGHT)
                .await
            {
                Ok((bytes, absent)) => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else {
                        "retirement_owned_artifact"
                    }
                    .to_owned();
                    candidate.bytes = Some(bytes);
                }
                Err(error) => candidate.reason = error.code.as_str().to_owned(),
            },
            Ok(Some(reason)) => candidate.reason = reason.as_str().to_owned(),
            Err(error) => candidate.reason = error.code.as_str().to_owned(),
        }
        candidate
    }

    /// Retire one assignment Agent's build and temp directories and managed
    /// worktrees after its stop is applied, when the assignment opts in with
    /// `cleanup_on_retire`. This runs inline in the existing stop worker, not
    /// in a second executor: same authority check, same quiescence gate,
    /// same guarded deletion and the same retained receipts as an explicit
    /// `cleanup.plan` + `cleanup.apply` pair. Best effort: a gated-off or
    /// refused item simply stays registered.
    pub(in crate::router) async fn retire_assignment_cleanup(
        &self,
        agent_id: &str,
        generation: i64,
    ) {
        let key = match self
            .inner
            .store
            .read(|snapshot| snapshot.assignment_key_for_agent(agent_id, generation))
        {
            Ok(key) => key,
            Err(_) => return,
        };
        let Some(key) = key else { return };
        let enabled = crate::config::load_automation_config(&self.inner.data_root)
            .map(|config| {
                config
                    .assignments
                    .get(&key)
                    .is_some_and(|assignment| assignment.cleanup_on_retire)
            })
            .unwrap_or(false);
        if !enabled {
            return;
        }
        let agent = match self
            .inner
            .store
            .read(|snapshot| snapshot.get_agent(agent_id))
        {
            Ok(Some(agent)) if agent.generation == generation => agent,
            _ => return,
        };
        if self.record_agent_artifacts(&agent).await.is_err() {
            // Backfill is best effort; registered artifacts still clean up.
        }
        let (inventory, retirement_truncated) = match self
            .inner
            .store
            .read(|snapshot| snapshot.cleanup_retirement_inventory(&agent))
        {
            Ok((artifacts, truncated)) => (artifacts, truncated),
            Err(_) => return,
        };
        let mut plan = empty_cleanup_plan();
        plan.truncated |= retirement_truncated;
        for artifact in inventory {
            if plan.items.len() >= MAX_CLEANUP_ITEMS {
                plan.truncated = true;
                break;
            }
            plan.items
                .push(self.classify_retirement_artifact(artifact).await);
        }
        if !plan.items.iter().any(|item| item.verdict == "safe") {
            return;
        }
        if self
            .inner
            .store
            .retain_cleanup_plan("owner", &plan)
            .await
            .is_err()
        {
            return;
        }
        let apply = CleanupApplyRequest {
            id: ulid::Ulid::generate().to_string(),
            plan_id: plan.plan_id.clone(),
            delete_remote: false,
            artifacts: None,
        };
        let (_, mut response, attempt) = match self
            .inner
            .store
            .begin_cleanup_apply("owner", &apply, false)
            .await
        {
            Ok(applied) => applied,
            Err(_) => return,
        };
        let Some(_attempt) = attempt else {
            return;
        };
        for (index, item) in plan.items.iter().enumerate() {
            if item.verdict != "safe" || response.items[index].outcome != "unknown" {
                continue;
            }
            let outcome = match self.cleanup_remove("owner", item, &apply, false).await {
                Ok(removal) => removal.outcome(item),
                Err(error) => CleanupItemOutcome {
                    native_cascade: item.native_cascade.clone(),
                    native_effects: Vec::new(),
                    artifact_id: item.artifact.id.clone(),
                    detail: None,
                    outcome: if error.code == ErrorCode::Unknown {
                        "unknown"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    bytes_reclaimed: 0,
                },
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            response.items[index] = outcome.clone();
            let _ = self
                .inner
                .store
                .settle_cleanup_item(
                    "owner",
                    &apply,
                    &mut response,
                    &item.artifact,
                    &outcome,
                    None,
                )
                .await;
        }
        if response.bytes_reclaimed > 0 {
            self.signal_disk_reclaimed();
        }
    }
}

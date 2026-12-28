//! Checkpoint preparation inside the existing Task publication owner.
use super::*;
use eliot_core::api::SecretScanKey;
use eliot_store::{
    SecretScanOutcome, TaskCheckpointDisposition, TaskCheckpointPhase, TaskCheckpointStep,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CheckpointProgress {
    Advanced,
    Waiting,
    Terminal,
}

impl CheckpointProgress {
    fn committed(changed: bool) -> Self {
        if changed {
            Self::Advanced
        } else {
            Self::Waiting
        }
    }
}

impl Router {
    /// Run one durable checkpoint phase. The owning repository worker must
    /// keep this step in its slot through readback and local pin release.
    pub(super) async fn advance_task_checkpoint(
        &self,
        id: String,
        shutdown: watch::Receiver<bool>,
    ) -> Result<CheckpointProgress> {
        use crate::workspace_git::branch_retirement::{
            CheckpointPinAction, run_task_checkpoint_ref, task_checkpoint_pin_oid,
        };
        use CheckpointProgress::{Advanced, Terminal, Waiting};
        let Some(step) = self.checkpoint_step(&id).await? else {
            return Ok(Terminal);
        };
        if publication_stopping(&shutdown) {
            return Ok(Waiting);
        }
        let result = match &step.phase {
            TaskCheckpointPhase::Pin | TaskCheckpointPhase::Release { .. } => {
                if step.sender_armed {
                    let (Some(boot), Some(process)) =
                        (step.sender_boot.as_deref(), step.sender_process.as_ref())
                    else {
                        return Ok(Waiting);
                    };
                    if !sender_closed(&id, boot, true, Some(process))? {
                        return Ok(Waiting);
                    }
                    let release = matches!(step.phase, TaskCheckpointPhase::Release { .. });
                    if task_checkpoint_pin_oid(&step).await?.is_some() {
                        // A same-OID pin without its committed receipt is
                        // not proof that this sender created or removed it.
                        let reason = if release {
                            TaskCheckpointDisposition::ReleaseOwnershipUnproven
                        } else {
                            TaskCheckpointDisposition::PinOwnershipUnproven
                        };
                        return self.retain_checkpoint(&step, Some(process), reason).await;
                    }
                    let settled = if release {
                        self.inner
                            .store
                            .settle_task_checkpoint_release(&id, boot, process)
                            .await?
                    } else {
                        self.inner
                            .store
                            .refuse_checkpoint_pin(&id, boot, Some(process))
                            .await?
                    };
                    if !settled {
                        return Ok(Waiting);
                    }
                    if release {
                        self.cleanup_publication_view(&id);
                    }
                    return Ok(Terminal);
                }
                let action = if step.phase == TaskCheckpointPhase::Pin {
                    if let Err(error) = self.checkpoint_current_workspace(&step).await {
                        return self.checkpoint_unsent_error(&step, error).await;
                    }
                    CheckpointPinAction::Create
                } else {
                    CheckpointPinAction::Release
                };
                match run_task_checkpoint_ref(
                    &self.inner.store,
                    &step,
                    action,
                    &boot_id()?,
                    shutdown,
                    tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                )
                .await
                {
                    Ok(()) if matches!(action, CheckpointPinAction::Release) => {
                        self.cleanup_publication_view(&id);
                        return Ok(Terminal);
                    }
                    other => other.map(|()| Advanced),
                }
            }
            TaskCheckpointPhase::Pinned => {
                self.prepare_checkpoint_publication(&step, shutdown).await
            }
            TaskCheckpointPhase::Send { .. } if step.sender_armed => {
                // Without a committed no-effect reply, recovery is read-only.
                self.read_checkpoint_origin(&step, shutdown).await
            }
            TaskCheckpointPhase::Send {
                expected_old,
                scan_key,
                ..
            } => {
                self.send_prepared_checkpoint(&step, expected_old.as_deref(), scan_key, shutdown)
                    .await
            }
            TaskCheckpointPhase::PinFailed
            | TaskCheckpointPhase::Skipped { .. }
            | TaskCheckpointPhase::Retained { .. }
            | TaskCheckpointPhase::PublishedRetained { .. }
            | TaskCheckpointPhase::Released { .. } => {
                self.cleanup_publication_view(&id);
                return Ok(Terminal);
            }
        };
        match result {
            Ok(progress) => Ok(progress),
            Err(error) => {
                let Some(current) = self.checkpoint_step(&id).await? else {
                    return Ok(Terminal);
                };
                if current.sender_armed {
                    return Err(error);
                }
                if current.phase == TaskCheckpointPhase::PinFailed {
                    return Ok(Terminal);
                }
                self.checkpoint_unsent_error(&current, error).await
            }
        }
    }

    async fn checkpoint_unsent_error(
        &self,
        step: &TaskCheckpointStep,
        error: Error,
    ) -> Result<CheckpointProgress> {
        if step.sender_armed || matches!(step.phase, TaskCheckpointPhase::Release { .. }) {
            return Err(error);
        }
        let reason = match error.code {
            ErrorCode::StaleSubject | ErrorCode::IdentityChanged => {
                TaskCheckpointDisposition::ScopeChanged
            }
            ErrorCode::NotAllowed | ErrorCode::Unsupported => {
                TaskCheckpointDisposition::ScopeDenied
            }
            ErrorCode::Conflict => TaskCheckpointDisposition::UnrecognizedRemoteTip,
            ErrorCode::Unavailable
                if error.failure_where.as_deref() == Some("task.checkpoint.scan_prepare") =>
            {
                TaskCheckpointDisposition::ScanUnavailable
            }
            _ => return Err(error),
        };
        self.retain_checkpoint(step, None, reason).await
    }

    async fn retain_checkpoint(
        &self,
        step: &TaskCheckpointStep,
        closed_process: Option<&eliot_core::ProcessIdentity>,
        reason: TaskCheckpointDisposition,
    ) -> Result<CheckpointProgress> {
        let events = self
            .inner
            .store
            .retain_task_checkpoint(step, closed_process, reason)
            .await?;
        if events.is_empty() {
            return Ok(CheckpointProgress::Waiting);
        }
        self.publish_locked(&events);
        self.cleanup_publication_view(&step.input.scope.op_id);
        Ok(CheckpointProgress::Terminal)
    }

    async fn checkpoint_step(&self, id: &str) -> Result<Option<TaskCheckpointStep>> {
        let id = id.to_owned();
        self.read_snapshot(move |store| store.task_checkpoint_step(&id))
            .await
    }

    async fn prepare_checkpoint_publication(
        &self,
        step: &TaskCheckpointStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<CheckpointProgress> {
        self.checkpoint_current_workspace(step).await?;
        let id = &step.input.scope.op_id;
        match self
            .scan_pinned_task_checkpoint(id.clone(), shutdown.clone())
            .await?
        {
            Some((key, SecretScanOutcome::Passed)) => {
                // The executor can push while the scan runs. Observe origin
                // only when we are ready to freeze the lease.
                let git =
                    PublicationGit::open_checkpoint(&self.inner.data_root, step, shutdown).await?;
                let old = git.branch_tip(&step.input.workspace.head_ref).await?;
                self.checkpoint_fast_forward(step, &git, old.as_deref())
                    .await?;
                let base = &step.input.workspace.comparison_base;
                let main = git.checkpoint_main(base, old.is_none()).await?;
                let mut paths = git.checkpoint_history_paths(base, &step.tip, &main).await?;
                let policy = self.secret_policy_snapshot();
                paths.retain(|path| !policy.contains_sensitive_output(path));
                {
                    let mut store = self.inner.store.admission().await;
                    if let Some(mail) = store.prepare_task_checkpoint_send(
                        id,
                        old.as_deref(),
                        &key,
                        &paths,
                        self.inner.mail.limits(),
                        now_ms(),
                    )? {
                        if !mail.events.is_empty() {
                            self.publish_locked(&mail.events);
                            drop(store);
                            self.signal_progress();
                            let router = self.clone();
                            tokio::spawn(async move { router.wake_recipients(&mail.value).await });
                        }
                        return Ok(CheckpointProgress::Advanced);
                    }
                }
                self.retain_checkpoint(step, None, TaskCheckpointDisposition::SendAdmissionChanged)
                    .await
            }
            Some((_, SecretScanOutcome::Finding)) => {
                self.retain_checkpoint(step, None, TaskCheckpointDisposition::ScanFinding)
                    .await
            }
            Some((_, SecretScanOutcome::Unavailable)) => {
                self.retain_checkpoint(step, None, TaskCheckpointDisposition::ScanUnavailable)
                    .await
            }
            None => Ok(CheckpointProgress::Waiting),
        }
    }

    async fn send_prepared_checkpoint(
        &self,
        step: &TaskCheckpointStep,
        expected_old: Option<&str>,
        scan_key: &SecretScanKey,
        shutdown: watch::Receiver<bool>,
    ) -> Result<CheckpointProgress> {
        self.checkpoint_current_workspace(step).await?;
        let mut git =
            PublicationGit::open_checkpoint(&self.inner.data_root, step, shutdown.clone()).await?;
        if step.lease_rejected {
            let observed = git.branch_tip(&step.input.workspace.head_ref).await?;
            let Some(prefix) = observed.as_deref().filter(|oid| Some(*oid) != expected_old) else {
                return self
                    .retain_checkpoint(step, None, TaskCheckpointDisposition::LeaseRejected)
                    .await;
            };
            self.checkpoint_fast_forward(step, &git, Some(prefix))
                .await?;
            if prefix == step.tip {
                return self.checkpoint_tip_saved(step, true).await;
            }
            return self
                .inner
                .store
                .refresh_task_checkpoint_lease(step, prefix)
                .await
                .map(CheckpointProgress::committed);
        }
        self.checkpoint_fast_forward(step, &git, expected_old)
            .await?;
        require_exact_pin(step).await?;
        let prepared = prepare_checkpoint_scan(step).await?;
        if publication_stopping(&shutdown) {
            return Ok(CheckpointProgress::Waiting);
        }
        if prepared.key != *scan_key {
            return self
                .retain_checkpoint(step, None, TaskCheckpointDisposition::ScanChanged)
                .await;
        }
        let scope = &step.input.scope;
        let lease = IntegrationLease::for_checkpoint_send(
            &self.inner.store,
            &scope.op_id,
            boot_id()?,
            prepared.key,
        );
        // Only the exact, native zero-effect rejection can settle without
        // readback. Success and uncertain replies still need the frozen origin.
        let sent = git
            .push_branch(
                scope,
                &step.input.workspace.head_ref,
                expected_old,
                &step.tip,
                lease,
                self.secret_policy_snapshot(),
            )
            .await;
        let Some(current) = self.checkpoint_step(&scope.op_id).await? else {
            return Ok(CheckpointProgress::Terminal);
        };
        if !current.sender_armed {
            if publication_stopping(&shutdown) {
                return Ok(CheckpointProgress::Waiting);
            }
            // The lease either refused before arming or reset after a
            // definite no-spawn; there is no uncertain remote effect.
            return self
                .retain_checkpoint(
                    &current,
                    None,
                    TaskCheckpointDisposition::SendAdmissionChanged,
                )
                .await;
        }
        if let Ok(
            reply @ (PushReply::LeaseLost | PushReply::RemoteRejected | PushReply::AlreadyPresent),
        ) = sent
        {
            let (Some(boot), Some(process)) = (
                current.sender_boot.as_deref(),
                current.sender_process.as_ref(),
            ) else {
                return Ok(CheckpointProgress::Waiting);
            };
            if !sender_closed(&scope.op_id, boot, true, Some(process))? {
                return Ok(CheckpointProgress::Waiting);
            }
            if reply == PushReply::AlreadyPresent {
                return self.checkpoint_tip_saved(&current, true).await;
            }
            if reply == PushReply::RemoteRejected {
                return self
                    .retain_checkpoint(
                        &current,
                        Some(process),
                        TaskCheckpointDisposition::RemoteRejected,
                    )
                    .await;
            }
            return self
                .inner
                .store
                .record_checkpoint_lease_rejection(&current)
                .await
                .map(CheckpointProgress::committed);
        }
        self.read_checkpoint_origin(&current, shutdown).await
    }

    async fn read_checkpoint_origin(
        &self,
        step: &TaskCheckpointStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<CheckpointProgress> {
        use CheckpointProgress::Waiting;
        let TaskCheckpointPhase::Send { expected_old, .. } = &step.phase else {
            return Ok(Waiting);
        };
        if !step.sender_armed {
            return Ok(Waiting);
        }
        let (Some(boot), Some(process)) =
            (step.sender_boot.as_deref(), step.sender_process.as_ref())
        else {
            return Ok(Waiting);
        };
        if !sender_closed(&step.input.scope.op_id, boot, true, Some(process))? {
            return Ok(Waiting);
        }
        // Recovery reads the original frozen registration only. It does not
        // qualify a replacement remote or grant it permission to send.
        let git = PublicationGit::open_checkpoint(&self.inner.data_root, step, shutdown).await?;
        let observed = git.branch_tip(&step.input.workspace.head_ref).await?;
        if observed.as_deref() == Some(step.tip.as_str()) {
            return self.checkpoint_tip_saved(step, false).await;
        }
        // A successful read settles the closed sender. An unprovable new
        // prefix is foreign; neither refusal authorizes another push.
        let reason = match observed.as_deref() {
            Some(oid)
                if Some(oid) != expected_old.as_deref()
                    && !matches!(git.ancestor(oid, &step.tip).await, Ok(true)) =>
            {
                TaskCheckpointDisposition::UnrecognizedRemoteTip
            }
            _ => TaskCheckpointDisposition::PushNotObserved,
        };
        self.retain_checkpoint(step, Some(process), reason).await
    }

    async fn checkpoint_tip_saved(
        &self,
        step: &TaskCheckpointStep,
        already_present: bool,
    ) -> Result<CheckpointProgress> {
        self.inner
            .store
            .settle_task_checkpoint_tip(step, &step.tip, already_present)
            .await
            .map(CheckpointProgress::committed)
    }

    async fn checkpoint_current_workspace(&self, step: &TaskCheckpointStep) -> Result<()> {
        let task = step.input.scope.task.clone();
        let current = self
            .read_snapshot(move |store| store.task_checkpoint_watch(&task))
            .await?;
        if current.as_ref() != Some(&step.input.workspace) {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Checkpoint Task or registered authority changed",
            ));
        }
        self.inner
            .workspaces
            .verify_checkpoint_watch(&step.input.workspace)
            .await
    }

    async fn checkpoint_fast_forward(
        &self,
        step: &TaskCheckpointStep,
        git: &PublicationGit,
        old: Option<&str>,
    ) -> Result<()> {
        let base = &step.input.workspace.comparison_base;
        if !git.ancestor(base, &step.tip).await?
            || git.commit_tree_oid(&step.tip).await? != step.input.tree
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Checkpoint range differs from its frozen comparison base or tree",
            ));
        }
        if let Some(old) = old
            && old != step.tip
            && (!git.has_commit(old).await?
                || !git.ancestor(base, old).await?
                || !git.ancestor(old, &step.tip).await?)
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Checkpoint is not a fast-forward of its admitted origin range",
            ));
        }
        Ok(())
    }

    pub(super) async fn scan_pinned_task_checkpoint(
        &self,
        id: String,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<(SecretScanKey, SecretScanOutcome)>> {
        if publication_stopping(&shutdown) {
            return Ok(None);
        }
        let read = async || {
            self.read_snapshot({
                let id = id.clone();
                move |store| store.task_checkpoint_step(&id)
            })
            .await
        };
        let Some(step) = read().await? else {
            return Ok(None);
        };
        if step.phase != TaskCheckpointPhase::Pinned {
            return Ok(None);
        }
        let lock = self.inner.workspaces.check_lock(&step.transport.common_dir);
        let _scan = lock.lock().await;
        if publication_stopping(&shutdown) || read().await?.as_ref() != Some(&step) {
            return Ok(None);
        }
        require_exact_pin(&step).await?;
        let prepared = prepare_checkpoint_scan(&step).await?;
        let outcome = self
            .run_task_scan(
                &step.input.scope,
                &prepared,
                self.secret_policy_snapshot(),
                shutdown,
            )
            .await?;
        if outcome == Some(SecretScanOutcome::Passed) {
            require_exact_pin(&step).await?;
        }
        Ok(outcome.map(|outcome| (prepared.key, outcome)))
    }
}

async fn prepare_checkpoint_scan(step: &TaskCheckpointStep) -> Result<PreparedSecretScan> {
    PreparedSecretScan::for_publication(
        &step.transport.canonical_checkout,
        &step.transport.common_dir,
        [
            &step.input.workspace.comparison_base,
            &step.input.tree,
            &step.tip,
        ],
        None,
        None,
    )
    .await
    .map_err(|error| {
        if error.code == ErrorCode::Unavailable {
            // No scanner has been admitted by preparation. Retain the exact
            // pin rather than occupying the repository slot with an unsendable
            // checkpoint. Scanner and sender custody are rechecked in Store.
            error.with_where("task.checkpoint.scan_prepare")
        } else {
            error
        }
    })
}

async fn require_exact_pin(step: &TaskCheckpointStep) -> Result<()> {
    if crate::workspace_git::branch_retirement::task_checkpoint_pin_oid(step)
        .await?
        .as_deref()
        != Some(step.tip.as_str())
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Task checkpoint pin no longer names its frozen commit",
        ));
    }
    Ok(())
}

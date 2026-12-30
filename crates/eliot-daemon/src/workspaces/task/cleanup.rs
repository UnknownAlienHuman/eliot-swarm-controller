//! Performs and reads back released Workspace cleanup.

use super::*;
use crate::git_integration::{IntegrationLease, boot_id, sender_closed};
use crate::platform::script_file::Directory;
use crate::scripts::process::run_integration_process_with_input;
use eliot_core::Event;
use eliot_core::api::is_git_oid;
use eliot_store::{TaskCleanupEffect as Effect, TaskCleanupStep};
impl WorkspaceManager {
    async fn cleanup_step(&self, id: String) -> Result<TaskCleanupStep> {
        crate::common::read_snapshot(&self.inner.projection_readers, move |store| {
            store.task_cleanup_step(&id)
        })
        .await
    }

    async fn matches_retained_task_card(
        &self,
        workspace: &TaskWorkspaceCustody,
        bytes: &[u8],
    ) -> Result<bool> {
        let scope = &workspace.scope;
        // Use the card's revision only as a lookup key. The exact Attempt's
        // retained definition must reproduce all of the bytes before removal.
        let revision = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.strip_prefix("+++\n"))
            .and_then(|text| text.split_once("\n+++\n"))
            .and_then(|(header, _)| toml::from_str::<toml::Table>(header).ok())
            .and_then(|header| header.get("rev").and_then(toml::Value::as_integer))
            .unwrap_or(workspace.attempt.authorized_rev);
        self.inner.store.read(|snapshot| {
            let retained;
            let definition = if revision == workspace.attempt.authorized_rev
                && let Some(definition) = &workspace.task_definition
            {
                definition
            } else {
                retained = snapshot.task_cleanup_card_definition(scope, revision)?;
                let Some(definition) = &retained else {
                    return Ok(false);
                };
                definition
            };
            crate::work_truth::matches_workspace_card(
                workspace,
                revision,
                definition,
                snapshot
                    .task_request_history(&scope.task, revision)?
                    .as_ref(),
                bytes,
            )
        })
    }

    pub(crate) async fn cleanup_task_workspace(
        &self,
        scope: &CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        let update_accepted =
            crate::update_backup::task_workspace_update_accepted(&self.inner.data_root)
                .unwrap_or(false);
        let id = self
            .inner
            .store
            .plan_task_cleanup(
                scope,
                update_accepted,
                &super::super::task_cleanup_root_key(&self.inner.data_root),
            )
            .await?;
        let Some(id) = id else { return Ok(false) };
        self.finish_checkout(id, false, shutdown).await
    }

    pub(crate) async fn finish_checkout(
        &self,
        id: String,
        discard: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        let step = self.cleanup_step(id).await?;
        if discard && (step.effect != Effect::RemoveWorktree || step.reconciling()) {
            return Err(identity_changed());
        }
        let mut events = Vec::new();
        let result = self
            .drive_task_cleanup(&step, shutdown, &mut events, discard)
            .await;
        let settlement = match result {
            Ok(Some(applied)) => {
                self.inner
                    .store
                    .settle_task_cleanup_effect(&step.id, applied)
                    .await?
            }
            Ok(None) => Vec::new(),
            Err(error) => {
                let reason = match error.code {
                    ErrorCode::Dirty => "dirty_workspace",
                    _ => error.code.as_str(),
                };
                let events = self
                    .inner
                    .store
                    .defer_task_cleanup(&step.id, reason)
                    .await?;
                if discard {
                    self.inner.bus.publish(&events);
                    return Err(error);
                }
                events
            }
        };
        events.extend(settlement);
        self.inner.bus.publish(&events);
        Ok(true)
    }

    /// Reclaim a remaining empty directory through the managed path. Swarm
    /// made it and there is nothing to verify or retain; remove_dir only
    /// succeeds for an empty directory, so a file appearing concurrently, a
    /// mount point or any other content errors visibly instead of deleting
    /// anything. Anything but an empty directory is left untouched.
    fn remove_empty_task_worktree_dir(data_root: &Path, worktree_path: &str) -> Result<()> {
        let path = Path::new(worktree_path);
        let usable = std::fs::symlink_metadata(path)
            .map(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
            .unwrap_or(false);
        if !usable {
            return Ok(());
        }
        require_managed_cleanup_path(data_root, path)?;
        match std::fs::remove_dir(path) {
            Ok(()) => Ok(()),
            // Vanished concurrently, or a file appeared concurrently: the
            // ordinary flow below observes the path as it is now.
            Err(_) if Self::gone_or_filled(path) => Ok(()),
            Err(error) => Err(problem(
                ErrorCode::PlatformIo,
                &format!("Task worktree directory cannot be reclaimed: {worktree_path} ({error})"),
            )),
        }
    }

    fn gone_or_filled(path: &Path) -> bool {
        match std::fs::symlink_metadata(path) {
            Err(error) => error.kind() == std::io::ErrorKind::NotFound,
            Ok(metadata) => {
                metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && std::fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_some())
            }
        }
    }

    async fn drive_task_cleanup(
        &self,
        step: &TaskCleanupStep,
        shutdown: watch::Receiver<bool>,
        events: &mut Vec<Event>,
        discard: bool,
    ) -> Result<Option<bool>> {
        if !step.quiescent {
            return Err(problem(
                ErrorCode::AgentNotQuiescent,
                "Task Workspace has no confirmed writer exit",
            ));
        }
        let workspace = &step.workspace;
        let input = workspace.git_preparation()?;
        let (branch, bound) = self
            .task_workspace_branch(&workspace.scope, workspace.attempt.role)
            .await?;
        if input.project != workspace.project_id || input.requested_branch != branch {
            return Err(identity_changed());
        }
        if !task_workspace_path_matches(
            &self.inner.data_root,
            &workspace.scope,
            workspace.attempt.role,
            &input.worktree_path,
            bound,
        ) {
            let root = super::super::task_cleanup_root_key(&self.inner.data_root);
            if !step.reconciling()
                && eliot_core::task_checkout_outside_root(&root, &input.worktree_path)
            {
                let change = self
                    .inner
                    .store
                    .park_task_cleanup_outside_root(
                        &step.id,
                        &workspace.scope,
                        &root,
                        &input.worktree_path,
                    )
                    .await?;
                if change.value {
                    events.extend(change.events);
                    return Ok(None);
                }
            }
            return Err(identity_changed());
        }
        prove_task_workspace_mutator_exit(&workspace.scope, workspace.workspace_process.as_ref())
            .await?;
        // A remaining empty directory is not a checkout: Swarm made it and
        // there is nothing to verify or retain. Reclaim it through the
        // managed path so the ordinary flow below observes it as absent.
        // Anything else is left for that flow, which names it.
        Self::remove_empty_task_worktree_dir(&self.inner.data_root, &input.worktree_path)?;
        let mut preparation = input;
        preparation.phase = WorkspacePhase::Removing;
        let mut git = TaskCleanupGit::new(preparation, &step.archive_ref)?;
        let deadline = Instant::now() + GIT_TIME;
        // The backing repository is provably absent, so any ref read
        // failure is caused by that: a surviving checkout can no longer be
        // verified, and an absent one leaves nothing to clean. Name the
        // missing repository with a visible wait instead of retrying the
        // raw read error. A refused park keeps the same wait: the step and
        // the worktree stay untouched either way. Only an unreadable
        // worktree parent or a checkout that reappears mid-check keeps the
        // retry below. A returned repository fails the absence proof and
        // re-enters the ordinary flow.
        let refs = match git.refs(deadline).await {
            Err(error)
                if matches!(
                    frozen_worktree_repository_absent(&git.preparation),
                    Ok(true)
                ) =>
            {
                let worktree = Path::new(&git.preparation.worktree_path);
                match observe_worktree_absence(worktree) {
                    Ok(Some(parent)) => {
                        if confirm_worktree_absence(worktree, &parent).is_err() {
                            return Err(error);
                        }
                        let closed = self.inner.store.park_missing_task_repository(step).await?;
                        if !closed.value {
                            // Both paths are provably absent but this step
                            // cannot park (for example a parked Attempt keeps
                            // its row): leave a visible wait with no timer
                            // instead of retrying the raw read error.
                            events.extend(
                                self.inner
                                    .store
                                    .defer_task_cleanup(&step.id, "repository_absent")
                                    .await?,
                            );
                            return Ok(None);
                        }
                        events.extend(closed.events);
                        return Ok(None);
                    }
                    Ok(None) => {
                        events.extend(
                            self.inner
                                .store
                                .defer_task_cleanup(&step.id, "repository_absent")
                                .await?,
                        );
                        return Ok(None);
                    }
                    Err(_) => return Err(error),
                }
            }
            result => result?,
        };
        // A reviewer can check out the candidate detached. Archive both tips
        // atomically, keeping the launch branch as the journal's original OID.
        if workspace.attempt.role == eliot_core::AttemptRole::Reviewer
            && workspace.wip.is_none()
            && step.removal_wip().is_none()
            && step.effect != Effect::RemoveBranch
        {
            let detached = if step.effect == Effect::Archive && refs.archive.is_none() {
                git.workspace
                    .reviewer_head(&git.preparation, deadline)
                    .await?
            } else {
                refs.detached.clone()
            };
            if let Some(head) = detached {
                if refs.branch.as_deref() != Some(&git.preparation.base_oid) {
                    return Err(identity_changed());
                }
                git.workspace.pin_detached_cleanup(head);
            }
        }
        if step.reconciling() {
            return git.reconcile(step, &self.inner.data_root).await.map(Some);
        }

        let tip = match step.tip.as_ref() {
            Some(tip) => tip.clone(),
            None => {
                let head = git.retained_tip().await?;
                if let Some(wip) = &workspace.wip {
                    require_task_wip(&git.preparation, wip, &head).await?;
                    wip.commit.clone()
                } else {
                    head
                }
            }
        };
        let branch_tip = step.branch_tip(&tip);
        let mutation = match step.effect {
            Effect::Archive if refs.archive.as_deref() == Some(&tip) => None,
            Effect::Archive if refs.archive.is_some() => {
                return Err(problem(
                    ErrorCode::ArchiveCollision,
                    "Task archive ref already has a different tip",
                ));
            }
            Effect::Archive => {
                if refs.branch.as_deref() != Some(branch_tip)
                    || git.retained_tip().await? != branch_tip
                {
                    return Err(identity_changed());
                }
                let detached = git
                    .workspace
                    .detached_cleanup()
                    .map_or_else(String::new, |head| {
                        format!("option no-deref\ncreate {}-detached {head}\n", git.archive)
                    });
                Some(format!(
                    "start\noption no-deref\nverify {} {branch_tip}\noption no-deref\ncreate {} {tip}\n{detached}prepare\ncommit\n",
                    git.branch, git.archive
                ))
            }
            Effect::RemoveWorktree => {
                git.require_archive(&refs, &tip, deadline).await?;
                if refs
                    .branch
                    .as_deref()
                    .is_some_and(|branch| branch != branch_tip)
                {
                    return Err(identity_changed());
                }
                None
            }
            Effect::RemoveBranch => {
                git.require_archive(&refs, &tip, deadline).await?;
                git.require_unused_branch(branch_tip, refs.branch.as_deref(), deadline)
                    .await?;
                if refs.branch.is_some()
                    && git
                        .read_git(&["rev-list", "-1", branch_tip, "--not", "HEAD"], deadline)
                        .await?
                        .is_empty()
                {
                    Some(format!(
                        "option no-deref\ndelete {} {branch_tip}\n",
                        git.branch
                    ))
                } else {
                    None
                }
            }
        };
        let remove = step.effect == Effect::RemoveWorktree
            && !git
                .checkout_absent(refs.branch.as_deref(), branch_tip)
                .await;
        if remove {
            let path = Path::new(&git.preparation.worktree_path);
            require_managed_cleanup_path(&self.inner.data_root, path)?;
            let card = path.join(".swarm/task.md");
            if !discard && card.exists() {
                let dir = Directory::open(&path.join(".swarm"))?;
                let bytes = crate::platform::script_file::read(&mut dir.file("task.md")?)?;
                if !self.matches_retained_task_card(workspace, &bytes).await? {
                    return Err(problem(ErrorCode::Dirty, "Task card has uncommitted edits"));
                }
            }
        }
        if *shutdown.borrow() {
            return Err(problem(
                ErrorCode::Unavailable,
                "Task cleanup was deferred during daemon shutdown",
            ));
        }
        let update_accepted =
            crate::update_backup::task_workspace_update_accepted(&self.inner.data_root)
                .unwrap_or(false);
        let boot = boot_id()?;
        let admission = self
            .inner
            .store
            .begin_task_cleanup_effect(
                &step.id,
                step.effect,
                (&tip, git.workspace.detached_cleanup(), mutation.is_some()),
                &boot,
                update_accepted,
            )
            .await?;
        events.extend(admission.events);
        if !admission.value {
            return Ok(None);
        }

        if remove {
            let command = git
                .workspace
                .prepare_remove(
                    &git.preparation,
                    git.workspace.detached_cleanup().unwrap_or(branch_tip),
                    discard,
                    deadline,
                )
                .await?;
            self.run_cleanup_git(&step.id, command, Vec::new(), shutdown)
                .await;
        } else if let Some(transaction) = mutation {
            let command = git.prepare_ref_transaction(deadline).await?;
            self.run_cleanup_git(&step.id, command, transaction.into_bytes(), shutdown)
                .await;
        } else if step.effect == Effect::RemoveBranch {
            return Ok(Some(true));
        }
        let sent = self.cleanup_step(step.id.clone()).await?;
        git.reconcile(&sent, &self.inner.data_root).await.map(Some)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Task Workspace hands each prepared Git effect to its journaled process lease."
    )]
    async fn run_cleanup_git(
        &self,
        id: &str,
        command: Command,
        input: Vec<u8>,
        shutdown: watch::Receiver<bool>,
    ) {
        let lease = IntegrationLease::for_task_step(&self.inner.store, id);
        let _ = run_integration_process_with_input(
            command,
            input,
            Arc::new(SecretPolicy::default()),
            shutdown,
            lease,
        )
        .await;
    }
}

struct CleanupRefs {
    branch: Option<String>,
    archive: Option<String>,
    detached: Option<String>,
}

struct TaskCleanupGit {
    workspace: WorkspaceGit,
    preparation: WorkspacePreparation,
    probe: GitProbe,
    branch: String,
    archive: String,
}

impl TaskCleanupGit {
    fn new(preparation: WorkspacePreparation, archive_ref: &str) -> Result<Self> {
        Ok(Self {
            workspace: WorkspaceGit::new()?,
            probe: GitProbe::new()?,
            branch: format!("refs/heads/{}", preparation.requested_branch),
            archive: archive_ref.to_owned(),
            preparation,
        })
    }

    fn binding(&self) -> GitBinding<'_> {
        let common = Path::new(&self.preparation.repo_common_dir);
        GitBinding {
            git_dir: common,
            common_dir: common,
        }
    }

    async fn refs(&self, deadline: Instant) -> Result<CleanupRefs> {
        let detached = format!("{}-detached", self.archive);
        let bytes = self
            .read_git(
                &[
                    "for-each-ref",
                    "--format=%(refname)%00%(objectname)%00%(symref)",
                    &self.branch,
                    &self.archive,
                    &detached,
                ],
                deadline,
            )
            .await?;
        let mut refs = CleanupRefs {
            branch: None,
            archive: None,
            detached: None,
        };
        for line in bytes.split(|byte| *byte == b'\n') {
            let mut fields = line
                .strip_suffix(b"\r")
                .unwrap_or(line)
                .split(|byte| *byte == 0);
            let slot = match fields.next() {
                Some(name) if name == self.branch.as_bytes() => &mut refs.branch,
                Some(name) if name == self.archive.as_bytes() => &mut refs.archive,
                Some(name) if name == detached.as_bytes() => &mut refs.detached,
                _ => continue,
            };
            let oid = fields
                .next()
                .and_then(|oid| std::str::from_utf8(oid).ok())
                .filter(|oid| is_git_oid(oid))
                .ok_or_else(identity_changed)?;
            if fields.next() != Some(b"")
                || fields.next().is_some()
                || slot.replace(oid.to_owned()).is_some()
            {
                return Err(identity_changed());
            }
        }
        Ok(refs)
    }

    async fn read_git(&self, args: &[&str], deadline: Instant) -> Result<Vec<u8>> {
        let output = self
            .probe
            .workspace_command_bound(
                Path::new(&self.preparation.repo_path),
                args,
                self.binding(),
                deadline,
            )
            .await?;
        if output.code == 0 {
            Ok(output.stdout)
        } else {
            Err(unknown_effect())
        }
    }

    /// Read back a staged move: the live path must be gone, the staged path
    /// must be a directory, and Git registration must name the staged copy
    /// and not the live one. Anything else defers instead of deleting.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares a CAS transaction for the owned Workspace refs."
    )]
    async fn prepare_ref_transaction(&self, deadline: Instant) -> Result<Command> {
        self.probe
            .prepare_workspace_command(
                Path::new(&self.preparation.repo_path),
                &["update-ref", "--stdin"],
                self.binding(),
                deadline,
            )
            .await
    }
    async fn retained_tip(&self) -> Result<String> {
        match self.workspace.inspect_retained(&self.preparation).await {
            WorkspaceCreationOutcome::Verified { head, .. } => {
                if self.workspace.detached_cleanup().is_some() {
                    Ok(self.preparation.base_oid.clone())
                } else {
                    Ok(head)
                }
            }
            WorkspaceCreationOutcome::Unknown { code, message, .. }
                if code == ErrorCode::Unavailable.as_str() =>
            {
                Err(problem(ErrorCode::Unavailable, &message))
            }
            _ => Err(identity_changed()),
        }
    }

    async fn require_archive(
        &self,
        refs: &CleanupRefs,
        tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        if refs.archive.as_deref() != Some(tip)
            || self
                .workspace
                .detached_cleanup()
                .is_some_and(|head| refs.detached.as_deref() != Some(head))
        {
            return Err(problem(
                ErrorCode::ArchiveCollision,
                "Task archive ref no longer preserves the frozen tip",
            ));
        }
        let kind = self.read_git(&["cat-file", "-t", tip], deadline).await?;
        if !matches!(kind.as_slice(), b"commit\n" | b"commit\r\n") {
            return Err(identity_changed());
        }
        Ok(())
    }

    async fn checkout_absent(&self, branch: Option<&str>, tip: &str) -> bool {
        let expected = if branch.is_some() {
            RemovalBranch::At(tip)
        } else {
            RemovalBranch::Absent
        };
        matches!(
            self.workspace
                .inspect_removal(&self.preparation, expected)
                .await,
            WorkspaceRemovalOutcome::Removed { .. }
        )
    }

    async fn require_unused_branch(
        &self,
        tip: &str,
        branch: Option<&str>,
        deadline: Instant,
    ) -> Result<()> {
        if !self.checkout_absent(branch, tip).await {
            return Err(unknown_effect());
        }
        let list = self
            .read_git(&["worktree", "list", "--porcelain", "-z"], deadline)
            .await?;
        let branch_line = format!("branch {}", self.branch);
        if !list.ends_with(b"\0\0")
            || list
                .split(|byte| *byte == 0)
                .any(|field| field == branch_line.as_bytes())
        {
            return Err(identity_changed());
        }
        Ok(())
    }

    async fn reconcile(&self, step: &TaskCleanupStep, data_root: &Path) -> Result<bool> {
        let tip = step
            .tip
            .as_deref()
            .filter(|tip| is_git_oid(tip))
            .ok_or_else(identity_changed)?;
        require_closed_sender(step)?;
        let deadline = Instant::now() + GIT_TIME;
        let refs = self.refs(deadline).await?;
        let branch_tip = step.branch_tip(tip);
        match step.effect {
            Effect::Archive
                if refs.archive.is_none()
                    && refs.branch.as_deref() == Some(branch_tip)
                    && self.retained_tip().await? == branch_tip =>
            {
                Ok(false)
            }
            Effect::Archive => {
                self.require_archive(&refs, tip, deadline).await?;
                Ok(true)
            }
            Effect::RemoveWorktree => {
                self.require_archive(&refs, tip, deadline).await?;
                if step.sender_started {
                    self.workspace
                        .finish_removed_directory(data_root, &self.preparation)
                        .await?;
                }
                if self
                    .checkout_absent(refs.branch.as_deref(), branch_tip)
                    .await
                {
                    return Ok(true);
                }
                Err(unknown_effect())
            }
            Effect::RemoveBranch => {
                self.require_archive(&refs, tip, deadline).await?;
                self.require_unused_branch(branch_tip, refs.branch.as_deref(), deadline)
                    .await?;
                Ok(refs.branch.is_none())
            }
        }
    }
}

fn require_closed_sender(step: &TaskCleanupStep) -> Result<()> {
    let boot = step.sender_boot.as_deref().ok_or_else(unknown_effect)?;
    if !sender_closed(
        &step.id,
        boot,
        step.sender_armed,
        step.sender_process.as_ref(),
    )? {
        return Err(unknown_effect());
    }
    Ok(())
}

fn identity_changed() -> Error {
    problem(
        ErrorCode::IdentityChanged,
        "Task cleanup could not verify the exact Workspace and its refs",
    )
}

fn unknown_effect() -> Error {
    problem(
        ErrorCode::Unknown,
        "Task cleanup needs authoritative Workspace and Git readback",
    )
}

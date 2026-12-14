//! Performs and reads back released Workspace and superseded publication cleanup.

use super::*;
use crate::git_integration::{IntegrationLease, boot_id, sender_closed};
use crate::platform::script_file::Directory;
use crate::scripts::process::run_integration_process_with_input;
use eliot_core::api::is_git_oid;
use eliot_core::{Event, workspace_path_key};
use eliot_store::{TaskCleanupEffect as Effect, TaskCleanupStep};

enum RemoteCleanup {
    PrClosed(u64),
    Branch(Option<String>),
}

struct TaskRemovalPreflight {
    card: Option<(Directory, Vec<u8>)>,
    #[cfg(windows)]
    caches: Option<crate::workspace_git::TaskCleanupCaches>,
}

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
            .and_then(|header| header.get("rev").and_then(toml::Value::as_integer));
        let Some(revision) = revision else {
            return Ok(false);
        };
        let definition = self
            .inner
            .store
            .lock()
            .await
            .task_cleanup_card_definition(scope, revision)?;
        let Some(definition) = definition else {
            return Ok(false);
        };
        let expected =
            crate::work_truth::render_task_definition(&scope.task, revision, &definition)?;
        Ok(crate::work_truth::matches_workspace_card(
            workspace,
            expected.as_bytes(),
            bytes,
        ))
    }

    pub(crate) async fn cleanup_task_workspace(
        &self,
        scope: &CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        let update_accepted =
            crate::update_backup::task_workspace_update_accepted(&self.inner.data_root)
                .unwrap_or(false);
        let id =
            self.inner
                .store
                .lock()
                .await
                .plan_task_cleanup(scope, now_ms(), update_accepted)?;
        let Some(id) = id else { return Ok(false) };
        // Read the committed journal entry and its Runtime, WIP and custody
        // together. Effect admission rechecks the live step under the writer.
        let step = self.cleanup_step(id).await?;
        if step.effect == Effect::RemoveRemoteBranch {
            let result = self.drive_remote_cleanup(&step, shutdown).await;
            let events = match result {
                Ok(RemoteCleanup::PrClosed(number)) => {
                    self.inner.store.lock().await.confirm_cleanup_pr_closed(
                        &step.id,
                        number,
                        now_ms(),
                    )?;
                    Vec::new()
                }
                Ok(RemoteCleanup::Branch(tip)) => {
                    let events = self.inner.store.lock().await.settle_remote_cleanup(
                        &step.id,
                        tip.as_deref(),
                        now_ms(),
                    )?;
                    task_publication::cleanup(&self.inner.data_root, &step.id);
                    events
                }
                Err(error) => {
                    let reason = match error.code {
                        ErrorCode::SourceIntegrity | ErrorCode::NotAllowed => "remote_unverified",
                        _ => "remote_unreadable",
                    };
                    self.inner
                        .store
                        .lock()
                        .await
                        .defer_task_cleanup(&step.id, reason, now_ms())?
                }
            };
            self.inner.bus.publish(&events);
            return Ok(true);
        }
        let mut events = Vec::new();
        let result = self.drive_task_cleanup(&step, shutdown, &mut events).await;
        let settlement = match result {
            Ok(Some(applied)) => self.inner.store.lock().await.settle_task_cleanup_effect(
                &step.id,
                applied,
                now_ms(),
            )?,
            Ok(None) => Vec::new(),
            Err(error) => {
                let reason = match error.code {
                    ErrorCode::Dirty => "dirty_workspace",
                    _ => error.code.as_str(),
                };
                self.inner
                    .store
                    .lock()
                    .await
                    .defer_task_cleanup(&step.id, reason, now_ms())?
            }
        };
        events.extend(settlement);
        self.inner.bus.publish(&events);
        Ok(true)
    }

    async fn drive_remote_cleanup(
        &self,
        step: &TaskCleanupStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<RemoteCleanup> {
        let gh = self.inner.store.lock().await.verify_remote_cleanup(step)?;
        let scope = &step.workspace.scope;
        let head = step.remote_head()?;
        let short = head
            .strip_prefix("refs/heads/")
            .ok_or_else(identity_changed)?;
        let remote = step.remote.as_ref().ok_or_else(identity_changed)?;
        let policy = Arc::new(SecretPolicy::default());
        let mut expected = step
            .tip
            .as_deref()
            .filter(|oid| is_git_oid(oid))
            .ok_or_else(identity_changed)?;
        if step.reconciling {
            require_closed_sender(step)?;
            if step.closing_pr().is_some() {
                return confirm_closed_pr(step, &gh, &policy, shutdown).await;
            }
        }
        let mut git = task_publication::PublicationGit::open_cleanup(
            &self.inner.data_root,
            &step.id,
            remote,
            shutdown.clone(),
        )
        .await?;
        if step.reconciling {
            return Ok(RemoteCleanup::Branch(git.branch_tip(head).await?));
        }
        let tip = git.branch_tip(head).await?;
        if let Some(oid) = tip.as_deref() {
            if !self
                .inner
                .store
                .lock()
                .await
                .remote_cleanup_tip_matches(step, oid)?
            {
                return Ok(RemoteCleanup::Branch(tip));
            }
            expected = oid;
        }
        let pr = task_publication::read_cleanup_pr(
            &gh,
            remote,
            short,
            expected,
            None,
            &policy,
            shutdown.clone(),
        )
        .await?;
        if pr.is_none() && tip.is_none() {
            return Ok(RemoteCleanup::Branch(None));
        }
        git.qualify_hardened(eliot_store::IntegrationPhase::BranchPlanned, policy.clone())
            .await?;
        let boot = boot_id()?;
        if *shutdown.borrow() {
            return Err(unknown_effect());
        }
        self.inner.store.lock().await.begin_remote_cleanup(
            &step.id,
            expected,
            pr,
            &boot,
            now_ms(),
        )?;
        let lease = IntegrationLease::for_task_step(&self.inner.store, &step.id);
        let Some(number) = pr else {
            let _ = git
                .delete_branch(scope, head, expected, lease, policy)
                .await;
            require_closed_sender(&self.cleanup_step(step.id.clone()).await?)?;
            return Ok(RemoteCleanup::Branch(git.branch_tip(head).await?));
        };
        let _ = task_publication::close_cleanup_pr(
            &gh,
            number,
            &remote.canonical_checkout,
            &policy,
            shutdown.clone(),
            lease,
        )
        .await;
        let sent = self.cleanup_step(step.id.clone()).await?;
        require_closed_sender(&sent)?;
        // The journal froze the exact PR and its head before the send.
        confirm_closed_pr(&sent, &gh, &policy, shutdown).await
    }

    async fn drive_task_cleanup(
        &self,
        step: &TaskCleanupStep,
        shutdown: watch::Receiver<bool>,
        events: &mut Vec<Event>,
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
        if input.project != workspace.project_id
            || input.requested_branch != branch
            || !task_workspace_path_matches(
                &self.inner.data_root,
                &workspace.scope,
                workspace.attempt.role,
                &input.worktree_path,
                bound,
            )
        {
            return Err(identity_changed());
        }
        prove_task_workspace_mutator_exit(&workspace.scope, workspace.workspace_process.as_ref())
            .await?;
        let mut preparation = input;
        preparation.phase = WorkspacePhase::Removing;
        let mut git = TaskCleanupGit::new(preparation, &step.archive_ref)?;
        let deadline = Instant::now() + GIT_TIME;
        let refs = git.refs(deadline).await?;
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
        if step.reconciling {
            return git.reconcile(self, step).await.map(Some);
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
            Effect::RemoveRemoteBranch => return Err(identity_changed()),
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
                refs.branch.as_ref().map(|_| format!("start\noption no-deref\nverify {} {tip}\noption no-deref\ndelete {} {branch_tip}\nprepare\ncommit\n", git.archive, git.branch))
            }
        };

        let preflight = if step.effect == Effect::RemoveWorktree
            && !git
                .checkout_absent(refs.branch.as_deref(), branch_tip)
                .await
        {
            require_managed_cleanup_path(
                &self.inner.data_root,
                Path::new(&git.preparation.worktree_path),
            )?;
            if let Some(wip) = step.removal_wip() {
                retain_task_wip(&git.preparation, wip).await?;
            }
            match git
                .preflight_removal(self, step, branch_tip, deadline)
                .await
            {
                Ok(preflight) => Some(preflight),
                Err(error)
                    if error.code == ErrorCode::Dirty
                        && step.can_capture_removal_wip()
                        && git.workspace.detached_cleanup().is_none() =>
                {
                    let Some(wip) = self.prepare_workspace_wip(workspace, shutdown).await? else {
                        return Err(error);
                    };
                    if wip.parent != branch_tip {
                        return Err(identity_changed());
                    }
                    self.inner
                        .store
                        .lock()
                        .await
                        .plan_task_cleanup_wip(&step.id, wip)?;
                    // Re-enter from the durable plan, including after a crash.
                    // No card, cache or checkout has been removed yet.
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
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
        let admission = self.inner.store.lock().await.begin_task_cleanup_effect(
            &step.id,
            step.effect,
            &tip,
            &boot,
            now_ms(),
            update_accepted,
        )?;
        events.extend(admission.events);
        if !admission.value {
            return Ok(None);
        }

        if let Some(preflight) = preflight {
            let refs = git.refs(deadline).await?;
            git.require_archive(&refs, &tip, deadline).await?;
            if let Some((parent, bytes)) = preflight.card {
                self.inner
                    .store
                    .lock()
                    .await
                    .require_task_cleanup_effect(&step.id)?;
                parent.remove_file("task.md", &bytes)?;
            }
            #[cfg(windows)]
            if let Some(caches) = preflight.caches {
                self.inner
                    .store
                    .lock()
                    .await
                    .require_task_cleanup_effect(&step.id)?;
                Self::remove_task_tagged_caches(caches, deadline).await?;
            }
            let covered = removal_coverage(step, branch_tip);
            if let Some(wip) = covered {
                // Covered dirt: move aside first so racing writers lose the
                // path, then verify and delete only the staged copy. Anything
                // changed after the live proof travels with the move and fails
                // the staged re-proof instead of being force-deleted.
                let staged =
                    covered_staging_path(&git.preparation.worktree_path, &step.id).ok_or_else(
                        || {
                            problem(
                                ErrorCode::Dirty,
                                "covered worktree staging path is unavailable; refusing to force-delete",
                            )
                        },
                    )?;
                require_managed_cleanup_path(&self.inner.data_root, &staged)?;
                if std::fs::symlink_metadata(&staged).is_ok()
                    || git.discover_staged_sibling(deadline).await?.is_some()
                {
                    return Err(problem(
                        ErrorCode::Dirty,
                        "staged covered worktree already present; refusing to overwrite",
                    ));
                }
                let staged_text = staged.to_str().ok_or_else(|| {
                    problem(
                        ErrorCode::Dirty,
                        "staged covered worktree path is not text; refusing to force-delete",
                    )
                })?;
                // The move is a filesystem and Git administrative write, so it
                // runs under the journaled cleanup sender like every other
                // effect: after a daemon loss, reconcile proves this sender
                // settled before trusting any readback.
                let move_command = git
                    .probe
                    .prepare_workspace_command(
                        Path::new(&git.preparation.repo_path),
                        &[
                            "worktree",
                            "move",
                            &git.preparation.worktree_path,
                            staged_text,
                        ],
                        git.binding(),
                        deadline,
                    )
                    .await
                    .map_err(|_| {
                        problem(
                            ErrorCode::Dirty,
                            "covered worktree move aside failed; refusing to force-delete",
                        )
                    })?;
                self.run_cleanup_git(&step.id, move_command, Vec::new(), shutdown.clone())
                    .await;
                git.verify_staged_move(&git.preparation.worktree_path, &staged, deadline)
                    .await?;
                let mut staged_preparation = git.preparation.clone();
                staged_preparation.worktree_path = staged.to_string_lossy().into_owned();
                staged_preparation.phase = WorkspacePhase::Removing;
                let staged_git = TaskCleanupGit::new(staged_preparation, &step.archive_ref)?;
                let command = staged_git
                    .prepare_staged_covered_removal(&step.id, &tip, branch_tip, wip, deadline)
                    .await?;
                self.run_cleanup_git(&step.id, command, Vec::new(), shutdown)
                    .await;
            } else {
                let command = git
                    .workspace
                    .prepare_remove(
                        &git.preparation,
                        git.workspace.detached_cleanup().unwrap_or(branch_tip),
                        deadline,
                    )
                    .await?;
                git.require_archive(&git.refs(deadline).await?, &tip, deadline)
                    .await?;
                self.run_cleanup_git(&step.id, command, Vec::new(), shutdown)
                    .await;
            }
        } else if let Some(transaction) = mutation {
            if step.effect == Effect::RemoveBranch {
                git.require_unused_branch(
                    branch_tip,
                    git.refs(deadline).await?.branch.as_deref(),
                    deadline,
                )
                .await?;
            }
            let command = git.prepare_ref_transaction(deadline).await?;
            self.run_cleanup_git(&step.id, command, transaction.into_bytes(), shutdown)
                .await;
        } else if step.effect == Effect::RemoveWorktree
            && let Some(wip) = removal_coverage(step, branch_tip)
        {
            // Resume: an earlier drive, possibly under a crashed step id,
            // moved the checkout aside; discover the staged copy from Git
            // registration and re-verify it before deleting only that copy.
            // Without a staged copy there is nothing to resume here. The
            // discovered path is untrusted Git data: fence it to the exact
            // managed sibling boundary before any deletion proof.
            if let Some(staged) = git.discover_staged_sibling(deadline).await? {
                require_managed_cleanup_path(&self.inner.data_root, &staged)?;
                require_staged_sibling_parent(&git.preparation.worktree_path, &staged)?;
                git.verify_staged_move(&git.preparation.worktree_path, &staged, deadline)
                    .await?;
                let mut staged_preparation = git.preparation.clone();
                staged_preparation.worktree_path = staged.to_string_lossy().into_owned();
                staged_preparation.phase = WorkspacePhase::Removing;
                let staged_git = TaskCleanupGit::new(staged_preparation, &step.archive_ref)?;
                let command = staged_git
                    .prepare_staged_covered_removal(&step.id, &tip, branch_tip, wip, deadline)
                    .await?;
                self.run_cleanup_git(&step.id, command, Vec::new(), shutdown)
                    .await;
            }
        }

        let sent = self.cleanup_step(step.id.clone()).await?;
        git.reconcile(self, &sent).await.map(Some)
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
            GIT_TIME,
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
    async fn verify_staged_move(
        &self,
        live: &str,
        staged: &std::path::Path,
        deadline: Instant,
    ) -> Result<()> {
        if std::fs::symlink_metadata(live).is_ok() {
            return Err(problem(
                ErrorCode::Dirty,
                "staged covered worktree unverified (live checkout still present); refusing to force-delete",
            ));
        }
        if !std::fs::symlink_metadata(staged)
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            return Err(problem(
                ErrorCode::Dirty,
                "staged covered worktree unverified (staged copy missing); refusing to force-delete",
            ));
        }
        let list = self
            .read_git(&["worktree", "list", "--porcelain", "-z"], deadline)
            .await
            .map_err(|_| {
                problem(
                    ErrorCode::Dirty,
                    "staged covered worktree unverified (registration unreadable); refusing to force-delete",
                )
            })?;
        let mut registered = std::collections::HashSet::new();
        for record in list.split(|byte| *byte == 0) {
            if let Some(path) = str::from_utf8(record)
                .unwrap_or("")
                .strip_prefix("worktree ")
            {
                registered.insert(workspace_path_key(path));
            }
        }
        let staged_text = staged.to_string_lossy();
        let staged_key = workspace_path_key(&staged_text);
        if !registered.contains(&staged_key) || registered.contains(&workspace_path_key(live)) {
            return Err(problem(
                ErrorCode::Dirty,
                "staged covered worktree unverified (registration mismatch); refusing to force-delete",
            ));
        }
        Ok(())
    }

    /// Find a staged sibling for this branch from Git registration: the
    /// single non-live worktree on this branch whose basename matches the
    /// staging intent (`.swarm-staged-<step>`), whatever step created it. A
    /// crashed step is never re-driven (its successor plans a fresh step
    /// id), so the staged copy cannot be derived from the current step id.
    /// Discovery only — callers must fence the copy to the managed sibling
    /// boundary and re-prove it with verify_staged_move before deleting.
    /// Multiple plausible registrations refuse instead of guessing.
    async fn discover_staged_sibling(
        &self,
        deadline: Instant,
    ) -> Result<Option<std::path::PathBuf>> {
        let list = self
            .read_git(&["worktree", "list", "--porcelain", "-z"], deadline)
            .await?;
        let live_key = workspace_path_key(&self.preparation.worktree_path);
        let branch_line = format!("branch {}", self.branch);
        let mut current: Option<&str> = None;
        let mut found: Option<std::path::PathBuf> = None;
        for record in list.split(|byte| *byte == 0) {
            let Ok(text) = str::from_utf8(record) else {
                current = None;
                continue;
            };
            if let Some(path) = text.strip_prefix("worktree ") {
                current = Some(path);
            } else if text == branch_line {
                if let Some(path) = current
                    && workspace_path_key(path) != live_key
                    && staged_sibling_name_valid(std::path::Path::new(path))
                {
                    if found.is_some() {
                        return Err(problem(
                            ErrorCode::Dirty,
                            "multiple staged covered worktrees registered; refusing to guess",
                        ));
                    }
                    found = Some(std::path::PathBuf::from(path));
                }
            } else if text.is_empty() {
                current = None;
            }
        }
        Ok(found)
    }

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

    /// Re-prove coverage on a staged covered worktree and build its forced
    /// removal. `self` carries the staged preparation. A mismatch holds the
    /// staged copy for inspection instead of deleting.
    #[expect(
        clippy::disallowed_types,
        reason = "Task Workspace hands each prepared Git effect to its journaled process lease."
    )]
    async fn prepare_staged_covered_removal(
        &self,
        step_id: &str,
        tip: &str,
        branch_tip: &str,
        wip: &TaskWip,
        deadline: Instant,
    ) -> Result<Command> {
        let command = match self
            .workspace
            .prepare_remove_covered_by_wip(
                &self.preparation,
                branch_tip,
                &crate::workspace_git::WipCoverage {
                    commit: &wip.commit,
                    parent: branch_tip,
                },
                deadline,
            )
            .await
        {
            Ok(command) => command,
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "task.staged_cleanup_held",
                    &[
                        ("step", step_id),
                        ("staged", self.preparation.worktree_path.as_str()),
                    ],
                    Some(&error),
                );
                return Err(error);
            }
        };
        if wip.commit != tip {
            require_task_wip(&self.preparation, wip, branch_tip).await?;
        }
        self.require_archive(&self.refs(deadline).await?, tip, deadline)
            .await?;
        Ok(command)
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

    async fn preflight_removal(
        &self,
        manager: &WorkspaceManager,
        step: &TaskCleanupStep,
        tip: &str,
        deadline: Instant,
    ) -> Result<TaskRemovalPreflight> {
        let covered = removal_coverage(step, tip).map(|wip| crate::workspace_git::WipCoverage {
            commit: wip.commit.as_str(),
            parent: tip,
        });
        let preflight = self
            .workspace
            .task_removal_candidates(
                &self.preparation,
                &[".swarm/task.md".to_owned()],
                Some(self.workspace.detached_cleanup().unwrap_or(tip)),
                covered.as_ref(),
                deadline,
            )
            .await;
        let preflight = preflight.map_err(|error| {
            if error.code == ErrorCode::NotAllowed {
                problem(
                    ErrorCode::Dirty,
                    "Task Workspace contains uncommitted files outside the generated task card",
                )
            } else {
                error
            }
        })?;
        let files = preflight.files;
        #[cfg(windows)]
        let caches = preflight.caches;
        let Some(candidate) = files.first() else {
            return Ok(TaskRemovalPreflight {
                card: None,
                #[cfg(windows)]
                caches,
            });
        };
        let parent = Path::new(&self.preparation.worktree_path).join(".swarm");
        let expected = parent.join("task.md");
        if files.len() != 1
            || workspace_path_key(&candidate.to_string_lossy())
                != workspace_path_key(&expected.to_string_lossy())
        {
            return Err(problem(
                ErrorCode::Dirty,
                "Task Workspace contains unexpected scratch files",
            ));
        }
        let scope = &step.workspace.scope;
        let authorized_card = step
            .workspace
            .task_definition
            .as_ref()
            .map(|definition| {
                crate::work_truth::render_task_definition(
                    &scope.task,
                    step.workspace.attempt.authorized_rev,
                    definition,
                )
            })
            .transpose()?;
        let parent = Directory::open(&parent)?;
        let bytes = crate::platform::script_file::read(&mut parent.file("task.md")?)?;
        if !authorized_card.is_some_and(|card| {
            crate::work_truth::matches_workspace_card(&step.workspace, card.as_bytes(), &bytes)
        }) && !manager
            .matches_retained_task_card(&step.workspace, &bytes)
            .await?
        {
            return Err(problem(
                ErrorCode::Dirty,
                "Task card contains uncommitted edits",
            ));
        }
        Ok(TaskRemovalPreflight {
            card: Some((parent, bytes)),
            #[cfg(windows)]
            caches,
        })
    }

    async fn reconcile(&self, manager: &WorkspaceManager, step: &TaskCleanupStep) -> Result<bool> {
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
            Effect::RemoveRemoteBranch => Err(identity_changed()),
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
                if self.discover_staged_sibling(deadline).await?.is_some() {
                    // A staged covered copy still needs verified deletion.
                    return Ok(false);
                }
                if self
                    .checkout_absent(refs.branch.as_deref(), branch_tip)
                    .await
                {
                    return Ok(true);
                }
                // An intact, clean checkout proves Git did not remove it. A
                // partial deletion or an unreadable checkout stays unknown.
                self.preflight_removal(manager, step, branch_tip, deadline)
                    .await
                    .map_err(|_| unknown_effect())?;
                Ok(false)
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

async fn confirm_closed_pr(
    step: &TaskCleanupStep,
    gh: &eliot_core::api::ProjectGitHubCliView,
    policy: &Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
) -> Result<RemoteCleanup> {
    let number = step.closing_pr().ok_or_else(identity_changed)?;
    let remote = step.remote.as_ref().ok_or_else(identity_changed)?;
    let head = step
        .remote_head()?
        .strip_prefix("refs/heads/")
        .ok_or_else(identity_changed)?;
    let expected = step.tip.as_deref().ok_or_else(identity_changed)?;
    if task_publication::read_cleanup_pr(gh, remote, head, expected, Some(number), policy, shutdown)
        .await?
        .is_some()
    {
        return Err(unknown_effect());
    }
    Ok(RemoteCleanup::PrClosed(number))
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

fn removal_coverage<'a>(step: &'a TaskCleanupStep, branch_tip: &str) -> Option<&'a TaskWip> {
    step.removal_wip()
        .or(step.workspace.wip.as_ref())
        .filter(|wip| wip.parent == branch_tip)
}

/// Staged sibling for covered worktree removal, named from the step id so
/// concurrent steps never collide. Resume never derives this name: a
/// crashed step is not re-driven, so its successor discovers the staged
/// copy from Git registration instead (see discover_staged_sibling). The
/// sibling shares the worktree's volume, so moving aside is atomic; racing
/// writers addressed the old path and fail loudly instead of landing
/// silently.
fn covered_staging_path(worktree_path: &str, step_id: &str) -> Option<std::path::PathBuf> {
    let safe: String = step_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    std::path::Path::new(worktree_path)
        .parent()
        .map(|parent| parent.join(format!(".swarm-staged-{safe}")))
}

/// Basename proof for the original staging intent: `covered_staging_path`
/// writes `.swarm-staged-<safe step>` with the same safe alphabet.
fn staged_sibling_name_valid(path: &std::path::Path) -> bool {
    const PREFIX: &str = ".swarm-staged-";
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            name.len() > PREFIX.len()
                && name.starts_with(PREFIX)
                && name[PREFIX.len()..]
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        })
}

/// The staged copy must be the exact managed sibling: its canonical parent
/// is the original worktree's parent. Anything else keeps its bytes and
/// refuses instead of guessing.
fn require_staged_sibling_parent(live: &str, staged: &std::path::Path) -> Result<()> {
    let refusal = || {
        problem(
            ErrorCode::Dirty,
            "staged covered worktree is outside the managed worktree boundary; refusing to force-delete",
        )
    };
    let live_parent = Path::new(live).parent().ok_or_else(refusal)?;
    let staged_parent = staged.parent().ok_or_else(refusal)?;
    let live_id =
        crate::platform::script_file::directory_identity(live_parent).map_err(|_| refusal())?;
    let staged_id =
        crate::platform::script_file::directory_identity(staged_parent).map_err(|_| refusal())?;
    if live_id != staged_id {
        return Err(refusal());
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

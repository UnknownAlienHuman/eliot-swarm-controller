mod cleanup;
mod wip;

use super::*;
use crate::git_actions::task_publication;
use crate::git_monitor::{GitBinding, GitProbe};
use eliot_core::{CommandScope, ProcessIdentity, api::ProjectRegistrationView};
use eliot_store::{
    TaskIntegrationRework, TaskRuntimeIntent, TaskStopProof, TaskWip, TaskWorkspaceCustody,
    TaskWorkspaceHandoff,
};

pub(crate) struct TaskWorkspaceResult {
    pub commit: String,
    pub tree: String,
    pub paths: Vec<String>,
    pub rework_complete: bool,
}

pub(crate) struct NewerMainCommits {
    /// One proven common commit at most per main ref, independent of listing success.
    pub tips: Vec<String>,
    pub history: Option<String>,
}

impl WorkspaceManager {
    pub(crate) async fn local_rework_instructions(
        workspace: &Path,
        rework: &TaskIntegrationRework,
    ) -> Result<String> {
        let Some((port, mut instructions)) = rework.port_instructions() else {
            return Ok(format!(
                "The integrator rejected Task commit {} against publication main at {}. \
                 Keep the Task's changes on this Workspace branch. Merge that exact main commit \
                 (or rebase the Task changes onto it), resolve the integration failure, and \
                 commit the corrected result before submitting done.",
                rework.rejected_commit, rework.required_base,
            ));
        };
        let reference = if port.repository_id.is_some() {
            let pin = cloud_task_result_ref(&rework.source);
            instructions.push_str(&format!(" The provider tip is pinned locally at {pin}."));
            pin
        } else {
            format!("refs/heads/{}", port.branch)
        };
        let commit = format!("{reference}^{{commit}}");
        if read_task_result_ref(&GitProbe::new()?, workspace, &commit)
            .await?
            .as_deref()
            != Some(&port.tip)
        {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!(
                    "Conflict port blocked: restore local ref {reference} at {} before retrying",
                    port.tip,
                ),
            ));
        }
        Ok(instructions)
    }

    /// Read the dedicated cloud Task pin. The presence of the object alone is
    /// not evidence that this generation pinned it.
    pub(crate) async fn cloud_task_result_is_pinned(
        &self,
        scope: &CommandScope,
        input: &WorkspacePreparationInput,
        oid: &str,
    ) -> Result<bool> {
        if !eliot_core::api::is_git_oid(oid) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "Cloud result has an invalid pinned OID",
            ));
        }
        scope.validate()?;
        let reference = cloud_task_result_ref(scope);
        let root = Path::new(&input.repo_path);
        let git = GitProbe::new()?;
        let existing = read_task_result_ref(&git, root, &reference).await?;
        match existing {
            None => Ok(false),
            Some(existing) if existing == oid => Ok(true),
            Some(_) => Err(problem(
                ErrorCode::Conflict,
                "Cloud result ref is already pinned to a different OID",
            )),
        }
    }

    /// Pin an authenticated cloud result into the registered Project's shared
    /// object database without checking it out into an executor Workspace.
    pub(crate) async fn pin_cloud_task_result(
        &self,
        scope: &CommandScope,
        input: &WorkspacePreparationInput,
        oid: &str,
    ) -> Result<TaskWorkspaceResult> {
        if !eliot_core::api::is_git_oid(oid) || input.base_oid.is_empty() {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "Cloud result has an invalid pinned OID",
            ));
        }
        scope.validate()?;
        let reference = cloud_task_result_ref(scope);
        let root = Path::new(&input.repo_path);
        let git = GitProbe::new()?;
        let deadline = Instant::now() + CLEANUP_TIME;
        let resolved = git
            .workspace_command(
                root,
                &["rev-parse", "--verify", &format!("{oid}^{{commit}}")],
                deadline,
            )
            .await?;
        if resolved.code != 0 || String::from_utf8_lossy(&resolved.stdout).trim() != oid {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "Pinned cloud result commit is unavailable in the registered Project",
            ));
        }
        let existing = read_task_result_ref(&git, root, &reference).await?;
        if let Some(existing) = existing {
            if existing != oid {
                return Err(problem(
                    ErrorCode::Conflict,
                    "Cloud result ref is already pinned to a different OID",
                ));
            }
        } else {
            let created = git
                .workspace_command(root, &["update-ref", &reference, oid, ""], deadline)
                .await?;
            if created.code != 0
                && read_task_result_ref(&git, root, &reference)
                    .await?
                    .as_deref()
                    != Some(oid)
            {
                return Err(problem(
                    ErrorCode::Conflict,
                    "Cloud result ref could not be safely pinned",
                ));
            }
        }
        let tree_ref = format!("{oid}^{{tree}}");
        let tree_output = git
            .workspace_command(root, &["rev-parse", "--verify", &tree_ref], deadline)
            .await?;
        let tree = String::from_utf8_lossy(&tree_output.stdout)
            .trim()
            .to_owned();
        if tree_output.code != 0 || !eliot_core::api::is_git_oid(&tree) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "Cloud result tree could not be resolved",
            ));
        }
        let ancestry = git
            .workspace_command(
                root,
                &["merge-base", "--is-ancestor", &input.base_oid, oid],
                deadline,
            )
            .await?;
        let rework_complete = match ancestry.code {
            0 => true,
            1 => false,
            _ => {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "Git could not verify the cloud result base",
                ));
            }
        };
        let paths = if rework_complete {
            git.scope_committed(root, &input.base_oid, oid).await?
        } else {
            Vec::new()
        };
        Ok(TaskWorkspaceResult {
            commit: oid.to_owned(),
            tree,
            paths,
            rework_complete,
        })
    }

    /// Capture after confirmed writer exit and source drain, while the stop
    /// still fences reuse of this Workspace.
    pub(crate) async fn capture_stopped_task(
        &self,
        intent: &TaskRuntimeIntent,
        proof: &TaskStopProof,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<TaskWip>> {
        let (Some(workspace), TaskStopProof::ProcessExited { identity, .. }) =
            (&intent.workspace, proof)
        else {
            return Ok(None);
        };
        if !workspace.ready || workspace.attempt.role != eliot_core::AttemptRole::Executor {
            return Ok(None);
        }
        let input = workspace
            .preparation
            .as_ref()
            .ok_or_else(wip_identity_changed)?;
        prove_task_workspace_mutator_exit(&workspace.scope, workspace.workspace_process.as_ref())
            .await?;
        let (start, retained) = self
            .inner
            .store
            .lock()
            .await
            .task_wip_source(&intent.scope, identity)?;
        let wip = if let Some(wip) = retained {
            wip
        } else {
            let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
            let Some(wip) = wip::prepare_task_wip(
                &workspace.scope,
                input,
                self.task_workspace_branch(&workspace.scope, workspace.attempt.role)
                    .await?,
                workspace
                    .comparison_base()
                    .ok_or_else(wip_identity_changed)?,
                &self.inner.data_root,
                Arc::new(SecretPolicy::new(secrets)),
                shutdown.clone(),
            )
            .await?
            else {
                return Ok(None);
            };
            self.inner
                .store
                .lock()
                .await
                .plan_task_wip(&start, identity, &wip)?;
            wip
        };
        if *shutdown.borrow() {
            return Err(problem(
                ErrorCode::Unavailable,
                "Task WIP retention deferred during shutdown",
            ));
        }
        self.inner
            .store
            .lock()
            .await
            .ensure_task_control_durable()?;
        let preparation = task_git_preparation(&workspace.scope, input.clone());
        retain_task_wip(&preparation, &wip).await?;
        Ok(Some(wip))
    }

    pub(crate) async fn inspect_task_workspace_result(
        &self,
        scope: &CommandScope,
        role: eliot_core::AttemptRole,
        input: &WorkspacePreparationInput,
        require_clean: bool,
        rework: Option<&TaskIntegrationRework>,
    ) -> Result<TaskWorkspaceResult> {
        use crate::git_monitor::GitProbe;

        let (branch, bound) = self.task_workspace_branch(scope, role).await?;
        if input.requested_branch != branch
            || !task_workspace_path_matches(
                &self.inner.data_root,
                scope,
                role,
                &input.worktree_path,
                bound,
            )
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task result Workspace is outside its reservation",
            ));
        }
        let preparation = task_git_preparation(scope, input.clone());
        let WorkspaceCreationOutcome::Verified { head: commit, .. } =
            WorkspaceGit::new()?.inspect_retained(&preparation).await
        else {
            return Err(problem(
                ErrorCode::Unavailable,
                "Task result Workspace identity could not be verified",
            ));
        };
        let git = GitProbe::new()?;
        let state = git.scope_state(&input.worktree_path).await?;
        if state.head.as_deref() != Some(&commit)
            || require_clean && state.changed.iter().any(|path| path != ".swarm/task.md")
        {
            return Err(problem(
                ErrorCode::Conflict,
                "Task check requires its frozen commit and a clean Workspace",
            ));
        }
        let tree_ref = format!("{commit}^{{tree}}");
        let tree = git
            .workspace_command(
                &state.root,
                &["rev-parse", "--verify", &tree_ref],
                Instant::now() + CLEANUP_TIME,
            )
            .await?;
        let tree_oid = std::str::from_utf8(&tree.stdout).unwrap_or_default().trim();
        if tree.code != 0 || !eliot_core::api::is_git_oid(tree_oid) {
            return Err(problem(
                ErrorCode::Unavailable,
                "Task result tree could not be resolved",
            ));
        }
        let rework_complete = if let Some(rework) = rework {
            if input.base_oid != rework.required_base {
                return Err(problem(
                    ErrorCode::IdentityChanged,
                    "Task result comparison base differs from the rejected merge test",
                ));
            }
            if commit == rework.rejected_commit {
                false
            } else {
                let ancestry = git
                    .workspace_command(
                        &state.root,
                        &["merge-base", "--is-ancestor", &input.base_oid, &commit],
                        Instant::now() + CLEANUP_TIME,
                    )
                    .await?;
                match ancestry.code {
                    0 => true,
                    1 => false,
                    _ => {
                        return Err(problem(
                            ErrorCode::Unavailable,
                            "Git could not verify that the Task includes the required publication base",
                        ));
                    }
                }
            }
        } else {
            true
        };
        let paths = if rework_complete {
            git.scope_committed(&state.root, &input.base_oid, &commit)
                .await?
        } else {
            Vec::new()
        };
        Ok(TaskWorkspaceResult {
            commit,
            tree: tree_oid.to_owned(),
            paths,
            rework_complete,
        })
    }

    /// An ordinary Task result must not carry commits from main after its frozen base.
    /// Integration rework has a separate, explicitly recorded publication base.
    /// Local submission inspects the executor worktree; cloud import inspects
    /// the Project repository holding the pinned commit.
    pub(crate) async fn task_result_newer_main_commits(
        &self,
        root: &Path,
        base_oid: &str,
        commit: &str,
    ) -> Result<Option<NewerMainCommits>> {
        let git = GitProbe::new()?;
        let probe = async |reference: &str| {
            let main = git
                .workspace_command(
                    root,
                    &["rev-parse", "--verify", reference],
                    Instant::now() + CLEANUP_TIME,
                )
                .await?;
            if main.code != 0 {
                return Ok(None);
            }
            let main = std::str::from_utf8(&main.stdout).unwrap_or_default().trim();
            if !eliot_core::api::is_git_oid(main) {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "Task result main ref could not be verified",
                ));
            }
            let common = git
                .workspace_command(
                    root,
                    &["merge-base", commit, main],
                    Instant::now() + CLEANUP_TIME,
                )
                .await?;
            if common.code == 1 {
                return Ok(None);
            }
            if common.code != 0 {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "Task result main ancestry could not be verified",
                ));
            }
            let common = std::str::from_utf8(&common.stdout)
                .unwrap_or_default()
                .trim();
            if !eliot_core::api::is_git_oid(common) {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "Task result main ancestry is unavailable",
                ));
            }
            if common == base_oid {
                return Ok(None);
            }
            let newer = git
                .workspace_command(
                    root,
                    &["merge-base", "--is-ancestor", base_oid, common],
                    Instant::now() + CLEANUP_TIME,
                )
                .await?;
            match newer.code {
                0 => Ok(Some(common.to_owned())),
                1 => Ok(None),
                _ => Err(problem(
                    ErrorCode::Unavailable,
                    "Task result frozen-base ancestry could not be verified",
                )),
            }
        };
        let mut tips = Vec::new();
        for reference in ["refs/remotes/origin/main", "refs/heads/main"] {
            match probe(reference).await {
                Ok(Some(tip)) => tips.push(tip),
                Ok(None) => {}
                Err(error) if tips.is_empty() => return Err(error),
                // A later failure makes the list incomplete but cannot undo a proven rejection.
                Err(_) => {
                    return Ok(Some(NewerMainCommits {
                        tips,
                        history: None,
                    }));
                }
            }
        }
        if tips.is_empty() {
            return Ok(None);
        }
        // Local and remote main can differ. Walk the union once, excluding the
        // frozen history, so neither Task-only commits nor later main tips appear.
        tips.dedup();
        let history = newer_main_history(&git, root, base_oid, &tips).await;
        Ok(Some(NewerMainCommits { tips, history }))
    }

    pub(crate) async fn reconcile_revoked_task_workspace(
        &self,
        stop: &CommandScope,
        saved: &TaskWorkspaceCustody,
    ) -> Result<()> {
        if saved.ready || matches!(saved.state.as_str(), "not_reserved" | "removed") {
            return Ok(());
        }
        let input = saved.preparation.clone().ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Revoked Task Workspace preparation is missing",
            )
        })?;
        prove_task_workspace_mutator_exit(&saved.scope, saved.workspace_process.as_ref()).await?;
        let preparation = task_git_preparation(&saved.scope, input);
        let outcome = WorkspaceGit::new()?.inspect(&preparation).await;
        let present = match outcome {
            WorkspaceCreationOutcome::Failed { code, .. } if code == "not_created" => false,
            other => {
                require_task_git_verified(other)?;
                true
            }
        };
        self.inner
            .store
            .lock()
            .await
            .confirm_revoked_task_workspace(
                stop,
                saved.workspace_process.as_ref(),
                present,
                now_ms(),
            )
    }

    pub(crate) async fn prepare_task_workspace(
        &self,
        intent: &TaskRuntimeIntent,
        registration: &ProjectRegistrationView,
        task_md: &mut String,
        fetch_cloud_base: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(PathBuf, Option<TaskWorkspaceHandoff>)> {
        let scope = &intent.scope;
        let role = intent.attempt.role;
        scope.validate()?;
        let git = WorkspaceGit::new()?;
        let launch = if role == eliot_core::AttemptRole::Executor {
            self.inner
                .store
                .lock()
                .await
                .task_workspace_binding(scope)?
        } else {
            None
        };
        if launch
            .as_ref()
            .is_some_and(|binding| !binding.matches_project(registration))
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task Project checkout differs from its launch binding",
            ));
        }
        let (input, git_scope, ready, prior_process, handoff) = if let Some(saved) =
            intent.workspace.clone()
        {
            let input = saved.preparation.ok_or_else(|| {
                problem(
                    ErrorCode::SourceIntegrity,
                    "Task Workspace preparation is missing",
                )
            })?;
            if !saved.ready {
                prove_task_workspace_mutator_exit(&saved.scope, saved.workspace_process.as_ref())
                    .await?;
            }
            (
                input,
                saved.scope,
                saved.ready,
                saved.workspace_process,
                saved.handoff,
            )
        } else {
            let predecessor = self
                .inner
                .store
                .lock()
                .await
                .task_workspace_predecessor(scope, now_ms())?;
            let handoff = if let Some(predecessor) = predecessor.as_ref() {
                Some(
                    self.read_task_workspace_handoff(&git, registration, predecessor)
                        .await?,
                )
            } else {
                None
            };
            // Conflicts start on the observed main. Older rejections without
            // a retained Workspace still seed from the rejected Candidate.
            let rejected = if handoff.is_none() && role == eliot_core::AttemptRole::Executor {
                self.inner
                    .store
                    .lock()
                    .await
                    .task_integration_rework(scope)?
            } else {
                None
            };
            let bound_branch = launch.as_ref().and_then(|launch| launch.branch.as_deref());
            let reused = predecessor
                .filter(|_| bound_branch.is_some())
                .and_then(|predecessor| predecessor.preparation);
            let (input, handoff) = if let Some(input) = reused {
                (input, handoff)
            } else {
                let seed = handoff
                    .as_ref()
                    .map(|handoff| handoff.tip.as_str())
                    .or_else(|| rejected.as_ref().map(TaskIntegrationRework::workspace_seed));
                let explicit_base = launch
                    .as_ref()
                    .and_then(|launch| launch.base_oid.as_deref());
                let frozen = self
                    .freeze_task_workspace(
                        &git,
                        scope,
                        role,
                        registration,
                        seed.or(explicit_base),
                        bound_branch,
                    )
                    .await?;
                let base_oid = if fetch_cloud_base && seed.is_none() && explicit_base.is_none() {
                    task_publication::fetch_workspace_base(
                        &self.inner.data_root,
                        registration,
                        &frozen.base_oid,
                        shutdown,
                    )
                    .await?
                } else {
                    frozen.base_oid
                };
                crate::project_registration::verify_project_registration(
                    &self.inner.data_root,
                    registration,
                )
                .await?;
                let handoff = match (handoff, rejected.as_ref(), explicit_base) {
                    (None, Some(rework), Some(pinned)) => {
                        require_task_seed_ancestry(
                            &frozen.repo_path,
                            &frozen.repo_common_dir,
                            pinned,
                            &base_oid,
                        )
                        .await?;
                        rework.seed_handoff(Some(pinned))
                    }
                    (handoff, _, _) => handoff,
                };
                let input = WorkspacePreparationInput {
                    project: registration.id.clone(),
                    repo_path: frozen.repo_path,
                    repo_common_dir: frozen.repo_common_dir,
                    requested_branch: frozen.requested_branch,
                    base_ref: None,
                    base_oid,
                    worktree_path: frozen.worktree_path,
                    frozen_setup: Vec::new(),
                    generated: None,
                };
                (input, handoff)
            };
            let mut store = self.inner.store.lock().await;
            if store
                .get_project_registration("owner", &registration.id)?
                .is_none_or(|current| current.revision != registration.revision)
            {
                return Err(problem(
                    ErrorCode::StaleRevision,
                    "Task Project registration changed before reserving its Workspace",
                ));
            }
            let saved = store.reserve_task_workspace(scope, &input, handoff.as_ref(), now_ms())?;
            (input, saved.scope, saved.ready, None, handoff)
        };
        if input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
            || launch.as_ref().is_some_and(|binding| {
                let base = handoff
                    .as_ref()
                    .map_or(input.base_oid.as_str(), |handoff| &handoff.comparison_base);
                !binding.matches_workspace(&input, base)
            })
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task repository registration changed",
            ));
        }
        let preparation = task_git_preparation(&git_scope, input);
        let mut created_identity = None;
        if !ready {
            match git.inspect(&preparation).await {
                WorkspaceCreationOutcome::Failed { code, .. } if code == "not_created" => {
                    if let Some(identity) = prior_process {
                        self.inner.store.lock().await.clear_task_workspace_process(
                            scope,
                            &identity,
                            now_ms(),
                        )?;
                    }
                    let identity = self.create_task_worktree(&git, scope, &preparation).await?;
                    require_task_git_verified(git.inspect(&preparation).await)?;
                    #[cfg(windows)]
                    let identity = identity.filter(|expected| {
                        crate::workspace_git::worktree_directory_identity(&preparation)
                            .is_ok_and(|current| &current == expected)
                    });
                    created_identity = identity;
                }
                outcome => require_task_git_verified(outcome)?,
            }
            self.inner.store.lock().await.confirm_task_workspace(
                scope,
                created_identity.as_deref(),
                now_ms(),
            )?;
        } else {
            let retained = git.inspect_retained(&preparation).await;
            if let (Some(base), WorkspaceCreationOutcome::Verified { head, .. }) = (
                launch
                    .as_ref()
                    .and_then(|binding| binding.base_oid.as_deref()),
                &retained,
            ) {
                require_task_seed_ancestry(
                    &preparation.repo_path,
                    &preparation.repo_common_dir,
                    base,
                    head,
                )
                .await?;
            }
            require_task_git_verified(retained)?;
        }
        write_task_card(&preparation, handoff.as_ref(), role, task_md).await?;
        Ok((PathBuf::from(preparation.worktree_path), handoff))
    }

    pub(crate) async fn probe_task_infra(
        &self,
        task: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (probe, launch) = {
            let store = self.inner.store.lock().await;
            let Some(probe) = store.due_task_infra_probe(task, now_ms())? else {
                return Ok(());
            };
            let launch = store.task_workspace_binding(&probe.scope)?;
            (probe, launch)
        };
        let outcome = async {
            let registration = probe.registration.as_ref().ok_or_else(|| {
                problem(
                    ErrorCode::Unavailable,
                    "Restore the Task's registered Project before retrying the local Workspace base",
                )
            })?;
            if launch
                .as_ref()
                .is_some_and(|binding| !binding.matches_project(registration))
            {
                return Err(problem(
                    ErrorCode::IdentityChanged,
                    "Task Project checkout differs from its launch binding",
                ));
            }
            let git = WorkspaceGit::new()?;
            let base = launch
                .as_ref()
                .and_then(|launch| launch.base_oid.as_deref());
            let branch = launch.as_ref().and_then(|launch| launch.branch.as_deref());
            self.freeze_task_workspace(
                    &git,
                    &probe.scope,
                    eliot_core::AttemptRole::Executor,
                    registration,
                    base,
                    branch,
                )
                .await?;
            crate::project_registration::verify_project_registration(
                &self.inner.data_root,
                registration,
            )
            .await
        }
        .await;
        if *shutdown.borrow() {
            return Ok(());
        }
        let failure = outcome.err().map(|error| {
            let policy = SecretPolicy::new(self.inner.secrets.lock_recover().iter());
            policy.redact_bounded(&error.message, 4096)
        });
        let mut store = self.inner.store.lock().await;
        let events = store.settle_task_infra_probe(&probe, failure.as_deref(), now_ms())?;
        self.inner.bus.publish(&events);
        Ok(())
    }

    async fn freeze_task_workspace(
        &self,
        git: &WorkspaceGit,
        scope: &CommandScope,
        role: eliot_core::AttemptRole,
        registration: &ProjectRegistrationView,
        base_ref: Option<&str>,
        requested_branch: Option<&str>,
    ) -> Result<crate::workspace_git::FrozenWorkspaceGit> {
        let branch = scope.workspace_branch(role);
        let path = self.inner.data_root.join("worktrees").join(&branch);
        let path = path.to_str().ok_or_else(|| {
            problem(
                ErrorCode::Invalid,
                "managed Task workspace path is not UTF-8",
            )
        })?;
        let frozen = git
            .freeze(
                &registration.checkout,
                requested_branch.unwrap_or(&branch),
                base_ref,
                None,
                path,
                false,
            )
            .await?;
        if eliot_core::workspace_path_key(&frozen.repo_common_dir)
            != eliot_core::workspace_path_key(&registration.repo_common_dir)
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task repository registration changed",
            ));
        }
        Ok(frozen)
    }

    async fn task_workspace_branch(
        &self,
        scope: &CommandScope,
        role: eliot_core::AttemptRole,
    ) -> Result<(String, bool)> {
        if role == eliot_core::AttemptRole::Executor
            && let Some(branch) = self
                .inner
                .store
                .lock()
                .await
                .task_workspace_binding(scope)?
                .and_then(|binding| binding.branch)
        {
            return Ok((branch, true));
        }
        Ok((scope.workspace_branch(role), false))
    }

    async fn read_task_workspace_handoff(
        &self,
        git: &WorkspaceGit,
        registration: &ProjectRegistrationView,
        source: &TaskWorkspaceCustody,
    ) -> Result<TaskWorkspaceHandoff> {
        let comparison_base = source
            .comparison_base()
            .ok_or_else(|| {
                problem(
                    ErrorCode::SourceIntegrity,
                    "Previous Task Workspace comparison base is missing",
                )
            })?
            .to_owned();
        let input = source.preparation.clone().ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Previous Task Workspace preparation is missing",
            )
        })?;
        let (branch, bound) = self
            .task_workspace_branch(&source.scope, source.attempt.role)
            .await?;
        if input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
            || input.requested_branch != branch
            || !task_workspace_path_matches(
                &self.inner.data_root,
                &source.scope,
                source.attempt.role,
                &input.worktree_path,
                bound,
            )
            || !eliot_core::api::is_git_oid(&comparison_base)
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Previous Task Workspace is outside its repository reservation",
            ));
        }
        prove_task_workspace_mutator_exit(&source.scope, source.workspace_process.as_ref()).await?;
        let preparation = task_git_preparation(&source.scope, input);
        let WorkspaceCreationOutcome::Verified { head, .. } =
            git.inspect_retained(&preparation).await
        else {
            return Err(problem(
                ErrorCode::Unavailable,
                "Previous Task Workspace branch tip could not be verified for handoff",
            ));
        };
        let tip = if let Some(wip) = &source.wip {
            require_task_wip(&preparation, wip, &head).await?;
            wip.commit.clone()
        } else {
            head
        };
        require_task_seed_ancestry(
            &preparation.repo_path,
            &preparation.repo_common_dir,
            &comparison_base,
            &tip,
        )
        .await?;
        Ok(TaskWorkspaceHandoff {
            source: source.scope.clone(),
            source_revision: source.attempt.authorized_rev,
            tip,
            comparison_base,
        })
    }

    /// Refresh the task card in an already prepared Workspace without
    /// touching its Git or process custody. The Store/dispatcher owns the
    /// revision and scope admission; this method only re-verifies the
    /// retained Workspace identity before the no-follow atomic file update.
    pub(crate) async fn refresh_task_workspace_card(
        &self,
        intent: &eliot_store::TaskRuntimeIntent,
        task_md: &mut String,
    ) -> Result<()> {
        intent.scope.validate()?;
        let workspace = intent.workspace.as_ref().ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Task Workspace custody is missing",
            )
        })?;
        if workspace.scope.execution_scope() != intent.scope.execution_scope()
            || !workspace.ready
            || workspace.state != "ready"
        {
            return Err(problem(
                ErrorCode::StaleGeneration,
                "Task Workspace is not ready for this Attempt",
            ));
        }
        let input = workspace.preparation.clone().ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Task Workspace preparation is missing",
            )
        })?;
        let preparation = task_git_preparation(&workspace.scope, input);
        require_task_git_verified(WorkspaceGit::new()?.inspect_retained(&preparation).await)?;
        write_task_card(
            &preparation,
            workspace.handoff.as_ref(),
            workspace.attempt.role,
            task_md,
        )
        .await
    }

    async fn create_task_worktree(
        &self,
        git: &WorkspaceGit,
        scope: &CommandScope,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<String>> {
        crate::stand_cleanup::record_stand_worktree(&self.inner.data_root, preparation)?;
        #[expect(
            clippy::disallowed_types,
            reason = "The Task workspace owner passes the prepared Git mutator to OS custody."
        )]
        let mut command: Command = git.prepare_create(preparation).await?;
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = {
            let mut store = self.inner.store.lock().await;
            store.require_task_workspace_creation(scope, now_ms())?;
            #[cfg(windows)]
            let child =
                OwnedChild::spawn_integration(command, &preparation.start_command_id, |identity| {
                    store.record_task_workspace_process(scope, identity, now_ms())
                });
            #[cfg(not(windows))]
            let child = OwnedChild::spawn_report(command);
            let child = child.map_err(crate::platform::custody::AgentSpawnError::into_error)?;
            #[cfg(target_os = "linux")]
            {
                let identity = child.linux_root_identity().ok_or_else(|| {
                    problem(
                        ErrorCode::Unknown,
                        "Task workspace Git identity is unavailable",
                    )
                })?;
                store.record_task_workspace_process(scope, &identity, now_ms())?;
            }
            child
        };
        #[cfg(target_os = "linux")]
        {
            let exited = timeout_at(Instant::now() + GIT_TIME, child.wait_exit_unreaped()).await;
            if !matches!(exited, Ok(Ok(()))) {
                let _ = child.terminate();
                return Err(problem(
                    ErrorCode::Unknown,
                    "Task workspace Git exit needs readback",
                ));
            }
            if !child.wait_group_empty_except_leader(CLEANUP_TIME).await? {
                return Err(problem(
                    ErrorCode::Unknown,
                    "Task workspace Git family is still live",
                ));
            }
        }
        match timeout_at(Instant::now() + GIT_TIME, child.wait()).await {
            Ok(Ok(status)) if status.success() => {
                #[cfg(windows)]
                if !child.wait_family_empty(CLEANUP_TIME).await? {
                    return Err(problem(
                        ErrorCode::Unknown,
                        "Task workspace Git family is still live",
                    ));
                }
                #[cfg(windows)]
                let identity = crate::workspace_git::worktree_directory_identity(preparation).ok();
                #[cfg(not(windows))]
                let identity = None;
                Ok(identity)
            }
            Ok(_) => Err(problem(
                ErrorCode::Unknown,
                "Task workspace Git creation needs readback",
            )),
            Err(_) => {
                let _ = child.terminate();
                let _ = timeout_at(Instant::now() + CLEANUP_TIME, child.wait()).await;
                Err(problem(
                    ErrorCode::Unknown,
                    "Task workspace Git creation timed out",
                ))
            }
        }
    }
}

fn cloud_task_result_ref(scope: &CommandScope) -> String {
    format!("refs/swarm/cloud/{}-g{}", scope.task, scope.r#gen)
}

async fn read_task_result_ref(
    git: &GitProbe,
    root: &Path,
    reference: &str,
) -> Result<Option<String>> {
    let pin = git
        .workspace_command(
            root,
            &["rev-parse", "--verify", "--quiet", reference],
            Instant::now() + CLEANUP_TIME,
        )
        .await?;
    if pin.code == 1 {
        return Ok(None);
    }
    if pin.code != 0 {
        return Err(problem(
            ErrorCode::Unavailable,
            "Task result ref could not be read",
        ));
    }
    let oid = String::from_utf8_lossy(&pin.stdout).trim().to_owned();
    if !eliot_core::api::is_git_oid(&oid) {
        return Err(problem(
            ErrorCode::SourceIntegrity,
            "Task result ref does not resolve to an object",
        ));
    }
    Ok(Some(oid))
}

fn wip_identity_changed() -> Error {
    problem(
        ErrorCode::IdentityChanged,
        "Task WIP does not match its retained Workspace and commit",
    )
}

async fn retain_task_wip(preparation: &WorkspacePreparation, wip: &TaskWip) -> Result<()> {
    let git = WorkspaceGit::new()?;
    let WorkspaceCreationOutcome::Verified { head, .. } = git.inspect_retained(preparation).await
    else {
        return Err(wip_identity_changed());
    };
    if head != wip.parent {
        return Err(wip_identity_changed());
    }
    let reference = wip.reference();
    let absent = "0".repeat(wip.commit.len());
    // Write-once by exact OID. Even after a lost reply two senders cannot
    // replace the ref. The authoritative read below decides the outcome.
    if !task_wip_ref_matches(preparation, wip).await? {
        let _ = task_wip_git(
            preparation,
            &["update-ref", "--no-deref", &reference, &wip.commit, &absent],
        )
        .await;
    }
    require_task_wip(preparation, wip, &head).await
}

async fn require_task_wip(
    preparation: &WorkspacePreparation,
    wip: &TaskWip,
    head: &str,
) -> Result<()> {
    if head != wip.parent || !task_wip_ref_matches(preparation, wip).await? {
        return Err(wip_identity_changed());
    }
    let output = task_wip_git(
        preparation,
        &[
            "show",
            "-s",
            "--format=%P %T",
            "--no-show-signature",
            &wip.commit,
            "--",
        ],
    )
    .await?;
    let expected = format!("{} {}", wip.parent, wip.scan.tree);
    if output.code != 0
        || !matches!(std::str::from_utf8(&output.stdout), Ok(fields) if fields.trim() == expected)
    {
        return Err(wip_identity_changed());
    }
    Ok(())
}

async fn task_wip_ref_matches(preparation: &WorkspacePreparation, wip: &TaskWip) -> Result<bool> {
    let reference = wip.reference();
    let output = task_wip_git(
        preparation,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname) %(symref)",
            &reference,
        ],
    )
    .await?;
    if output.code != 0 {
        return Err(problem(
            ErrorCode::Unavailable,
            "Task WIP ref readback failed",
        ));
    }
    if output.stdout.is_empty() {
        return Ok(false);
    }
    let expected = format!("{reference} {} ", wip.commit);
    if !matches!(std::str::from_utf8(&output.stdout), Ok(entry) if entry.trim_end_matches(['\r', '\n']) == expected)
    {
        return Err(wip_identity_changed());
    }
    Ok(true)
}

async fn task_wip_git(
    preparation: &WorkspacePreparation,
    args: &[&str],
) -> Result<crate::git_monitor::Captured> {
    let common = Path::new(&preparation.repo_common_dir);
    GitProbe::new()?
        .workspace_command_bound(
            Path::new(&preparation.repo_path),
            args,
            GitBinding {
                git_dir: common,
                common_dir: common,
            },
            Instant::now() + GIT_TIME,
        )
        .await
}

fn task_workspace_path_matches(
    data_root: &Path,
    scope: &CommandScope,
    role: eliot_core::AttemptRole,
    path: &str,
    bound: bool,
) -> bool {
    let own = scope.workspace_branch(role);
    let worktrees = data_root.join("worktrees");
    let matches_path = |relative: &str| {
        worktrees.join(relative).to_str().is_some_and(|expected| {
            eliot_core::workspace_path_key(expected) == eliot_core::workspace_path_key(path)
        })
    };
    if matches_path(&own) {
        return true;
    }
    if role != eliot_core::AttemptRole::Executor || !bound {
        return false;
    }
    // Store transfers the exact stopped Workspace. Its directory stays in the
    // predecessor generation's slot while the bound branch and custody move.
    let generation = Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.rsplit_once("-g"))
        .and_then(|(_, generation)| generation.parse::<i64>().ok());
    generation.is_some_and(|generation| {
        generation > 0
            && generation < scope.r#gen
            && matches_path(&format!("swarm/{}-g{generation}", scope.task))
    })
}

async fn require_task_seed_ancestry(
    checkout: &str,
    common_dir: &str,
    comparison_base: &str,
    tip: &str,
) -> Result<()> {
    let common = Path::new(common_dir);
    let ancestry = GitProbe::new()?
        .workspace_command_bound(
            Path::new(checkout),
            &["merge-base", "--is-ancestor", comparison_base, tip],
            GitBinding {
                git_dir: common,
                common_dir: common,
            },
            Instant::now() + CLEANUP_TIME,
        )
        .await?;
    if ancestry.code != 0 {
        return Err(problem(
            ErrorCode::IdentityChanged,
            "Task Workspace seed is not proven to descend from its comparison base",
        ));
    }
    Ok(())
}

fn task_git_preparation(
    scope: &CommandScope,
    input: WorkspacePreparationInput,
) -> WorkspacePreparation {
    WorkspacePreparation {
        agent: scope.attempt_id.clone(),
        target_generation: scope.r#gen,
        start_command_id: scope.op_id.clone(),
        project: input.project,
        repo_path: input.repo_path,
        repo_common_dir: input.repo_common_dir,
        requested_branch: input.requested_branch,
        base_ref: input.base_ref,
        base_oid: input.base_oid,
        worktree_path: input.worktree_path,
        frozen_setup: input.frozen_setup,
        phase: WorkspacePhase::Creating,
        setup_index: 0,
        outcome: None,
        updated_at: now_ms(),
    }
}

async fn prove_task_workspace_mutator_exit(
    scope: &CommandScope,
    identity: Option<&ProcessIdentity>,
) -> Result<()> {
    #[cfg(windows)]
    {
        let job = crate::platform::custody::agent_custody_name("integration", &scope.op_id, 1);
        let deadline = Instant::now() + CLEANUP_TIME;
        loop {
            if crate::platform::windows::named_job_closed(&job)?
                && match identity {
                    Some(identity) => !eliot_client::platform::windows::recorded_process_alive(
                        identity.pid,
                        identity.start_time,
                    )?,
                    None => true,
                }
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                break;
            }
            sleep_until((Instant::now() + Duration::from_millis(50)).min(deadline)).await;
        }
    }
    #[cfg(target_os = "linux")]
    if let Some(identity) = identity {
        let _ = scope;
        let boot = crate::platform::unix::host_boot_id()?;
        if boot != identity.host_boot_id
            || (!eliot_client::platform::linux_process::recorded_process_alive(
                identity.pid,
                identity.start_time,
            )? && crate::platform::unix::recorded_process_group_empty(identity.pid)?)
        {
            return Ok(());
        }
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    let _ = (scope, identity);
    Err(problem(
        ErrorCode::Unknown,
        "Task workspace Git custody needs readback",
    ))
}

fn require_task_git_verified(outcome: WorkspaceCreationOutcome) -> Result<()> {
    match outcome {
        WorkspaceCreationOutcome::Verified { .. } => Ok(()),
        other => Err(workspace_creation_error(&other).unwrap_or_else(|| {
            problem(
                ErrorCode::Unknown,
                "Task workspace Git identity is unconfirmed",
            )
        })),
    }
}

async fn newer_main_history(
    git: &GitProbe,
    root: &Path,
    base: &str,
    tips: &[String],
) -> Option<String> {
    // Bound each Git capture even for SHA-256 repositories. Page over the same
    // immutable tips, never over moving main refs.
    const PAGE: usize = 8192;
    let limit = format!("--max-count={PAGE}");
    let deadline = Instant::now() + GIT_TIME;
    let mut history = String::new();
    let mut count = 0;
    loop {
        let skip = format!("--skip={count}");
        let mut page = None;
        for command in [
            &["rev-list"][..],
            &[
                "log",
                "--format=%H",
                "--no-notes",
                "--no-show-signature",
                "--no-color",
            ],
        ] {
            let mut args = command.to_vec();
            args.extend([limit.as_str(), skip.as_str()]);
            args.extend(tips.iter().map(String::as_str));
            args.extend(["--not", base, "--"]);
            if let Ok(output) = git.workspace_command(root, &args, deadline).await
                && output.code == 0
                && let Ok(text) = String::from_utf8(output.stdout)
                && (count > 0 || !text.is_empty())
                && text
                    .lines()
                    .all(|oid| oid.len() == base.len() && eliot_core::api::is_git_oid(oid))
            {
                page = Some(text);
                break;
            }
        }
        let page = page?;
        let rows = page.lines().count();
        history.push_str(&page);
        count += rows;
        if rows < PAGE {
            return Some(history);
        }
    }
}

async fn write_task_card(
    preparation: &WorkspacePreparation,
    handoff: Option<&TaskWorkspaceHandoff>,
    role: eliot_core::AttemptRole,
    task_md: &mut String,
) -> Result<()> {
    let base = handoff.map_or(preparation.base_oid.as_str(), |handoff| {
        &handoff.comparison_base
    });
    task_md.push_str(&crate::work_truth::workspace_card_guidance(role, base));
    let path = PathBuf::from(&preparation.worktree_path);
    let contents = task_md.as_bytes().to_vec();
    tokio::task::spawn_blocking(move || copy_task_definition(&path, &contents))
        .await
        .map_err(|_| problem(ErrorCode::Internal, "Task definition copy did not complete"))?
}

fn copy_task_definition(path: &Path, bytes: &[u8]) -> Result<()> {
    let root = crate::platform::script_file::Directory::open(path)?;
    let directory = match root.create_directory(".swarm") {
        Ok(directory) => directory,
        Err(_) => crate::platform::script_file::Directory::open(&path.join(".swarm"))?,
    };
    if let Ok(mut file) = directory.file("task.md") {
        let observed = crate::platform::script_file::read(&mut file)?;
        if observed == bytes {
            return Ok(());
        }
        return directory.replace("task.md", &file, &observed, bytes);
    }
    directory.publish_new("task.md", bytes)
}

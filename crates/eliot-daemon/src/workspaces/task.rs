use super::*;
use crate::git_actions::task_publication;
use eliot_core::{CommandScope, ProcessIdentity, api::ProjectRegistrationView};
use eliot_store::{TaskWorkspaceCustody, TaskWorkspaceHandoff};

pub(crate) struct TaskWorkspaceResult {
    pub commit: String,
    pub tree: String,
    pub paths: Vec<String>,
}

impl WorkspaceManager {
    pub(crate) async fn inspect_task_workspace_result(
        &self,
        scope: &CommandScope,
        role: eliot_core::AttemptRole,
        input: &WorkspacePreparationInput,
        require_clean: bool,
    ) -> Result<TaskWorkspaceResult> {
        use crate::git_monitor::GitProbe;

        let branch = scope.workspace_branch(role);
        let expected = self.inner.data_root.join("worktrees").join(&branch);
        if input.requested_branch != branch
            || expected.to_str().is_none_or(|path| {
                eliot_core::workspace_path_key(path)
                    != eliot_core::workspace_path_key(&input.worktree_path)
            })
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
        let paths = git
            .scope_committed(&state.root, &input.base_oid, &commit)
            .await?;
        Ok(TaskWorkspaceResult {
            commit,
            tree: tree_oid.to_owned(),
            paths,
        })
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
        scope: &CommandScope,
        role: eliot_core::AttemptRole,
        registration: &ProjectRegistrationView,
        saved: Option<TaskWorkspaceCustody>,
        task_md: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(PathBuf, Option<TaskWorkspaceHandoff>)> {
        scope.validate()?;
        let git = WorkspaceGit::new()?;
        let (input, git_scope, ready, prior_process, handoff) = if let Some(saved) = saved {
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
            let branch = scope.workspace_branch(role);
            let path = self.inner.data_root.join("worktrees").join(&branch);
            let path = path.to_str().ok_or_else(|| {
                problem(
                    ErrorCode::Invalid,
                    "managed Task workspace path is not UTF-8",
                )
            })?;
            let predecessor = self
                .inner
                .store
                .lock()
                .await
                .task_workspace_predecessor(scope, now_ms())?;
            let handoff = if let Some(predecessor) = predecessor {
                Some(
                    self.read_task_workspace_handoff(&git, registration, predecessor)
                        .await?,
                )
            } else {
                None
            };
            let frozen = git
                .freeze(
                    &registration.checkout,
                    &branch,
                    handoff.as_ref().map(|handoff| handoff.tip.as_str()),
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
            let base_oid = if handoff.is_some() {
                frozen.base_oid
            } else if task_publication::origin_endpoint(registration).is_some() {
                task_publication::fetch_workspace_base(
                    &self.inner.data_root,
                    registration,
                    &frozen.base_oid,
                    shutdown,
                )
                .await
                .map_err(|error| error.with_where(task_publication::WORKSPACE_BASE_FAILURE))?
            } else {
                let (task, _) = self.inner.store.lock().await.task_definition(&scope.task)?;
                if task.kind == eliot_core::api::TaskKind::Change {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        "Configure an approved origin publication endpoint for the change Task",
                    )
                    .with_where(task_publication::WORKSPACE_BASE_FAILURE));
                }
                frozen.base_oid
            };
            crate::automation::verify_project_registration(&self.inner.data_root, registration)
                .await?;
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
            (input, saved.scope, false, None, handoff)
        };
        if input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task repository registration changed",
            ));
        }
        let preparation = task_git_preparation(&git_scope, input);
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
                    self.create_task_worktree(&git, scope, &preparation).await?;
                    require_task_git_verified(git.inspect(&preparation).await)?;
                }
                outcome => require_task_git_verified(outcome)?,
            }
            self.inner
                .store
                .lock()
                .await
                .confirm_task_workspace(scope, now_ms())?;
        } else {
            require_task_git_verified(git.inspect_retained(&preparation).await)?;
        }
        let path = PathBuf::from(&preparation.worktree_path);
        let copy_path = path.clone();
        let contents = task_md.as_bytes().to_vec();
        tokio::task::spawn_blocking(move || copy_task_definition(&copy_path, &contents))
            .await
            .map_err(|_| problem(ErrorCode::Internal, "Task definition copy did not complete"))??;
        Ok((path, handoff))
    }

    async fn read_task_workspace_handoff(
        &self,
        git: &WorkspaceGit,
        registration: &ProjectRegistrationView,
        source: TaskWorkspaceCustody,
    ) -> Result<TaskWorkspaceHandoff> {
        use crate::git_monitor::{GitBinding, GitProbe};

        let comparison_base = source
            .comparison_base()
            .ok_or_else(|| {
                problem(
                    ErrorCode::SourceIntegrity,
                    "Previous Task Workspace comparison base is missing",
                )
            })?
            .to_owned();
        let input = source.preparation.ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Previous Task Workspace preparation is missing",
            )
        })?;
        let branch = source.scope.workspace_branch(source.attempt.role);
        let path = self.inner.data_root.join("worktrees").join(&branch);
        if input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
            || input.requested_branch != branch
            || path.to_str().is_none_or(|path| {
                eliot_core::workspace_path_key(path)
                    != eliot_core::workspace_path_key(&input.worktree_path)
            })
            || !eliot_core::api::is_git_oid(&comparison_base)
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Previous Task Workspace is outside its repository reservation",
            ));
        }
        prove_task_workspace_mutator_exit(&source.scope, source.workspace_process.as_ref()).await?;
        let preparation = task_git_preparation(&source.scope, input);
        let WorkspaceCreationOutcome::Verified { head: tip, .. } =
            git.inspect_retained(&preparation).await
        else {
            return Err(problem(
                ErrorCode::Unavailable,
                "Previous Task Workspace branch tip could not be verified for handoff",
            ));
        };
        let common = Path::new(&preparation.repo_common_dir);
        let ancestry = GitProbe::new()?
            .workspace_command_bound(
                Path::new(&preparation.repo_path),
                &["merge-base", "--is-ancestor", &comparison_base, &tip],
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
                "Previous Task Workspace tip is not proven to descend from its comparison base",
            ));
        }
        Ok(TaskWorkspaceHandoff {
            source: source.scope,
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
        task_md: &str,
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
        let path = PathBuf::from(&preparation.worktree_path);
        let contents = task_md.as_bytes().to_vec();
        tokio::task::spawn_blocking(move || copy_task_definition(&path, &contents))
            .await
            .map_err(|_| {
                problem(
                    ErrorCode::Internal,
                    "Task definition refresh did not complete",
                )
            })??;
        Ok(())
    }

    /// The caller has already committed terminal Task evidence and confirmed process
    /// exit. Preserve the verified branch tip under the deterministic archive
    /// ref. Dirty work remains in the Workspace for the Owner to inspect.
    pub(crate) async fn archive_task_workspace(
        &self,
        saved: TaskWorkspaceCustody,
    ) -> Result<String> {
        use crate::git_monitor::{GitBinding, GitProbe};

        let scope = saved.scope;
        let input = saved.preparation.ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Terminal Task Workspace preparation is missing",
            )
        })?;
        let expected_branch = scope.workspace_branch(saved.attempt.role);
        let expected_path = self
            .inner
            .data_root
            .join("worktrees")
            .join(&expected_branch);
        let expected_path = expected_path.to_str().ok_or_else(|| {
            problem(
                ErrorCode::Invalid,
                "managed Task workspace path is not UTF-8",
            )
        })?;
        if input.requested_branch != expected_branch
            || eliot_core::workspace_path_key(&input.worktree_path)
                != eliot_core::workspace_path_key(expected_path)
            || !saved.ready
            || saved.stop_proof.is_none()
        {
            return Err(problem(
                ErrorCode::BadState,
                "Task archive requires its prepared Workspace and confirmed exit",
            ));
        }
        let preparation = task_git_preparation(&scope, input);
        let WorkspaceCreationOutcome::Verified { head: tip, .. } =
            WorkspaceGit::new()?.inspect_retained(&preparation).await
        else {
            return Err(problem(
                ErrorCode::Unknown,
                "Terminal Task Workspace could not be verified for archival",
            ));
        };
        let archive = expected_branch.replacen("swarm/", "refs/swarm/archive/", 1);
        let probe = GitProbe::new()?;
        let repo = Path::new(&preparation.repo_path);
        let common = Path::new(&preparation.repo_common_dir);
        let binding = GitBinding {
            git_dir: common,
            common_dir: common,
        };
        let read = || async {
            let found = probe
                .workspace_command_bound(
                    repo,
                    &[
                        "for-each-ref",
                        "--format=%(refname)%00%(objectname)%00%(symref)",
                        &archive,
                    ],
                    binding,
                    Instant::now() + CLEANUP_TIME,
                )
                .await?;
            if found.code != 0 {
                return Err(problem(
                    ErrorCode::Unknown,
                    "Task archive ref could not be read",
                ));
            }
            for line in found.stdout.split(|byte| *byte == b'\n') {
                let mut fields = line
                    .strip_suffix(b"\r")
                    .unwrap_or(line)
                    .split(|byte| *byte == 0);
                if fields.next() == Some(archive.as_bytes()) {
                    let exact = fields.next() == Some(tip.as_bytes()) && fields.next() == Some(b"");
                    return if exact {
                        Ok(true)
                    } else {
                        Err(problem(
                            ErrorCode::ArchiveCollision,
                            "Task archive ref has a different identity",
                        ))
                    };
                }
            }
            Ok(false)
        };
        if !read().await? {
            let transaction = format!(
                "start\noption no-deref\nverify refs/heads/{expected_branch} {tip}\noption no-deref\ncreate {archive} {tip}\nprepare\ncommit\n"
            );
            #[expect(
                clippy::disallowed_types,
                reason = "Archival passes an exact prepared Git ref transaction to process custody."
            )]
            let command: Command = probe
                .prepare_workspace_command(
                    repo,
                    &["update-ref", "--stdin"],
                    binding,
                    Instant::now() + CLEANUP_TIME,
                )
                .await?;
            let (_cancellation, stop) = watch::channel(false);
            let _ = crate::scripts::process::run_owned_process(
                command,
                transaction.into_bytes(),
                CLEANUP_TIME,
                Arc::new(SecretPolicy::default()),
                stop,
            )
            .await;
            if !read().await? {
                return Err(problem(
                    ErrorCode::Unknown,
                    "Task archive ref has no confirmed readback",
                ));
            }
        }
        Ok(tip)
    }

    async fn create_task_worktree(
        &self,
        git: &WorkspaceGit,
        scope: &CommandScope,
        preparation: &WorkspacePreparation,
    ) -> Result<()> {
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
                Ok(())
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

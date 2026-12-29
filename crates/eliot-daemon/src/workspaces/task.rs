mod cleanup;
mod wip;

use super::*;
use crate::git_actions::task_publication;
use crate::git_monitor::{GitBinding, GitProbe};
use eliot_core::{CommandScope, ProcessIdentity, api::ProjectRegistrationView};
use eliot_store::{
    TaskCheckpointWatch, TaskIntegrationRework, TaskRuntimeIntent, TaskStopProof, TaskWip,
    TaskWorkspaceCustody, TaskWorkspaceHandoff,
};

pub(crate) struct TaskWorkspaceResult {
    pub commit: String,
    pub tree: String,
    pub paths: Vec<String>,
    pub tracked_dirty: bool,
    pub rework_complete: bool,
}

pub(crate) struct NewerMainCommits {
    /// One proven common commit at most per main ref, independent of listing success.
    pub tips: Vec<String>,
    pub history: Option<String>,
}

impl WorkspaceManager {
    /// Observe the original reservation only. No Git, cleanup, or termination.
    #[cfg(windows)]
    pub(crate) fn cancelled_workspace_absent(
        &self,
        workspace: &TaskWorkspaceCustody,
    ) -> Result<bool> {
        let preparation = workspace.git_preparation()?;
        let scope = &workspace.scope;
        let role = workspace.attempt.role;
        let job = crate::platform::custody::agent_custody_name("integration", &scope.op_id, 1);
        if preparation.requested_branch != scope.workspace_branch(role)
            || !task_workspace_path_matches(
                &self.inner.data_root,
                scope,
                role,
                &preparation.worktree_path,
                false,
            )
            || crate::platform::windows::named_job_exists(&job)?
        {
            return Ok(false);
        }
        let path = Path::new(&preparation.worktree_path);
        let Some(parent) = observe_worktree_absence(path)? else {
            return Ok(false);
        };
        if !frozen_worktree_repository_absent(&preparation)? {
            return Ok(false);
        }
        confirm_worktree_absence(path, &parent)?;
        Ok(true)
    }

    /// Verify the exact managed checkout before attaching a ref observer.
    /// These directory handles must not outlive the probe: on Windows, doing
    /// so would prevent the existing Workspace owner from removing it.
    pub(crate) async fn verify_checkpoint_watch(&self, watch: &TaskCheckpointWatch) -> Result<()> {
        self.checkpoint_watch_checkout(watch).await.map(|_| ())
    }

    /// A ref notification carries no OID. Observe only the literal managed
    /// ref in its verified checkout: never HEAD's peeled replacement or
    /// another ref which resolves to the same commit.
    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn read_checkpoint_ref(
        &self,
        watch: &TaskCheckpointWatch,
    ) -> Result<Option<(String, String)>> {
        let checkout = self.checkpoint_watch_checkout(watch).await?;
        let output = GitProbe::new()?
            .workspace_command_bound(
                &checkout.root.path,
                &[
                    "for-each-ref",
                    "--count=1",
                    "--format=%(refname)%09%(objectname)%09%(objecttype)%09%(symref)%09%(tree)",
                    &watch.head_ref,
                ],
                checkout.binding(),
                Instant::now() + CLEANUP_TIME,
            )
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "Checkpoint ref read failed",
            ));
        }
        let fresh = crate::workspace_git::DiffCheckout::open(
            &watch.worktree_path,
            Some(&watch.common_dir),
        )?;
        if !checkout.same_identity_checked(&fresh)? {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Checkpoint ref checkout changed during read",
            ));
        }
        parse_checkpoint_ref(&watch.head_ref, &output.stdout)
    }

    async fn checkpoint_watch_checkout(
        &self,
        watch: &TaskCheckpointWatch,
    ) -> Result<crate::workspace_git::DiffCheckout> {
        use crate::workspace_git::DiffCheckout;
        let changed = || {
            problem(
                ErrorCode::IdentityChanged,
                "Task checkpoint Workspace binding changed",
            )
        };
        if !task_workspace_path_matches(
            &self.inner.data_root,
            &watch.runtime,
            eliot_core::AttemptRole::Executor,
            &watch.worktree_path,
            false,
        ) {
            return Err(changed());
        }
        let open = || DiffCheckout::open(&watch.worktree_path, Some(&watch.common_dir));
        let checkout = open()?;
        let binding = checkout.binding();
        if binding.git_dir == binding.common_dir {
            return Err(changed());
        }
        #[cfg(windows)]
        if let Some(expected) = &watch.worktree_identity
            && checkout.root.creation_identity()? != *expected
        {
            return Err(changed());
        }
        let output = GitProbe::new()?
            .workspace_command_bound(
                &checkout.root.path,
                &["symbolic-ref", "--no-recurse", "-q", "HEAD"],
                binding,
                Instant::now() + CLEANUP_TIME,
            )
            .await?;
        let branch = std::str::from_utf8(&output.stdout).map_err(|_| changed())?;
        if output.code != 0
            || branch.trim_end_matches(['\r', '\n']) != watch.head_ref
            || !checkout.same_identity_checked(&open()?)?
        {
            return Err(changed());
        }
        Ok(checkout)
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
            self.inner
                .store
                .reserve_cloud_pin(scope, input, &reference, oid)
                .await?;
            let created = git
                .workspace_command(
                    root,
                    &["update-ref", "--no-deref", &reference, oid, ""],
                    deadline,
                )
                .await;
            let pinned = read_task_result_ref(&git, root, &reference).await?;
            if pinned.as_deref() != Some(oid) {
                created?;
                return Err(problem(
                    ErrorCode::Conflict,
                    "Cloud result ref did not read back at the requested OID",
                ));
            }
        }
        self.inner.store.confirm_cloud_pin(scope, oid).await?;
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
            tracked_dirty: false, // A pinned cloud OID has no Attempt worktree.
            rework_complete,
        })
    }

    pub(crate) const MISSING_WIP_SOURCE: &str = "task.wip.frozen_source_absent";

    /// Marks a failed publication-base fetch. Both start paths defer the
    /// intent with the fetch reason instead of refusing or falling back to
    /// the checkout's HEAD.
    pub(crate) const WORKSPACE_BASE_FETCH_WAIT: &str = "task.workspace_base_fetch";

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
        prove_task_workspace_mutator_exit(&workspace.scope, workspace.workspace_process.as_ref())
            .await?;
        let scope = intent.scope.clone();
        let process = identity.clone();
        let (start, retained) =
            crate::common::read_snapshot(&self.inner.projection_readers, move |store| {
                store.task_wip_source(&scope, &process)
            })
            .await?;
        let wip = if let Some(wip) = retained {
            wip
        } else {
            let Some(mut wip) = self
                .prepare_workspace_wip(workspace, shutdown.clone())
                .await?
            else {
                return Ok(None);
            };
            let plan = wip.prepare_plan()?;
            self.inner.store.apply((&start, identity, plan)).await?;
            wip.finding = None;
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
            .admission()
            .await
            .ensure_task_control_durable()?;
        let preparation = workspace.git_preparation()?;
        retain_task_wip(&preparation, &wip).await?;
        Ok(Some(wip))
    }

    async fn prepare_workspace_wip(
        &self,
        workspace: &TaskWorkspaceCustody,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<TaskWip>> {
        let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
        wip::prepare_task_wip(
            workspace,
            self.task_workspace_branch(&workspace.scope, workspace.attempt.role)
                .await?,
            &self.inner.data_root,
            Arc::new(SecretPolicy::new(secrets)),
            shutdown,
        )
        .await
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
        let preparation = input.clone().bind(
            scope.execution_scope(),
            &scope.op_id,
            WorkspacePhase::Ready,
            0,
        );
        let readback = WorkspaceGit::new()?.inspect_retained(&preparation).await;
        let (commit, _) = verified_checkout(&readback)?;
        let git = GitProbe::new()?;
        let state = git.scope_state(&input.worktree_path).await?;
        if state.head.as_deref() != Some(commit) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task Workspace HEAD changed during result observation",
            ));
        }
        if require_clean {
            let dirty = state
                .changed
                .iter()
                .filter(|path| path.as_str() != ".swarm/task.md")
                .map(String::as_str)
                .collect::<Vec<_>>();
            if !dirty.is_empty() {
                const MAX_LISTED: usize = 10;
                let mut listed = dirty
                    .iter()
                    .take(MAX_LISTED)
                    .copied()
                    .collect::<Vec<_>>()
                    .join(", ");
                if dirty.len() > MAX_LISTED {
                    listed.push_str(&format!(" and {} more", dirty.len() - MAX_LISTED));
                }
                let message = format!(
                    "Task worktree is dirty: {listed}. Commit or remove these changes and submit task.done again."
                );
                return Err(problem(ErrorCode::Conflict, &message));
            }
        }
        let tree_ref = format!("{commit}^{{tree}}");
        let tree = git
            .workspace_command(&state.root, &["rev-parse", "--verify", &tree_ref], None)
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
                        &["merge-base", "--is-ancestor", &input.base_oid, commit],
                        None,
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
            git.scope_committed(&state.root, &input.base_oid, commit)
                .await?
        } else {
            Vec::new()
        };
        // A replacement can carry a copy of the original .git pointer.
        #[cfg(windows)]
        let creation_identity = {
            let execution_scope = scope.execution_scope();
            let worktree_path = input.worktree_path.clone();
            crate::common::read_snapshot(&self.inner.projection_readers, move |store| {
                store.worktree_cache_identity(&execution_scope, &worktree_path)
            })
            .await?
        };
        #[cfg(windows)]
        if let Some(expected) = creation_identity
            && crate::workspace_git::worktree_directory_identity(&preparation)? != expected
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task result directory is not the originally created worktree",
            ));
        }
        Ok(TaskWorkspaceResult {
            commit: commit.to_owned(),
            tree: tree_oid.to_owned(),
            paths,
            tracked_dirty: state.tracked_dirty,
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
                .workspace_command(root, &["rev-parse", "--verify", reference], None)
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
                .workspace_command(root, &["merge-base", commit, main], None)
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
                    None,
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
        let preparation = saved.git_preparation()?;
        prove_task_workspace_mutator_exit(&saved.scope, saved.workspace_process.as_ref()).await?;
        let outcome = WorkspaceGit::new()?.inspect(&preparation).await;
        let present = match outcome {
            WorkspaceCreationOutcome::Failed { code, .. } if code == "not_created" => false,
            other => {
                verified_checkout(&other)?;
                true
            }
        };
        self.inner
            .store
            .confirm_revoked_task_workspace(stop, saved.workspace_process.as_ref(), present)
            .await
    }

    pub(crate) async fn prepare_task_workspace(
        &self,
        intent: &TaskRuntimeIntent,
        registration: &ProjectRegistrationView,
        task_md: &mut String,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(PathBuf, Option<TaskWorkspaceHandoff>)> {
        let scope = &intent.scope;
        let role = intent.attempt.role;
        scope.validate()?;
        let git = WorkspaceGit::new()?;
        let launch = if role == eliot_core::AttemptRole::Executor {
            self.inner
                .store
                .read(|snapshot| snapshot.task_launch_binding(&scope.task))?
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
        let saved = if let Some(saved) = intent.workspace.as_ref() {
            saved.clone()
        } else {
            let predecessor = self
                .inner
                .store
                .read(|snapshot| snapshot.task_workspace_predecessor(scope, now_ms()))?;
            let handoff = if let Some(predecessor) = predecessor.as_ref() {
                Some(
                    self.read_task_workspace_handoff(&git, registration, predecessor)
                        .await?,
                )
            } else {
                None
            };
            let rejected = if handoff.is_none() && role == eliot_core::AttemptRole::Executor {
                self.inner
                    .store
                    .read(|snapshot| snapshot.task_integration_rework(scope))?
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
                    .or_else(|| rejected.as_ref().map(|work| work.rejected_commit.as_str()));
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
                // A predecessor tip, a rejected candidate or an explicit launch
                // base keeps its present seed. Any other new Workspace starts
                // from the freshly fetched publication base, whatever branch
                // the registered checkout has open; the checkout itself is
                // never switched. Without an approved publication origin the
                // local HEAD remains the base. A failed fetch never falls
                // back to HEAD: the tagged error defers the start with its
                // reason on both start paths.
                let base_oid = if seed.is_none()
                    && explicit_base.is_none()
                    && registration.approved_publication_origin().is_some()
                {
                    task_publication::fetch_workspace_base(
                        &self.inner.data_root,
                        registration,
                        &frozen.base_oid,
                        shutdown,
                    )
                    .await
                    .map_err(|error| error.with_where(Self::WORKSPACE_BASE_FETCH_WAIT))?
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
            let mut store = self.inner.store.admission().await;
            if store
                .get_project_registration("owner", &registration.id)?
                .is_none_or(|current| current.revision != registration.revision)
            {
                return Err(problem(
                    ErrorCode::StaleRevision,
                    "Task Project registration changed before reserving its Workspace",
                ));
            }
            store.reserve_task_workspace(scope, &input, handoff.as_ref(), now_ms())?
        };
        let input = saved.preparation.as_ref().ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "Task Workspace preparation is missing",
            )
        })?;
        if input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
            || launch.as_ref().is_some_and(|binding| {
                let base = saved.comparison_base().unwrap_or(&input.base_oid);
                !binding.matches_workspace(input, base)
            })
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task repository registration changed",
            ));
        }
        let preparation = saved.git_preparation()?;
        if preparation.phase == WorkspacePhase::Unknown
            || (preparation.phase == WorkspacePhase::Creating
                && (intent.workspace.is_some() || saved.workspace_process.is_some()))
        {
            // A live or unproven Git writer defers dispatch. Refusing the
            // native start would incorrectly claim confirmed absence.
            prove_task_workspace_mutator_exit(&saved.scope, saved.workspace_process.as_ref())
                .await
                .map_err(|error| error.with_code(ErrorCode::ProcessCustodyUnproven))?;
        }
        let (verified, _) = self
            .prepare_checkout(
                &git,
                &preparation,
                CheckoutOwner::Attempt(scope, saved.workspace_process.as_ref()),
            )
            .await?
            .ok_or_else(|| problem(ErrorCode::Busy, "Workspace creation deferred"))?;
        if saved.ready
            && let Some(base) = launch
                .as_ref()
                .and_then(|binding| binding.base_oid.as_deref())
        {
            let (head, _) = verified_checkout(&verified)?;
            require_task_seed_ancestry(
                &preparation.repo_path,
                &preparation.repo_common_dir,
                base,
                head,
            )
            .await?;
        }
        let common = PathBuf::from(&preparation.repo_common_dir);
        let excluded = tokio::task::spawn_blocking(move || exclude_task_card(&common))
            .await
            .map_err(|_| problem(ErrorCode::Internal, "Task card exclusion did not complete"))
            .and_then(|result| result);
        if let Err(error) = excluded {
            // The card is required input, but a local ignore rule is presentation.
            // Preserve an owner's unavailable or specially configured Git metadata.
            let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
            crate::logging::record(
                &SecretPolicy::new(secrets),
                "task.card_exclude_unavailable",
                &[("task", &scope.task), ("project", &preparation.project)],
                Some(&error),
            );
        }
        write_task_card(&preparation, saved.handoff.as_ref(), role, task_md).await?;
        Ok((PathBuf::from(preparation.worktree_path), saved.handoff))
    }

    pub(crate) async fn probe_task_infra(
        &self,
        task: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (probe, launch) = {
            let store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            let Some(probe) = store.due_task_infra_probe(task, now_ms())? else {
                return Ok(());
            };
            let launch = store.task_launch_binding(&probe.scope.task)?;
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

        let events = self
            .inner
            .store
            .settle_task_infra_probe(&probe, failure.as_deref())
            .await?;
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
                .read(|snapshot| snapshot.task_launch_binding(&scope.task))?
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
        let input = source.git_preparation()?;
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
        let preparation = input;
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
        let preparation = workspace.git_preparation()?;
        self.verify_ready_start(&WorkspaceGit::new()?, &preparation)
            .await?;
        write_task_card(
            &preparation,
            workspace.handoff.as_ref(),
            workspace.attempt.role,
            task_md,
        )
        .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "The Workspace owner hands a prepared command to Task process custody."
    )]
    pub(super) async fn run_attempt_mutator(
        &self,
        scope: &CommandScope,
        #[cfg(windows)] start: &str,
        command: Command,
    ) -> Result<()> {
        self.inner
            .store
            .admission()
            .await
            .require_task_workspace_creation(scope, now_ms())?;
        crate::scripts::process::run_workspace_mutator(
            command,
            #[cfg(windows)]
            start,
            #[cfg(any(windows, target_os = "linux"))]
            async |identity| {
                self.inner
                    .store
                    .record_task_workspace_process(scope, identity)
                    .await
            },
            GIT_TIME,
        )
        .await
    }
}

#[cfg(any(windows, target_os = "linux"))]
fn parse_checkpoint_ref(reference: &str, stdout: &[u8]) -> Result<Option<(String, String)>> {
    let invalid = || {
        problem(
            ErrorCode::SourceIntegrity,
            "Checkpoint ref proof is invalid",
        )
    };
    let output = std::str::from_utf8(stdout).map_err(|_| invalid())?;
    let mut lines = output.lines();
    let Some(line) = lines.next() else {
        return Ok(None);
    };
    let fields = line.split('\t').collect::<Vec<_>>();
    match fields.as_slice() {
        [name, oid, "commit", "", tree]
            if *name == reference
                && lines.next().is_none()
                && eliot_core::api::is_git_oid(oid)
                && eliot_core::api::is_git_oid(tree)
                && oid.len() == tree.len() =>
        {
            Ok(Some((oid.to_string(), tree.to_string())))
        }
        _ => Err(invalid()),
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
            if let Ok(output) = git.workspace_command(root, &args, None).await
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

/// The generated card is reserved by the Task Workspace contract. Extend
/// the shared local Git exclude file, not the project's versioned ignore
/// rules, and leave every other scratch path visible.
fn exclude_task_card(common: &Path) -> Result<()> {
    use crate::platform::script_file::{self, Directory};

    const PATTERN: &[u8] = b"/.swarm/task.md";
    static WRITE_EXCLUDE: Mutex<()> = Mutex::new(());

    fn has_pattern(bytes: &[u8]) -> bool {
        bytes
            .split(|byte| *byte == b'\n')
            .any(|line| line.strip_suffix(b"\r").unwrap_or(line) == PATTERN)
    }

    let info_path = common.join("info");
    if let Ok(info) = Directory::open(&info_path)
        && let Ok(mut file) = info.file("exclude")
        && has_pattern(&script_file::read(&mut file)?)
    {
        return Ok(());
    }

    // Only the first insertion needs serialization; normal Task starts use
    // the read-only path above. The existing CAS file helper preserves the
    // observed contents and refuses replacement after a concurrent edit.
    let _writer = WRITE_EXCLUDE.lock_recover();
    let info = match Directory::open(&info_path) {
        Ok(info) => info,
        Err(_) => Directory::open(common)?.create_directory("info")?,
    };
    if let Ok(mut file) = info.file("exclude") {
        let observed = script_file::read(&mut file)?;
        if has_pattern(&observed) {
            return Ok(());
        }
        let mut bytes = observed.clone();
        if !bytes.is_empty() && !bytes.ends_with(b"\n") {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(PATTERN);
        bytes.push(b'\n');
        return info.replace("exclude", &file, &observed, &bytes);
    }
    info.publish_new("exclude", b"/.swarm/task.md\n")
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

#[cfg(test)]
mod card_exclude_tests {
    use super::exclude_task_card;
    use std::fs;

    #[test]
    fn task_card_exclusion_preserves_local_rules_and_does_not_duplicate() {
        let root =
            std::env::temp_dir().join(format!("swarm-card-exclude-{}", ulid::Ulid::generate()));
        fs::create_dir(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();

        // Git repositories initialized without a template may lack info/exclude.
        exclude_task_card(&root).unwrap();
        let file = root.join("info").join("exclude");
        assert_eq!(fs::read(&file).unwrap(), b"/.swarm/task.md\n");

        // Existing rules and comments are preserved byte for byte, including
        // an owner file whose final line has no newline.
        let prior = b"# local rules\r\n/private.tmp";
        fs::write(&file, prior).unwrap();
        std::thread::scope(|threads| {
            for _ in 0..4 {
                threads.spawn(|| exclude_task_card(&root).unwrap());
            }
        });
        let expected = b"# local rules\r\n/private.tmp\n/.swarm/task.md\n";
        assert_eq!(fs::read(&file).unwrap(), expected);
        exclude_task_card(&root).unwrap();
        assert_eq!(fs::read(&file).unwrap(), expected);

        // CRLF is recognized as the same exact rule, not a second insertion.
        let crlf = b"# rules\r\n/.swarm/task.md\r\n";
        fs::write(&file, crlf).unwrap();
        exclude_task_card(&root).unwrap();
        assert_eq!(fs::read(&file).unwrap(), crlf);

        fs::remove_file(file).unwrap();
        fs::remove_dir(root.join("info")).unwrap();
        fs::remove_dir(root).unwrap();
    }
}

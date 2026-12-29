//! Managed-worktree orchestration. Store owns intent; setup owns verification;
//! workspace_git owns Git identity/readback. Only this module runs their mutators.

use crate::rpc_latency::StoreChecks as _;
use crate::{
    bus::Bus,
    common::now_ms,
    git_monitor::{canonical_root, reject_links},
    monitor::{Monitoring, WorkspaceProcessContext},
    redaction::SecretSet,
    scripts::process::GitProcess,
    setup,
    workspace_git::{
        AbsentWorktreeAdmin, MissingWorktreeRemoval, RemovalBranch, WorkspaceGit,
        WorktreeRetirement, confirm_worktree_absence, frozen_worktree_repository_absent,
        observe_worktree_absence,
    },
};
use eliot_core::ErrorCode;
use eliot_core::api::{AutomaticCleanupPolicy, CommandResolveRequest, CommandResolveResponse};
use eliot_core::is_start_verb;
use eliot_core::{
    Agent, Command as CoreCommand, CommandState, Error, ProcessSample, ProcessSnapshot,
    ProcessState, Result, SecretPolicy, SubmitCommand, WorkspaceCancelOutcome,
    WorkspaceCreationOutcome, WorkspacePhase, WorkspacePreparation, WorkspacePreparationInput,
    WorkspaceRemovalOutcome, WorkspaceSetupOutcome,
};
use eliot_plugin::sync::LockExt;
use eliot_store::{WorkspaceGitReservation, WorkspaceLaunchCleanup};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    ffi::OsString,
    fs,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Workspace orchestration passes prepared Git commands to its custody owner."
)]
use tokio::process::Command;
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedMutexGuard, watch},
    time::{Instant, sleep_until, timeout_at},
};
use ulid::Ulid;

mod task;

const CLEANUP_TIME: Duration = Duration::from_secs(5);
const CANCEL_TIME: Duration = Duration::from_secs(15);
const GIT_TIME: Duration = Duration::from_secs(60);
const PAGE_SIZE: usize = 100;

use crate::rpc_latency::{StoreHandle, command_submissions::check_binding};

pub(crate) struct RemovalPreflight {
    pub(crate) tip: String,
    scratch: Vec<String>,
    files: Vec<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Key {
    agent: String,
    target_generation: i64,
}

#[derive(Default)]
struct Slot {
    gate: Arc<AsyncMutex<()>>,
    operation: AsyncMutex<()>,
    active: Mutex<Option<ActiveRun>>,
    last: Mutex<Option<RunResult>>,
    removal: Mutex<Option<RemovalProgress>>,
}

struct RemovalProgress {
    command_id: String,
    may_have_begun: bool,
}

impl Slot {
    fn begin_removal(&self, command_id: &str, preparation: &WorkspacePreparation) {
        let mut removal = self.removal.lock_recover();
        if removal
            .as_ref()
            .is_none_or(|state| state.command_id != command_id)
        {
            let may_have_begun = removal.as_ref().is_some_and(|state| state.may_have_begun)
                || native_removal_may_have_begun(preparation);
            *removal = Some(RemovalProgress {
                command_id: command_id.to_owned(),
                may_have_begun,
            });
        }
    }

    fn note_removal_effect(&self, command_id: &str) {
        *self.removal.lock_recover() = Some(RemovalProgress {
            command_id: command_id.to_owned(),
            may_have_begun: true,
        });
    }

    fn removal_may_have_begun(&self, command_id: &str, preparation: &WorkspacePreparation) -> bool {
        if preparation.phase != WorkspacePhase::Removing {
            return true;
        }
        self.removal
            .lock_recover()
            .as_ref()
            .filter(|state| state.command_id == command_id)
            .map_or_else(
                || native_removal_may_have_begun(preparation),
                |state| state.may_have_begun,
            )
    }

    fn refuse_removal(
        &self,
        command_id: &str,
        preparation: &WorkspacePreparation,
        code: &str,
        message: &str,
        location: &str,
    ) -> WorkspaceRemovalOutcome {
        if self.removal_may_have_begun(command_id, preparation) {
            removal_unknown("workspace_removal_may_have_begun")
        } else {
            removal_refused(code, message, location)
        }
    }
}

#[derive(Clone)]
struct ActiveRun {
    cancel: watch::Sender<bool>,
    done: watch::Receiver<Option<RunResult>>,
}

#[derive(Clone, Copy)]
enum RunState {
    Exited(i32),
    Interrupted,
}

#[derive(Clone, Copy)]
struct RunResult {
    state: RunState,
    // Empty known owned scope, not a universal descendant-exit proof on Unix.
    quiescent: bool,
    code: &'static str,
}

#[derive(Clone, Copy)]
enum CheckoutOwner<'a> {
    Agent(&'a Arc<Slot>),
    Attempt(
        &'a eliot_core::CommandScope,
        Option<&'a eliot_core::ProcessIdentity>,
    ),
}

enum WorkspaceRun<'a> {
    Ordinary,
    Retirement(&'a str),
    Removal {
        preparation: &'a WorkspacePreparation,
        launch_tip: &'a str,
    },
}

struct State {
    acl_notices: Arc<crate::acl_notice::AclNotices>,
    data_root: PathBuf,
    store: StoreHandle,
    projection_readers: Arc<eliot_store::ProjectionReaders>,
    bus: Bus,
    secrets: SecretSet,
    progress: watch::Sender<u64>,
    monitoring: Monitoring,
    slots: Mutex<HashMap<Key, Arc<Slot>>>,
    check_locks: Mutex<HashMap<PathBuf, Weak<AsyncMutex<()>>>>,
    startup_gate: AsyncMutex<()>,
    startup_closed: AtomicBool,
}

#[derive(Clone)]
pub(crate) struct WorkspaceManager {
    inner: Arc<State>,
}

pub(crate) fn custody_capability() -> Value {
    let capability = if cfg!(windows) {
        "windows_job_exact"
    } else if cfg!(target_os = "linux") {
        "unix_process_group_degraded"
    } else {
        "unsupported"
    };
    json!({
        "scope": "current_host",
        "capability": capability,
        "exact": cfg!(windows),
        "orphan_possible": !cfg!(windows),
    })
}

impl WorkspaceManager {
    #[expect(
        clippy::too_many_arguments,
        reason = "Workspace custody shares the Router's writer, snapshot readers and lifecycle handles."
    )]
    pub(crate) fn new(
        data_root: PathBuf,
        store: StoreHandle,
        projection_readers: Arc<eliot_store::ProjectionReaders>,
        bus: Bus,
        secrets: SecretSet,
        progress: watch::Sender<u64>,
        monitoring: Monitoring,
        acl_notices: Arc<crate::acl_notice::AclNotices>,
    ) -> Self {
        Self {
            inner: Arc::new(State {
                acl_notices,
                data_root,
                store,
                projection_readers,
                bus,
                secrets,
                progress,
                monitoring,
                slots: Mutex::new(HashMap::new()),
                check_locks: Mutex::default(),
                startup_gate: AsyncMutex::new(()),
                startup_closed: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) fn check_lock(&self, workspace: &str) -> Arc<AsyncMutex<()>> {
        let path = eliot_core::display_path(workspace);
        let key = if cfg!(windows) {
            path.replace('/', "\\").to_ascii_lowercase()
        } else {
            path.to_string()
        };
        let key = eliot_client::normalize_identity_data_dir(Path::new(&key));
        let mut locks = self.inner.check_locks.lock_recover();
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// Freeze a standard managed worktree. The Store finalizes the directory
    /// and any generated branch using the admitted Agent ID. `base_repo` can
    /// point to another checkout of the same repository to resolve the base.
    #[allow(
        clippy::too_many_arguments,
        reason = "Managed worktree preparation binds repository identity, ancestry, and naming"
    )]
    pub(crate) async fn freeze_launch(
        &self,
        repo: &str,
        explicit_branch: Option<&str>,
        base_ref: Option<&str>,
        base_repo: Option<&str>,
        require_parent_ancestry: bool,
        project_slug: &str,
        task_slug: &str,
        profile: &Value,
    ) -> Result<WorkspacePreparationInput> {
        let project_slug = eliot_core::project_slug(project_slug);
        let task_slug = eliot_core::task_slug(task_slug);
        let pending = format!(
            "pending-{}",
            Ulid::generate().to_string().to_ascii_lowercase()
        );
        let (branch, generated_branch) = match explicit_branch {
            Some(branch) => (branch.to_owned(), Some(branch.to_owned())),
            None => (format!("{project_slug}/{pending}"), None),
        };
        let target = self
            .inner
            .data_root
            .join("worktrees")
            .join(&project_slug)
            .join(&pending);
        let target = target
            .to_str()
            .ok_or_else(|| problem(ErrorCode::Invalid, "managed workspace path is not UTF-8"))?;
        let frozen = WorkspaceGit::new()?
            .freeze(
                repo,
                &branch,
                base_ref,
                base_repo,
                target,
                require_parent_ancestry,
            )
            .await?;
        let frozen_setup = setup::freeze(profile, Path::new(&frozen.repo_path))?;
        let input = WorkspacePreparationInput {
            project: frozen.repo_path.clone(),
            repo_path: frozen.repo_path,
            repo_common_dir: frozen.repo_common_dir,
            requested_branch: frozen.requested_branch,
            base_ref: base_ref.map(str::to_owned),
            base_oid: frozen.base_oid,
            worktree_path: frozen.worktree_path,
            frozen_setup,
            generated: Some(eliot_core::GeneratedWorktreeNaming {
                project_slug,
                task_slug,
                branch: generated_branch,
            }),
        };
        self.check_nonsecret(serde_json::to_value(&input).map_err(|_| {
            problem(
                ErrorCode::Invalid,
                "workspace preparation cannot be encoded",
            )
        })?)?;
        Ok(input)
    }

    pub(crate) async fn prepare(
        &self,
        command_id: &str,
        stand_store_root: Option<&Path>,
    ) -> Result<()> {
        let Some((_, preparation)) = self.start(command_id).await? else {
            return Ok(());
        };
        let result = self
            .prepare_workspace(command_id, &preparation, stand_store_root)
            .await;
        self.retire_slots(&preparation.agent).await;
        result
    }

    pub(crate) async fn resolve_workspace_resolution(
        &self,
        request: &CommandResolveRequest,
        preparation: &WorkspacePreparation,
    ) -> Result<CommandResolveResponse> {
        let result = async {
            let slot = self.register_slot(preparation).await?;
            let _operation = slot.operation.lock().await;
            if request.resolution == eliot_core::api::CommandResolution::Applied {
                let _gate = slot.gate.clone().lock_owned().await;
                if let Some(value) = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.stored_command_resolution("owner", request))?
                {
                    return Ok(value);
                }
                if preparation.phase != WorkspacePhase::Unknown
                    || slot.active.lock_recover().is_some()
                    || !preparation.outcome.as_ref().is_some_and(|outcome| {
                        eliot_store::Store::is_legacy_missing_branch_removal(
                            outcome,
                            &request.command_id,
                        )
                    })
                {
                    return Err(problem(
                        ErrorCode::BadState,
                        "workspace process custody has not drained",
                    ));
                }
                let git = WorkspaceGit::new()?;
                let artifact = self.worktree_artifact(preparation)?;
                let outcome = git
                    .verify_absent_removal(preparation, artifact.as_ref())
                    .await?;
                let mut store = self.inner.store.admission().await;
                check_binding(&store)?;
                let change = store.resolve_command_with_absent_removal(
                    request,
                    preparation,
                    &outcome,
                    now_ms(),
                )?;
                self.publish(&change.events);
                return Ok(change.value);
            }

            {
                let _gate = slot.gate.clone().lock_owned().await;
                let preflight = {
                    let store = self.inner.store.admission().await;
                    check_binding(&store)?;
                    store.preflight_workspace_launch_resolution(
                        "owner",
                        request,
                        preparation,
                        now_ms(),
                    )?
                };
                if let Some(value) = preflight {
                    return Ok(value);
                }
                if !self
                    .reconcile_previous_processes(&slot, preparation)
                    .await?
                {
                    return Err(problem(
                        ErrorCode::BadState,
                        "workspace process custody has not drained",
                    ));
                }
            }

            // Hold the operation lock across both Git phases. Drop the slot
            // gate before the bounded runner reacquires it for process custody.
            let git = WorkspaceGit::new()?;
            let cleanup = self
                .cleanup_unstarted_launch_workspace(&slot, &git, preparation, request)
                .await?;

            let _gate = slot.gate.clone().lock_owned().await;
            if !workspace_git_effect_quiescent(&slot) {
                return Err(problem(
                    ErrorCode::BadState,
                    "workspace process custody changed during cleanup",
                ));
            }
            let mut store = self.inner.store.admission().await;
            check_binding(&store)?;
            if let Some(value) = store.preflight_workspace_launch_resolution(
                "owner",
                request,
                preparation,
                now_ms(),
            )? {
                return Ok(value);
            }
            let change = store.resolve_command_with_workspace_launch_cleanup(
                "owner",
                request,
                preparation,
                &cleanup,
                now_ms(),
            )?;
            self.publish(&change.events);
            Ok(change.value)
        }
        .await;
        self.retire_slots(&preparation.agent).await;
        result
    }

    fn worktree_artifact(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<eliot_core::api::ArtifactView>> {
        self.inner
            .store
            .read(|snapshot| snapshot.known_artifact_path(&preparation.worktree_path))
    }

    pub(crate) async fn reconcile_no_write_removal(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
        let result = async {
            let slot = self.register_slot(preparation).await?;
            let _operation = slot.operation.lock().await;
            let _gate = slot.gate.clone().lock_owned().await;
            if slot.active.lock_recover().is_some()
                || slot.last.lock_recover().is_some_and(|last| !last.quiescent)
            {
                return Ok(false);
            }
            let expected_tip = command.args["expected_tip"].as_str();
            let artifact = self.worktree_artifact(preparation)?;
            let proof = WorkspaceGit::new()?
                .reconcile_unwritten_removal(preparation, expected_tip, artifact.as_ref())
                .await;
            let Some(proof) = (match proof {
                // A retained registration needs a path/owner event, not a
                // timed replay of the same no-write observation.
                Err(error) if error.code == ErrorCode::CustodyUnproven => return Ok(false),
                other => other?,
            }) else {
                return Ok(false);
            };

            let change = self
                .inner
                .store
                .reconcile_no_write_removal(preparation, &command.id, proof)
                .await?;
            self.publish(&change.events);
            Ok(change.value)
        }
        .await;
        self.retire_slots(&preparation.agent).await;
        result
    }

    async fn cleanup_unstarted_launch_workspace(
        &self,
        slot: &Arc<Slot>,
        git: &WorkspaceGit,
        preparation: &WorkspacePreparation,
        request: &CommandResolveRequest,
    ) -> Result<WorkspaceLaunchCleanup> {
        if git.creation_is_absent(preparation).await? {
            return Ok(WorkspaceLaunchCleanup::Removed);
        }

        let verification = "owner resolved a managed launch before native start";
        match git.prepare_created_worktree_rollback(preparation).await {
            Ok(Some(command)) => {
                if self
                    .run_creation_rollback(
                        slot,
                        preparation,
                        command,
                        verification,
                        "worktree",
                        Some(request),
                    )
                    .await?
                    .is_some()
                {
                    return Err(problem(
                        ErrorCode::Unknown,
                        "bounded worktree removal did not reach a verified terminal result",
                    ));
                }
            }
            Ok(None) => {}
            Err(error) => {
                if let Some(cleanup) = preserved_launch_cleanup(
                    &error,
                    "workspace.rollback.created_worktree",
                    &preparation.worktree_path,
                ) {
                    return Ok(cleanup);
                }
                return Err(error);
            }
        }

        match git.prepare_failed_checkout_rollback(preparation).await {
            Ok(Some(command)) => {
                if self
                    .run_creation_rollback(
                        slot,
                        preparation,
                        command,
                        verification,
                        "branch",
                        Some(request),
                    )
                    .await?
                    .is_some()
                {
                    return Err(problem(
                        ErrorCode::Unknown,
                        "bounded branch removal did not reach a verified terminal result",
                    ));
                }
            }
            Ok(None) => {}
            Err(error) => {
                let location = format!(
                    "{}#refs/heads/{}",
                    preparation.repo_common_dir, preparation.requested_branch
                );
                if let Some(cleanup) =
                    preserved_launch_cleanup(&error, "workspace.rollback.empty_branch", &location)
                {
                    return Ok(cleanup);
                }
                return Err(error);
            }
        }

        if git.creation_is_absent(preparation).await? {
            Ok(WorkspaceLaunchCleanup::Removed)
        } else {
            Err(problem(
                ErrorCode::Unknown,
                "workspace path, Git registration, and branch are not all absent after rollback",
            ))
        }
    }

    async fn inspect_resume_git(
        &self,
        git: &WorkspaceGit,
        preparation: &WorkspacePreparation,
    ) -> WorkspaceCreationOutcome {
        let prior_generation = preparation.target_generation.saturating_sub(1);
        let prior_drift = match preparation.marker().previous_creation() {
            Some(WorkspaceCreationOutcome::Verified { branch_drift, .. }) => branch_drift,
            _ => None,
        };
        git.inspect_resume_retained(
            preparation,
            prior_drift.as_deref(),
            |branch, observed_at| async move {
                self.inner.store.read(|snapshot| {
                    snapshot.native_branch_switch_candidates(
                        &preparation.agent,
                        prior_generation,
                        &preparation.worktree_path,
                        &branch,
                        observed_at,
                    )
                })
            },
        )
        .await
    }

    async fn prepare_workspace(
        &self,
        command_id: &str,
        preparation: &WorkspacePreparation,
        stand_store_root: Option<&Path>,
    ) -> Result<()> {
        let slot = self.register_slot(preparation).await?;
        let _operation = slot.operation.lock().await;
        let git = WorkspaceGit::new()?;
        let mut verified_ready = None;
        loop {
            let Some((agent, current)) = self.start(command_id).await? else {
                return Err(problem(
                    ErrorCode::StaleGeneration,
                    "workspace preparation disappeared",
                ));
            };
            require_same(preparation, &current)?;
            let marker = current.marker();
            if marker.cancel_requested == Some(true) {
                return Err(problem(
                    ErrorCode::BadState,
                    "workspace cancellation is pending",
                ));
            }
            match current.phase {
                WorkspacePhase::Ready => {
                    if verified_ready.as_ref() != Some(&current)
                        && let Err(error) = self
                            .prepare_checkout(&git, &current, CheckoutOwner::Agent(&slot))
                            .await
                    {
                        if agent.generation > 0 {
                            return Err(error);
                        }
                        return Err(problem(
                            ErrorCode::Unknown,
                            "ready workspace identity is unavailable",
                        ));
                    }
                    let _gate = slot.gate.clone().lock_owned().await;
                    self.require_current(&current, WorkspacePhase::Ready)
                        .await?;
                    self.check_managed_worktree_acl(&current).await?;
                    return Ok(());
                }
                WorkspacePhase::Creating => {
                    let reuse = current.marker().reuse.ok_or_else(|| {
                        problem(
                            ErrorCode::Unknown,
                            "workspace creation does not match its start",
                        )
                    })?;
                    let (outcome, created_here) = if reuse {
                        (self.inspect_resume_git(&git, &current).await, false)
                    } else {
                        let Some(result) = self
                            .prepare_checkout(&git, &current, CheckoutOwner::Agent(&slot))
                            .await?
                        else {
                            continue;
                        };
                        result
                    };
                    let _gate = slot.gate.clone().lock_owned().await;
                    self.require_current(&current, WorkspacePhase::Creating)
                        .await?;
                    let failure = workspace_creation_error(&outcome);
                    // A resume only reads the retained checkout. Its failed
                    // readback refuses this attempt before any write or setup.
                    if reuse && let Some(error) = failure {
                        return Err(error);
                    }

                    let change = self
                        .inner
                        .store
                        .settle_workspace_creation(command_id, current.target_generation, outcome)
                        .await?;
                    self.publish(&change.events);
                    if let Some(error) = failure {
                        return Err(error);
                    }
                    // Creation already confirmed Git identity after checking the
                    // new checkout. Reuse that proof only for this exact Ready
                    // record, while this preparation still owns the operation.
                    if created_here && change.value.phase == WorkspacePhase::Ready {
                        verified_ready = Some(change.value);
                    }
                }
                WorkspacePhase::SetupReady => {
                    // Every persisted successful predecessor is identity-checked without
                    // requiring a pristine worktree or resetting the next setup index.
                    if !matches!(
                        git.inspect_retained(&current).await,
                        WorkspaceCreationOutcome::Verified { .. }
                    ) {
                        return Err(problem(
                            ErrorCode::Unknown,
                            "workspace identity changed before setup",
                        ));
                    }
                    let gate = slot.gate.clone().lock_owned().await;
                    self.require_current(&current, WorkspacePhase::SetupReady)
                        .await?;
                    self.check_managed_worktree_acl(&current).await?;
                    let entry = current
                        .frozen_setup
                        .get(current.setup_index)
                        .ok_or_else(|| {
                            problem(
                                ErrorCode::SourceIntegrity,
                                "workspace setup index is invalid",
                            )
                        })?;
                    {
                        let change = self
                            .inner
                            .store
                            .begin_workspace_setup(
                                command_id,
                                current.target_generation,
                                current.setup_index,
                            )
                            .await?;
                        self.publish(&change.events);
                        if change.value.phase != WorkspacePhase::SetupRunning {
                            return Err(problem(
                                ErrorCode::Failed,
                                "frozen setup source is no longer ready; setup was not started",
                            ));
                        }
                    }
                    // No Store lock is held while reading/verifying frozen files.
                    let binding = eliot_plugin::peer::journal::Binding {
                        scope: eliot_core::ExecutionScope::AgentGeneration {
                            agent_id: current.agent.clone(),
                            generation: current.target_generation,
                        },
                        start_op_id: command_id.to_owned(),
                        start_rev: None,
                    };
                    let verified = crate::update_backup::prepare_runtime_temp(
                        &self.inner.data_root,
                        &binding,
                        &self.inner.store,
                    )
                    .await
                    .and_then(|temp| {
                        build_setup_environment(
                            &agent.profile_snapshot,
                            &current.agent,
                            current.target_generation,
                            stand_store_root,
                            temp.as_deref(),
                        )
                    })
                    .and_then(|environment| {
                        setup::verify_command(
                            entry,
                            Path::new(&current.worktree_path),
                            &environment,
                        )
                    });
                    let command = match verified {
                        Ok(command) => command,
                        Err(_) => {
                            let change = self
                                .inner
                                .store
                                .settle_workspace_setup(
                                    command_id,
                                    current.target_generation,
                                    current.setup_index,
                                    WorkspaceSetupOutcome::NotStarted {
                                        code: "setup_verification_failed".to_owned(),
                                        message: "frozen setup verification failed before spawn"
                                            .to_owned(),
                                    },
                                )
                                .await?;
                            self.publish(&change.events);
                            return Err(problem(
                                ErrorCode::Failed,
                                "frozen setup command was not started",
                            ));
                        }
                    };
                    let result = self
                        .run_owned(
                            &slot,
                            command,
                            Instant::now() + Duration::from_millis(entry.timeout_ms),
                            gate,
                            WorkspaceProcessContext::new(
                                &current,
                                command_id,
                                "setup",
                                Some(current.setup_index),
                            ),
                            WorkspaceRun::Ordinary,
                        )
                        .await;
                    let _gate = slot.gate.clone().lock_owned().await;
                    let (_, fresh) = self.start(command_id).await?.ok_or_else(|| {
                        problem(ErrorCode::NotFound, "workspace preparation disappeared")
                    })?;
                    require_same(&current, &fresh)?;
                    if fresh.marker().cancel_requested == Some(true) {
                        return Err(problem(
                            ErrorCode::BadState,
                            "workspace cancellation is pending",
                        ));
                    }
                    let outcome = match result.state {
                        RunState::Exited(0) if result.quiescent => WorkspaceSetupOutcome::Succeeded,
                        RunState::Exited(exit_code) if result.quiescent => {
                            WorkspaceSetupOutcome::Failed { exit_code }
                        }
                        _ => WorkspaceSetupOutcome::Unknown {
                            code: result.code.to_owned(),
                            message: "setup completion or child quiescence is unknown".to_owned(),
                        },
                    };

                    let change = self
                        .inner
                        .store
                        .settle_workspace_setup(
                            command_id,
                            current.target_generation,
                            current.setup_index,
                            outcome,
                        )
                        .await?;
                    self.publish(&change.events);
                    if matches!(
                        change.value.phase,
                        WorkspacePhase::Unknown | WorkspacePhase::Failed
                    ) {
                        return Err(problem(
                            if change.value.phase == WorkspacePhase::Unknown {
                                ErrorCode::Unknown
                            } else {
                                ErrorCode::Failed
                            },
                            "workspace setup did not establish readiness",
                        ));
                    }
                }
                _ => {
                    return Err(problem(
                        ErrorCode::Unknown,
                        "workspace phase does not authorize preparation replay",
                    ));
                }
            }
        }
    }

    pub(crate) async fn remove(&self, command: &CoreCommand) -> Result<Value> {
        let agent = command
            .target
            .as_deref()
            .ok_or_else(|| problem(ErrorCode::Invalid, "workspace removal has no Agent"))?;
        let preparation = self
            .inner
            .store
            .read(|snapshot| snapshot.get_workspace(agent))?
            .ok_or_else(|| problem(ErrorCode::NotFound, "managed workspace was not found"))?;
        let result = self.remove_workspace(command, &preparation).await;
        self.retire_slots(agent).await;
        result
    }

    /// Unknown Task custody permits readback after mutator exit, never another
    /// create. Only a revoked start can settle an absent checkout as removed.
    async fn prepare_checkout(
        &self,
        git: &WorkspaceGit,
        current: &WorkspacePreparation,
        owner: CheckoutOwner<'_>,
    ) -> Result<Option<(WorkspaceCreationOutcome, bool)>> {
        let (outcome, created) = match (current.phase, owner) {
            (WorkspacePhase::Ready, _) => {
                return Ok(Some((self.verify_ready_start(git, current).await?, false)));
            }
            (WorkspacePhase::Creating, _) => {
                let Some(result) = self.create_workspace(git, current, owner).await? else {
                    return Ok(None);
                };
                result
            }
            (WorkspacePhase::Unknown, CheckoutOwner::Attempt(_, prior)) => {
                let readback = git.inspect(current).await;
                if prior.is_none() || !matches!(readback, WorkspaceCreationOutcome::Verified { .. })
                {
                    return Err(problem(
                        ErrorCode::ProcessCustodyUnproven,
                        "Task Workspace needs verified creation and mutator custody",
                    ));
                }
                (readback, false)
            }
            _ => {
                return Err(problem(
                    ErrorCode::ProcessCustodyUnproven,
                    "Workspace needs reconciliation",
                ));
            }
        };
        if let CheckoutOwner::Attempt(scope, _) = owner {
            let (_, identity) = verified_checkout(&outcome)?;
            self.inner
                .store
                .confirm_task_workspace(scope, identity)
                .await?;
        }
        Ok(Some((outcome, created)))
    }

    /// A single create/readback boundary. Agent commands reserve the repository
    /// lane and can roll back an unverified checkout. Task starts instead keep
    /// the exact mutator in durable custody for stop/restart reconciliation.
    async fn create_workspace(
        &self,
        git: &WorkspaceGit,
        current: &WorkspacePreparation,
        owner: CheckoutOwner<'_>,
    ) -> Result<Option<(WorkspaceCreationOutcome, bool)>> {
        let command_id = &current.start_command_id;
        if let CheckoutOwner::Attempt(scope, prior) = owner {
            match git.inspect(current).await {
                WorkspaceCreationOutcome::Failed { code, .. } if code == "not_created" => {
                    if let Some(identity) = prior {
                        self.inner
                            .store
                            .clear_task_workspace_process(scope, identity)
                            .await?;
                    }
                }
                outcome => return Ok(Some((outcome, false))),
            }
        }
        // Command construction has no Git write. Register the stand worktree
        // before either owner can dispatch the mutator.
        let command = match git.prepare_create(current).await.and_then(|command| {
            crate::stand_cleanup::record_stand_worktree(&self.inner.data_root, current)?;
            Ok(command)
        }) {
            Ok(command) => command,
            Err(error) => {
                let CheckoutOwner::Agent(slot) = owner else {
                    return Err(error);
                };
                let outcome = if !self.git_write_never_dispatched(slot, current).await? {
                    git.inspect(current).await
                } else if error.code == ErrorCode::AlreadyExists {
                    target_exists_refusal(&error)
                } else {
                    WorkspaceCreationOutcome::Failed {
                        code: error.code.as_str().to_owned(),
                        message: *error.message,
                        failure_where: Some("store.dispatch.workspace_gate".to_owned()),
                        origin: Some(eliot_core::FailureOrigin::Swarm),
                        origin_evidence: Some("Git creation did not dispatch".to_owned()),
                    }
                };
                return Ok(Some((outcome, false)));
            }
        };
        let (slot, result) = match owner {
            CheckoutOwner::Agent(slot) => {
                let gate = slot.gate.clone().lock_owned().await;
                self.require_current(current, WorkspacePhase::Creating)
                    .await?;
                let mut progress = self.inner.progress.subscribe();
                let observed_progress = *progress.borrow_and_update();
                let reservation = self
                    .inner
                    .store
                    .begin_workspace_git_effect(command_id, current, None)
                    .await?;
                match reservation {
                    WorkspaceGitReservation::Reserved => {
                        let result = self
                            .run_owned(
                                slot,
                                command,
                                Instant::now() + GIT_TIME,
                                gate,
                                WorkspaceProcessContext::new(
                                    current,
                                    command_id,
                                    "workspace_create",
                                    None,
                                ),
                                WorkspaceRun::Ordinary,
                            )
                            .await;
                        (Some(slot), result)
                    }
                    WorkspaceGitReservation::Deferred => {
                        drop(gate);
                        wait_for_git_write_progress(&mut progress, observed_progress).await;
                        return Ok(None);
                    }
                    WorkspaceGitReservation::OverlappingAgent => {
                        return Ok(Some((
                            creation_unknown("workspace_git_reservation_mismatch"),
                            false,
                        )));
                    }
                    WorkspaceGitReservation::MayHaveBegun => {
                        drop(gate);
                        let outcome = if workspace_git_effect_quiescent(slot) {
                            git.inspect(current).await
                        } else {
                            creation_unknown("workspace_git_custody_unknown")
                        };
                        return Ok(Some((outcome, false)));
                    }
                }
            }
            CheckoutOwner::Attempt(scope, _) => {
                self.run_attempt_mutator(
                    scope,
                    #[cfg(windows)]
                    command_id,
                    command,
                )
                .await?;
                (
                    None,
                    RunResult {
                        state: RunState::Exited(0),
                        quiescent: true,
                        code: "workspace_create",
                    },
                )
            }
        };
        let outcome = self
            .finish_workspace_create(git, slot, current, result)
            .await?;
        let created = matches!(outcome, WorkspaceCreationOutcome::Verified { .. });
        Ok(Some((outcome, created)))
    }

    async fn finish_workspace_create(
        &self,
        git: &WorkspaceGit,
        slot: Option<&Arc<Slot>>,
        preparation: &WorkspacePreparation,
        result: RunResult,
    ) -> Result<WorkspaceCreationOutcome> {
        if !result.quiescent {
            return Ok(creation_unknown(result.code));
        }
        #[cfg(windows)]
        let created_identity = matches!(result.state, RunState::Exited(0))
            .then(|| crate::workspace_git::worktree_directory_identity(preparation).ok())
            .flatten();
        let mut outcome = git.inspect(preparation).await;
        let mut verification_error = match &outcome {
            WorkspaceCreationOutcome::Unknown { message, .. } => Some(message.clone()),
            _ => None,
        };
        // Both owners protect the new directory before confirming it. Only
        // Agent commands own rollback. An Attempt retains custody on error.
        if matches!(outcome, WorkspaceCreationOutcome::Verified { .. })
            && let Err(error) = crate::platform::data_dir::protect_new_managed_dir(Path::new(
                &preparation.worktree_path,
            ))
        {
            if slot.is_none() {
                return Err(error);
            }
            verification_error = Some(format!(
                "the created worktree could not be secured: {}",
                error.message
            ));
        }
        #[cfg(windows)]
        if verification_error.is_none()
            && let WorkspaceCreationOutcome::Verified {
                worktree_identity, ..
            } = &mut outcome
        {
            *worktree_identity = created_identity.filter(|expected| {
                crate::workspace_git::worktree_directory_identity(preparation)
                    .is_ok_and(|current| &current == expected)
            });
        }
        // An Attempt with unknown Git readback stays reserved. Its journal
        // must settle before any rollback or other mutator is considered.
        let Some(slot) = slot else { return Ok(outcome) };
        if let Some(verification) = verification_error.as_deref() {
            let worktree = match git.prepare_created_worktree_rollback(preparation).await {
                Ok(command) => command,
                Err(error) => {
                    return Ok(creation_rollback_failed(
                        verification,
                        "worktree",
                        &error.message,
                    ));
                }
            };
            if let Some(command) = worktree
                && let Some(failure) = self
                    .run_creation_rollback(
                        slot,
                        preparation,
                        command,
                        verification,
                        "worktree",
                        None,
                    )
                    .await?
            {
                return Ok(failure);
            }
            let branch = match git.prepare_failed_checkout_rollback(preparation).await {
                Ok(command) => command,
                Err(error) => {
                    return Ok(creation_rollback_failed(
                        verification,
                        "branch",
                        &error.message,
                    ));
                }
            };
            if let Some(command) = branch
                && let Some(failure) = self
                    .run_creation_rollback(slot, preparation, command, verification, "branch", None)
                    .await?
            {
                return Ok(failure);
            }
            outcome = git.inspect(preparation).await;
            if !matches!(outcome, WorkspaceCreationOutcome::Failed { .. }) {
                let reason = match outcome {
                    WorkspaceCreationOutcome::Unknown { message, .. } => message,
                    _ => "the worktree or branch still exists".to_owned(),
                };
                return Ok(creation_rollback_failed(verification, "readback", &reason));
            }
        }
        if let WorkspaceCreationOutcome::Failed {
            code,
            message,
            origin_evidence,
            ..
        } = &mut outcome
        {
            match (result.state, verification_error) {
                (RunState::Exited(exit_code), _) if exit_code != 0 => {
                    *code = "workspace_checkout_failed".to_owned();
                    *message = format!(
                        "Git worktree checkout failed with exit code {exit_code}. The worktree and branch are absent."
                    );
                    *origin_evidence = Some(message.clone());
                }
                (_, Some(reason)) => {
                    *code = "workspace_verification_failed".to_owned();
                    *message = format!(
                        "Git worktree verification failed: {reason}. The worktree and branch are absent."
                    );
                }
                _ => {}
            }
        }
        Ok(outcome)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This rollback runner receives the prepared command for a failed worktree create."
    )]
    async fn run_creation_rollback(
        &self,
        slot: &Arc<Slot>,
        preparation: &WorkspacePreparation,
        command: Command,
        verification: &str,
        subject: &str,
        resolution: Option<&CommandResolveRequest>,
    ) -> Result<Option<WorkspaceCreationOutcome>> {
        let gate = slot.gate.clone().lock_owned().await;
        if let Some(request) = resolution {
            let store = self.inner.store.admission().await;
            check_binding(&store)?;
            if store
                .preflight_workspace_launch_resolution("owner", request, preparation, now_ms())?
                .is_some()
                || !workspace_git_effect_quiescent(slot)
            {
                return Err(problem(
                    ErrorCode::BadState,
                    "workspace resolution or custody changed before Git cleanup",
                ));
            }
        } else {
            self.require_current(preparation, preparation.phase).await?;
        }
        let result = self
            .run_owned(
                slot,
                command,
                Instant::now() + GIT_TIME,
                gate,
                WorkspaceProcessContext::new(
                    preparation,
                    &preparation.start_command_id,
                    "workspace_rollback",
                    None,
                ),
                WorkspaceRun::Ordinary,
            )
            .await;
        if !result.quiescent {
            return Ok(Some(creation_unknown(result.code)));
        }
        match result.state {
            RunState::Exited(0) => Ok(None),
            RunState::Exited(code) => Ok(Some(creation_rollback_failed(
                verification,
                subject,
                &format!("Git exited with code {code}"),
            ))),
            RunState::Interrupted => Ok(Some(creation_rollback_failed(
                verification,
                subject,
                result.code,
            ))),
        }
    }

    pub(crate) async fn removal_candidates(
        &self,
        git: &WorkspaceGit,
        preparation: &WorkspacePreparation,
        profile: &Value,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<RemovalPreflight> {
        let scratch = frozen_scratch(profile)?;
        let (tip, candidates) = git
            .removal_candidates(preparation, &scratch, expected_tip, deadline)
            .await?;
        let mut files = Vec::with_capacity(candidates.len());
        let mut seen = HashSet::new();
        for candidate in candidates {
            if Instant::now() >= deadline {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "scratch path verification deadline elapsed",
                ));
            }
            let file = self.checked_scratch_file(preparation, &scratch, &candidate)?;
            if !seen.insert(file.clone()) {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "duplicate scratch file identity",
                ));
            }
            files.push(file);
        }
        Ok(RemovalPreflight {
            tip,
            scratch,
            files,
        })
    }

    /// Remove only frozen-profile scratch directories from a terminal worktree.
    #[cfg(windows)]
    pub(crate) async fn reclaim_terminal_scratch(
        &self,
        preparation: &WorkspacePreparation,
        on_reclaim: impl Fn(),
    ) -> Result<Option<u64>> {
        use crate::platform::script_file::{CleanupTree, Directory};

        require_managed_cleanup_path(&self.inner.data_root, Path::new(&preparation.worktree_path))?;
        let slot = self.register_slot(preparation).await?;
        let _operation = slot.operation.lock().await;
        if !workspace_git_effect_quiescent(&slot) {
            return Ok(None);
        }
        let scope = eliot_core::ExecutionScope::AgentGeneration {
            agent_id: preparation.agent.clone(),
            generation: preparation.target_generation,
        };
        // Discovery grants no custody. Recheck both facts under the writer
        // when reserving each directory below.
        let candidate = preparation.clone();
        let Some((profile, binding)) =
            crate::common::read_snapshot(&self.inner.projection_readers, move |store| {
                let Some(profile) = Self::scratch_reclaim_profile(store, &candidate)? else {
                    return Ok(None);
                };
                Ok(store
                    .worktree_scratch_binding(&candidate)?
                    .map(|binding| (profile, binding)))
            })
            .await?
        else {
            return Ok(None);
        };
        let scratch = frozen_scratch(&profile)?;
        if scratch.is_empty() {
            return Ok(Some(0));
        }
        let git = WorkspaceGit::new()?;
        let scan = git
            .scratch_reclaim_scan(preparation, &scratch, &binding, Instant::now() + GIT_TIME)
            .await?;
        let mut reclaimed = 0_u64;
        let mut first_error = None;
        let policy = SecretPolicy::new(
            self.inner
                .secrets
                .lock_recover()
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
        );
        // Each removal needs the same checkout reservation and exclusive Git
        // locks. Independent worktrees run concurrently in the sweep.
        for directory in &scan.directories {
            if self.inner.startup_closed.load(Ordering::SeqCst) {
                return Ok(None);
            }
            let path = policy.redact_bounded(&directory.to_string_lossy(), 4096);
            let directory = directory.clone();
            let deadline = Instant::now() + GIT_TIME;
            git.confirm_scratch_reclaim(preparation, &scan, deadline)
                .await?;
            let reservation = {
                let _gate = slot.gate.clone().lock_owned().await;
                let _startup = self.inner.startup_gate.lock().await;
                if self.inner.startup_closed.load(Ordering::SeqCst) {
                    return Ok(None);
                }
                let store = self.inner.store.admission().await;
                if Self::scratch_reclaim_profile(&store, preparation)?.as_ref() != Some(&profile) {
                    return Ok(None);
                }
                let Some(reservation) = store.reserve_worktree_scratch(preparation, &binding)?
                else {
                    return Ok(None);
                };
                reservation
            };
            let tree = tokio::task::spawn_blocking(move || {
                let identity = Directory::open(&directory)?.identity()?;
                let parent = directory.parent().ok_or_else(|| {
                    problem(ErrorCode::NotAllowed, "scratch directory has no parent")
                })?;
                let parent = Arc::new(Directory::open(parent)?);
                let tree = CleanupTree::open(parent, &directory, deadline.into_std(), true)?;
                if tree.identity != identity || tree.contains_daemon_lock {
                    return Err(problem(
                        ErrorCode::IdentityChanged,
                        "scratch directory changed or contains daemon custody",
                    ));
                }
                Ok(tree)
            })
            .await
            .map_err(|_| problem(ErrorCode::Unavailable, "scratch scan worker did not settle"))?;
            let tree = match tree {
                Ok(tree) => tree,
                Err(error) => {
                    first_error.get_or_insert(error);
                    continue;
                }
            };
            let git = Arc::clone(&scan.git);
            let binding = binding.clone();
            let removed = tokio::task::spawn_blocking(move || {
                let _reservation = reservation;
                let _git_locks = git.lock_for_removal()?;
                git.require_scratch_binding(&binding)?;
                tree.remove(|| Instant::now() >= deadline)
            })
            .await
            .map_err(|_| {
                problem(
                    ErrorCode::Unavailable,
                    "scratch cleanup worker did not settle",
                )
            })?;
            match removed {
                Ok(bytes) => {
                    if bytes > 0 {
                        on_reclaim();
                    }
                    let item = eliot_core::api::CleanupWorktreeCache {
                        owner: scope.clone(),
                        worktree: policy.redact_bounded(&preparation.worktree_path, 4096),
                        path,
                        bytes: Some(bytes),
                    };

                    let event = self
                        .inner
                        .store
                        .record_automatic_cache_cleanup(&[item])
                        .await?;
                    self.publish(&[event]);
                    reclaimed = reclaimed.saturating_add(bytes);
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(Some(reclaimed)), Err)
    }

    #[cfg(not(windows))]
    pub(crate) async fn reclaim_terminal_scratch(
        &self,
        _preparation: &WorkspacePreparation,
        _on_reclaim: impl Fn(),
    ) -> Result<Option<u64>> {
        Ok(None)
    }

    #[cfg(windows)]
    fn scratch_reclaim_profile(
        store: &impl crate::rpc_latency::StoreChecks,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<Value>> {
        if store.has_open_git_sources_within(&preparation.worktree_path)? {
            return Ok(None);
        }
        let agent = store
            .get_agent(&preparation.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace owner disappeared"))?;
        Ok(Some(agent.profile_snapshot))
    }

    async fn remove_workspace(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
    ) -> Result<Value> {
        let slot = self.register_slot(preparation).await?;
        let _operation = slot.operation.lock().await;
        {
            let _gate = slot.gate.clone().lock_owned().await;
            slot.begin_removal(&command.id, preparation);
        }
        let outcome = match WorkspaceGit::new() {
            Ok(git) => {
                self.remove_prepared(command, preparation, &slot, &git)
                    .await
            }
            Err(error) => removal_preflight_error(&error, "git_probe"),
        };
        let _gate = slot.gate.clone().lock_owned().await;
        let outcome = if matches!(&outcome, WorkspaceRemovalOutcome::Failed { .. })
            && (slot.removal_may_have_begun(&command.id, preparation)
                || self
                    .require_failed_removal(preparation, command)
                    .await
                    .is_err())
        {
            removal_unknown("workspace_removal_marker_changed")
        } else {
            outcome
        };
        // Bound and redact all removal text, including a Git drain error, before
        // it reaches the retained command, events or Owner inbox.
        let outcome = self.redact_removal(outcome);
        let mut store = self.inner.store.admission().await;
        let change = store.settle_workspace_removal(
            &command.id,
            preparation.target_generation,
            outcome,
            now_ms(),
        )?;
        self.publish(&change.events);
        let command = store
            .get_command(&command.id)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "removal command disappeared"))?;
        Ok(json!({"command_id": command.id, "state": command.state, "outcome": command.outcome}))
    }

    async fn remove_prepared(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
        slot: &Arc<Slot>,
        git: &WorkspaceGit,
    ) -> WorkspaceRemovalOutcome {
        let deadline = Instant::now() + GIT_TIME;
        if slot.removal_may_have_begun(&command.id, preparation) {
            return removal_unknown("workspace_removal_may_have_begun");
        }
        let path = Path::new(&preparation.worktree_path);
        let observe_missing =
            command.args.get("observe_missing").and_then(Value::as_bool) == Some(true);
        if observe_missing && let Err(error) = observe_worktree_absence(path) {
            return removal_preflight_error(&error, "worktree_parent");
        }
        if let Err(error) = require_managed_cleanup_path(&self.inner.data_root, path) {
            return removal_preflight_error(&error, "path_custody");
        }
        if observe_missing {
            let custody = self
                .inner
                .store
                .readers()
                .snapshot()
                .map(|store| store.workspace_removal_owner(&preparation.agent));
            match custody {
                Ok(Ok(_)) => {}
                Ok(Err(error))
                    if error.code == ErrorCode::CustodyUnproven
                        || error.code == ErrorCode::NativeSessionKept =>
                {
                    return removal_preflight_error(&error, "writer_custody");
                }
                Ok(Err(_)) | Err(_) => {
                    return removal_unknown("workspace_writer_custody_unknown");
                }
            }
        }
        if let Err(error) = self
            .wait_git_sources_closed(preparation, command, slot, deadline)
            .await
        {
            return WorkspaceRemovalOutcome::Unknown {
                code: if error.code == ErrorCode::CustodyUnproven {
                    "workspace_git_custody_unknown"
                } else {
                    "workspace_git_drain_unknown"
                }
                .to_owned(),
                message: *error.message,
            };
        }
        if observe_missing
            && let Ok(Some(parent)) = observe_worktree_absence(path)
            && matches!(frozen_worktree_repository_absent(preparation), Ok(true))
        {
            if let Err(error) = confirm_worktree_absence(path, &parent) {
                return removal_preflight_error(&error, "missing_path");
            }
            // Both the checkout and its frozen repository are provably
            // absent, and this readback dispatches no Git write: there is
            // nothing left to remove, so the row settles to its final phase
            // with the absence evidence kept, like a Task row. The branch
            // was never read, so branch_absent_before_remove stays false:
            // the closure proves the owning repository is gone, not that
            // the branch was verified absent. branch_retained stays false
            // so the unchecked branch is never presented as merged.
            return WorkspaceRemovalOutcome::Removed {
                repo_common_dir: preparation.repo_common_dir.clone(),
                worktree_path: preparation.worktree_path.clone(),
                branch: preparation.requested_branch.clone(),
                branch_retained: false,
                directory_absent_before_remove: true,
                branch_absent_before_remove: false,
            };
        }
        let expected_tip = command.args.get("expected_tip").and_then(Value::as_str);
        let mut outcome = match git
            .prepare_missing_remove(preparation, expected_tip, deadline)
            .await
        {
            Ok(None) if observe_missing => {
                return removal_refused(
                    ErrorCode::WorktreePresent.as_str(),
                    "the managed worktree directory exists at reconciliation",
                    "missing_path",
                );
            }
            Ok(None) => {
                return self
                    .remove_present(command, preparation, slot, git, deadline)
                    .await;
            }
            Ok(Some(MissingWorktreeRemoval { parent, branch_tip })) => {
                let admin = match self.worktree_artifact(preparation).and_then(|artifact| {
                    AbsentWorktreeAdmin::observe(preparation, artifact.as_ref())
                }) {
                    Ok(admin) => admin,
                    Err(error) => return removal_preflight_error(&error, "missing_path"),
                };
                let branch = branch_tip
                    .as_deref()
                    .map_or(RemovalBranch::Absent, RemovalBranch::At);
                let outcome = git.inspect_removal(preparation, branch).await;
                if let Err(error) = crate::workspace_git::confirm_worktree_absence(path, &parent)
                    .and_then(|()| admin.confirm())
                {
                    return removal_preflight_error(&error, "missing_path");
                }
                outcome
            }
            Err(error) => return removal_preflight_error(&error, "missing_path"),
        };
        if let WorkspaceRemovalOutcome::Removed {
            directory_absent_before_remove,
            ..
        } = &mut outcome
        {
            *directory_absent_before_remove = true;
        }
        outcome
    }

    async fn remove_present(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
        slot: &Arc<Slot>,
        git: &WorkspaceGit,
        deadline: Instant,
    ) -> WorkspaceRemovalOutcome {
        let path = Path::new(&preparation.worktree_path);
        let parent = path
            .parent()
            .ok_or_else(|| problem(ErrorCode::Invalid, "managed worktree has no parent"))
            .and_then(crate::platform::script_file::Directory::open);
        let _parent = match parent {
            Ok(parent) => parent,
            Err(error) => return removal_preflight_error(&error, "path_custody"),
        };
        if let Err(error) = require_managed_cleanup_path(&self.inner.data_root, path) {
            return removal_preflight_error(&error, "path_custody");
        }
        if let Err(error) = reject_links(path) {
            return removal_preflight_error(&error, "path");
        }
        if let Err(error) = require_worktree_removal_support() {
            return removal_preflight_error(&error, "custody");
        }
        if !workspace_git_effect_quiescent(slot) {
            return removal_unknown("workspace_git_custody_unknown");
        }
        if let Err(error) = require_present_worktree_identity(preparation) {
            return removal_preflight_error(&error, "creation_identity");
        }
        let profile = {
            let _gate = slot.gate.clone().lock_owned().await;
            if self.inner.startup_closed.load(Ordering::SeqCst) {
                return removal_refused(
                    "daemon_stopping",
                    "daemon shutdown closed the worktree write gate",
                    "preflight",
                );
            }
            let Ok(owner) = self.require_removing(preparation, command).await else {
                return removal_unknown("workspace_removal_marker_changed");
            };
            if command.args.get("refused_launch_command").is_some() {
                json!({"scratch": []})
            } else {
                owner.profile_snapshot
            }
        };
        let expected_tip = command.args.get("expected_tip").and_then(Value::as_str);
        let verified_tip = if let Some(tip) = cleanup_plan_tip(command) {
            tip.to_owned()
        } else {
            let preflight = match timeout_at(
                deadline,
                self.removal_candidates(git, preparation, &profile, expected_tip, deadline),
            )
            .await
            {
                Ok(Ok(candidates)) => candidates,
                Ok(Err(error)) => return removal_preflight_error(&error, "cleanliness"),
                Err(_) => return removal_unknown("workspace_scratch_deadline"),
            };
            if command.principal.starts_with("agent:")
                && !preflight.files.is_empty()
                && let Err(error) = git
                    .require_automatic_removal_merge(preparation, &preflight.tip, deadline)
                    .await
            {
                return removal_preflight_error(&error, "merge_proof");
            }
            if let Err(outcome) = self
                .remove_scratch_files(
                    command,
                    preparation,
                    slot,
                    &preflight.scratch,
                    preflight.files,
                    deadline,
                )
                .await
            {
                return outcome;
            }
            preflight.tip
        };
        self.run_removal_mutator(command, preparation, slot, git, &verified_tip, deadline)
            .await
    }

    async fn run_removal_mutator(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
        slot: &Arc<Slot>,
        git: &WorkspaceGit,
        expected_tip: &str,
        deadline: Instant,
    ) -> WorkspaceRemovalOutcome {
        let mut gate = slot.gate.clone().lock_owned().await;
        if self.require_removing(preparation, command).await.is_err() {
            return removal_unknown("workspace_removal_marker_changed");
        }
        if Instant::now() >= deadline {
            return removal_unknown("workspace_remove_deadline");
        }
        let manager_removing_present = command.principal.starts_with("agent:")
            && command.args.get("observe_missing").and_then(Value::as_bool) != Some(true);
        let cleanup_mode = command.args["cleanup_mode"].as_str();
        let early_reclaim = cleanup_mode == Some("automatic_early");
        let automatic = matches!(cleanup_mode, Some("automatic" | "automatic_early"));
        if early_reclaim {
            if let Err(error) = crate::git_actions::containment::require_early_reclaim_merge(
                git,
                &self.inner.data_root,
                preparation,
                expected_tip,
                deadline,
            )
            .await
            {
                return removal_preflight_error(&error, "merge_proof");
            }
        } else if manager_removing_present
            && cleanup_plan_tip(command).is_none()
            && let Err(error) = git
                .require_automatic_removal_merge(preparation, expected_tip, deadline)
                .await
        {
            return removal_preflight_error(&error, "merge_proof");
        }
        if automatic {
            match crate::config::load_automation_config(&self.inner.data_root) {
                Ok(config) if config.auto_cleanup_policy() == AutomaticCleanupPolicy::Enabled => {}
                Ok(_) => {
                    return removal_refused(
                        "owner_hold",
                        "the Owner paused automatic cleanup",
                        "owner_read",
                    );
                }
                Err(error) => return removal_preflight_error(&error, "owner_read"),
            }
        }
        let (mutator, launch_tip) = if cleanup_plan_tip(command).is_some() {
            let prepared = match git
                .prepare_terminal_cleanup(preparation, expected_tip, deadline)
                .await
            {
                Ok(prepared) => prepared,
                Err(error) => return removal_preflight_error(&error, "content_proof"),
            };
            #[cfg(windows)]
            if let Some(caches) = prepared.caches {
                if let Err(error) = require_present_worktree_identity(preparation) {
                    return removal_preflight_error(&error, "creation_identity");
                }
                if let Err(error) = Self::remove_terminal_tagged_caches(caches, deadline).await {
                    return removal_preflight_error(&error, "tagged_caches");
                }
            }
            (Some(prepared.command), prepared.launch_tip)
        } else {
            (None, expected_tip.to_owned())
        };
        // Dispatch already reserves the repository. Only starting native
        // removal needs the crash marker. Ref transactions are additive and
        // can be repeated after a restart without changing the checkout.
        if early_reclaim {
            match git
                .early_reclaim_archive_matches(preparation, &launch_tip, deadline)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    let reference = format!("refs/eliot/archive/{}", preparation.requested_branch);
                    if let Err(error) = self
                        .inner
                        .store
                        .record_retirement_refs(
                            preparation,
                            &command.id,
                            [(reference, launch_tip.clone())].to_vec(),
                        )
                        .await
                    {
                        return removal_preflight_error(&error, "archive_ref");
                    }
                    let archive = match git
                        .prepare_early_reclaim_archive(preparation, &launch_tip, deadline)
                        .await
                    {
                        Ok(archive) => archive,
                        Err(error) => return removal_preflight_error(&error, "archive_ref"),
                    };
                    let result = self
                        .run_owned(
                            slot,
                            archive,
                            deadline,
                            gate,
                            WorkspaceProcessContext::new(
                                preparation,
                                &command.id,
                                "workspace_archive",
                                None,
                            ),
                            WorkspaceRun::Ordinary,
                        )
                        .await;
                    if !result.quiescent {
                        return removal_unknown(result.code);
                    }
                    gate = slot.gate.clone().lock_owned().await;
                    if self.require_removing(preparation, command).await.is_err() {
                        return removal_unknown("workspace_removal_marker_changed");
                    }
                    match git
                        .early_reclaim_archive_matches(preparation, &launch_tip, deadline)
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => {
                            return removal_refused(
                                "archive_ref_unwritten",
                                "the worktree archive ref was not written",
                                "archive_ref",
                            );
                        }
                        Err(error) => return removal_preflight_error(&error, "archive_ref"),
                    }
                }
                Err(error) => return removal_preflight_error(&error, "archive_ref"),
            }
        }
        // Drop retirement evidence before starting the separate removal process.
        {
            let WorktreeRetirement {
                command: retire,
                input,
                commits,
                new_refs,
            } = match git
                .prepare_retirement(preparation, expected_tip, deadline)
                .await
            {
                Ok(retirement) => retirement,
                Err(error) => return removal_preflight_error(&error, "retirement_refs"),
            };
            if let Err(error) = self
                .inner
                .store
                .record_retirement_refs(preparation, &command.id, new_refs)
                .await
            {
                return removal_preflight_error(&error, "retirement_refs");
            }
            let result = self
                .run_owned(
                    slot,
                    retire,
                    deadline,
                    gate,
                    WorkspaceProcessContext::new(
                        preparation,
                        &command.id,
                        "workspace_archive",
                        None,
                    ),
                    WorkspaceRun::Retirement(&input),
                )
                .await;
            if !result.quiescent {
                return removal_unknown(result.code);
            }
            if !matches!(result.state, RunState::Exited(0)) {
                return removal_refused(
                    "archive_ref_unwritten",
                    "Git did not confirm the worktree retirement refs",
                    "retirement_refs",
                );
            }
            gate = slot.gate.clone().lock_owned().await;
            if self.require_removing(preparation, command).await.is_err() {
                return removal_unknown("workspace_removal_marker_changed");
            }
            if cleanup_plan_tip(command).is_some()
                && let Err(error) = git
                    .confirm_reserved_terminal_cleanup(
                        preparation,
                        expected_tip,
                        &launch_tip,
                        deadline,
                    )
                    .await
            {
                return removal_preflight_error(&error, "reserved_content_proof");
            }
            if let Err(error) = git
                .confirm_retired_history(preparation, expected_tip, &commits, deadline)
                .await
            {
                return removal_preflight_error(&error, "retirement_refs");
            }
        }
        let mutator = if let Some(mutator) = mutator {
            mutator
        } else {
            // Recheck tracked, untracked and ignored contents under the
            // existing fence, after the additive retirement ref writes.
            match timeout_at(
                deadline,
                git.prepare_remove(preparation, &launch_tip, deadline),
            )
            .await
            {
                Ok(Ok(mutator)) => mutator,
                Ok(Err(_)) if slot.removal_may_have_begun(&command.id, preparation) => {
                    return removal_unknown("workspace_removal_may_have_begun");
                }
                Ok(Err(error)) => return removal_preflight_error(&error, "git_prepare"),
                Err(_) => return removal_unknown("workspace_remove_deadline"),
            }
        };
        let result = self
            .run_owned(
                slot,
                mutator,
                deadline,
                gate,
                WorkspaceProcessContext::new(preparation, &command.id, "workspace_remove", None),
                WorkspaceRun::Removal {
                    preparation,
                    launch_tip: &launch_tip,
                },
            )
            .await;
        if result.code == "workspace_process_not_started" {
            return slot.refuse_removal(
                &command.id,
                preparation,
                "workspace_process_not_started",
                "the owned Git worktree removal process did not start",
                "git_spawn",
            );
        }
        if result.code == "workspace_remove_repository_busy" {
            return removal_refused(
                "repository_busy",
                "another Git operation holds the repository write fence",
                "git_reservation",
            );
        }
        if result.code == "workspace_remove_overlapping_agent" {
            return slot.refuse_removal(
                &command.id,
                preparation,
                "overlapping_agent",
                "an Agent with an overlapping Workspace may still write there",
                "git_reservation",
            );
        }
        let creation_error = match result.code {
            "workspace_remove_creation_identity_changed" => Some((
                ErrorCode::IdentityChanged,
                "directory is not the originally created worktree",
            )),
            "workspace_remove_creation_identity_unconfirmed" => Some((
                ErrorCode::Unavailable,
                "the original worktree directory could not be verified before native removal",
            )),
            _ => None,
        };
        if let Some((code, message)) = creation_error {
            return slot.refuse_removal(
                &command.id,
                preparation,
                code.as_str(),
                message,
                "creation_identity",
            );
        }
        if result.code == "workspace_removal_marker_changed" {
            return removal_unknown(result.code);
        }
        if !result.quiescent {
            return removal_unknown(result.code);
        }
        // A nonzero Git exit never proves no destructive effect. Only exact
        // absence and retained-branch readback can establish successful removal.
        timeout_at(
            deadline,
            git.inspect_removal(preparation, RemovalBranch::At(&launch_tip)),
        )
        .await
        .unwrap_or_else(|_| removal_unknown("workspace_removal_unconfirmed"))
    }

    async fn remove_scratch_files(
        &self,
        command: &CoreCommand,
        preparation: &WorkspacePreparation,
        slot: &Arc<Slot>,
        scratch: &[String],
        files: Vec<PathBuf>,
        deadline: Instant,
    ) -> std::result::Result<(), WorkspaceRemovalOutcome> {
        for file in files {
            let _gate = slot.gate.clone().lock_owned().await;
            let _startup = self.inner.startup_gate.lock().await;
            if self.inner.startup_closed.load(Ordering::SeqCst) {
                return Err(slot.refuse_removal(
                    &command.id,
                    preparation,
                    "daemon_stopping",
                    "daemon shutdown closed the worktree write gate",
                    "scratch",
                ));
            }
            if self.require_removing(preparation, command).await.is_err() {
                return Err(removal_unknown("workspace_removal_marker_changed"));
            }
            if Instant::now() >= deadline {
                return Err(removal_unknown("workspace_scratch_deadline"));
            }
            // Recheck the root and the declared scratch path under the cleanup gate.
            require_present_worktree_identity(preparation)
                .map_err(|_| removal_unknown("workspace_scratch_path_changed"))?;
            let file = self
                .checked_scratch_file(preparation, scratch, &file)
                .map_err(|_| removal_unknown("workspace_scratch_path_changed"))?;
            slot.note_removal_effect(&command.id);
            fs::remove_file(&file)
                .map_err(|_| removal_unknown("workspace_scratch_delete_unknown"))?;
            if Instant::now() >= deadline {
                return Err(removal_unknown("workspace_scratch_deadline"));
            }
        }
        Ok(())
    }

    /// Only nonignored caches need a separate removal before Git's ordinary
    /// cleanliness check. Hold the slot gate and index protections used by cache GC.
    #[cfg(windows)]
    async fn remove_terminal_tagged_caches(
        caches: crate::workspace_git::TerminalCleanupCaches,
        deadline: Instant,
    ) -> Result<()> {
        use crate::platform::script_file::{CleanupTree, Directory};
        tokio::task::spawn_blocking(move || {
            let _locks = caches.git.lock_for_removal()?;
            for (directory, identity) in caches.directories {
                let (parent, path) = Directory::open(&directory)?.into_parent()?;
                let tree = CleanupTree::open_cache(Arc::new(parent), &path, deadline.into_std())?;
                if tree.identity != identity || tree.contains_daemon_lock {
                    return Err(problem(
                        ErrorCode::IdentityChanged,
                        "tagged cache changed or contains protected custody",
                    ));
                }
                tree.remove_cache(|| Instant::now() >= deadline)
                    .map_err(|(error, _)| *error)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            problem(
                ErrorCode::Unavailable,
                "tagged cache cleanup did not settle",
            )
        })?
    }

    /// Task cleanup deletes only the cache entries identified during its
    /// final content preflight. The later tree scan pins current entries and
    /// refuses a move-in before the first delete in that cache.
    #[cfg(windows)]
    async fn remove_task_tagged_caches(
        caches: crate::workspace_git::TaskCleanupCaches,
        deadline: Instant,
    ) -> Result<()> {
        use crate::platform::script_file::{CleanupTree, Directory};
        tokio::task::spawn_blocking(move || {
            let _locks = caches.git.lock_for_removal()?;
            for (directory, identity, snapshot) in caches.directories {
                let (parent, path) = Directory::open(&directory)?.into_parent()?;
                let tree =
                    CleanupTree::open_task_cache(Arc::new(parent), &path, deadline.into_std())?;
                tree.require_task_cache_snapshot(&identity, &snapshot)?;
                tree.remove_cache(|| Instant::now() >= deadline)
                    .map_err(|(error, _)| *error)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| problem(ErrorCode::Unavailable, "Task cache cleanup did not settle"))?
    }

    async fn wait_git_sources_closed(
        &self,
        preparation: &WorkspacePreparation,
        command: &CoreCommand,
        slot: &Arc<Slot>,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            let open = timeout_at(deadline, async {
                let _gate = slot.gate.clone().lock_owned().await;
                self.require_removing(preparation, command).await?;
                let store = self.inner.store.readers().snapshot()?;
                store.has_open_git_sources_within(&preparation.worktree_path)
            })
            .await
            .map_err(|_| problem(ErrorCode::Unknown, "Git source drain deadline elapsed"))??;
            if Instant::now() >= deadline {
                return Err(problem(
                    ErrorCode::Unknown,
                    "Git source drain deadline elapsed",
                ));
            }
            if !open {
                return Ok(());
            }
            // Source closure follows the monitor's final flush and Git child
            // quiescence. No Store lock or cancellation/spawn gate is held while waiting.
            sleep_until((Instant::now() + Duration::from_millis(100)).min(deadline)).await;
        }
    }

    /// Binding and marker checks for settling a Failed removal, without the
    /// writer-custody proof: the receipt itself records unsettled writers,
    /// which would otherwise turn every such Failed into Unknown.
    async fn require_failed_removal(
        &self,
        expected: &WorkspacePreparation,
        command: &CoreCommand,
    ) -> Result<Agent> {
        let store = self.inner.store.readers().snapshot()?;
        let current = store
            .get_workspace(&expected.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        let retained = store
            .get_command(&command.id)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "removal command disappeared"))?;
        let owner = store
            .get_agent(&expected.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace owner disappeared"))?;
        Self::check_removal_marker(expected, command, &current, &retained, &owner)?;
        Ok(owner)
    }

    async fn require_removing(
        &self,
        expected: &WorkspacePreparation,
        command: &CoreCommand,
    ) -> Result<Agent> {
        let store = self.inner.store.readers().snapshot()?;
        let current = store
            .get_workspace(&expected.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        let retained = store
            .get_command(&command.id)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "removal command disappeared"))?;
        let owner = store.workspace_removal_owner(&expected.agent)?;
        Self::check_removal_marker(expected, command, &current, &retained, &owner)?;
        Ok(owner)
    }

    /// Binding and outcome-marker checks shared by the custody-proving and
    /// the receipt-settling removal wrappers.
    fn check_removal_marker(
        expected: &WorkspacePreparation,
        command: &CoreCommand,
        current: &WorkspacePreparation,
        retained: &CoreCommand,
        owner: &Agent,
    ) -> Result<()> {
        let marker = current.marker();
        if *current != *expected
            || current.phase != WorkspacePhase::Removing
            || marker.removal_write_guard.is_some()
            || marker.cancel_requested == Some(true)
            || retained.verb != "worktree.remove"
            || retained.state != CommandState::Dispatched
            || retained.target.as_deref() != Some(expected.agent.as_str())
            || retained.generation != Some(owner.generation)
            || !owner.is_terminal()
            || owner.active_turn.is_some()
            || marker.removal_id() != Some(command.id.as_str())
        {
            return Err(problem(
                ErrorCode::Unknown,
                "workspace removal marker or authority changed",
            ));
        }
        Ok(())
    }

    fn checked_scratch_file(
        &self,
        preparation: &WorkspacePreparation,
        scratch: &[String],
        candidate: &Path,
    ) -> Result<PathBuf> {
        let managed = self.inner.data_root.join("worktrees");
        let managed =
            canonical_root(managed.to_str().ok_or_else(|| {
                problem(ErrorCode::Invalid, "managed workspace root is not UTF-8")
            })?)?;
        let workspace = canonical_root(&preparation.worktree_path)?;
        let source = canonical_root(&preparation.repo_path)?;
        if workspace == managed
            || !workspace.starts_with(&managed)
            || workspace == source
            || !candidate.is_absolute()
        {
            return Err(problem(
                ErrorCode::Invalid,
                "scratch file is outside its managed worktree",
            ));
        }
        reject_path_components(candidate)?;
        reject_links(candidate)?;
        let metadata = fs::symlink_metadata(candidate)
            .map_err(|_| problem(ErrorCode::Unknown, "scratch file cannot be inspected"))?;
        if !metadata.file_type().is_file() {
            return Err(problem(
                ErrorCode::Invalid,
                "scratch candidate is not a regular file",
            ));
        }
        let file = fs::canonicalize(candidate)
            .map_err(|_| problem(ErrorCode::Unknown, "scratch file cannot be resolved"))?;
        if !file.starts_with(&workspace) || file == workspace {
            return Err(problem(
                ErrorCode::Invalid,
                "scratch file escaped its worktree",
            ));
        }
        for directory in scratch {
            let path = workspace.join(directory);
            reject_links(&path)?;
            let Some(text) = path.to_str() else { continue };
            if let Ok(root) = canonical_root(text)
                && root != workspace
                && root.starts_with(&workspace)
                && file != root
                && file.starts_with(&root)
            {
                return Ok(file);
            }
        }
        Err(problem(
            ErrorCode::Invalid,
            "file is outside admitted scratch directories",
        ))
    }

    // Caller holds the spawn gate. The former daemon was the sole holder of
    // each anonymous Windows kill-on-close Job. Check every retained birth too;
    // on Linux the former daemon's death alone says nothing about its groups.
    async fn reconcile_previous_processes(
        &self,
        slot: &Slot,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
        if slot.active.lock_recover().is_some() || slot.last.lock_recover().is_some() {
            return Ok(workspace_git_effect_quiescent(slot));
        }
        let agent = &preparation.agent;
        let generation = preparation.target_generation;
        let owner = crate::monitor::workspace_owner(agent, generation);
        let mut after = None;
        let mut exits = Vec::new();
        loop {
            let page = self
                .inner
                .store
                .read(|store| store.list_processes(&owner, after.as_ref(), PAGE_SIZE))?;
            let Some(last) = page.last() else { break };
            after = Some(last.identity.clone());
            for mut record in page {
                if record.state == ProcessState::Exited {
                    continue;
                }
                if record.state != ProcessState::Unknown
                    || !matches!(
                        crate::platform::exact_process_alive(&record.identity),
                        Ok(false)
                    )
                {
                    return Ok(false);
                }
                #[cfg(target_os = "linux")]
                if record.role != "child"
                    && record.identity.host_boot_id == crate::platform::unix::host_boot_id()?
                    && !crate::platform::unix::recorded_process_group_empty(record.identity.pid)?
                {
                    return Ok(false);
                }
                record.state = ProcessState::Exited;
                exits.push(ProcessSample {
                    record,
                    cpu_time_ns: None,
                    rss_bytes: None,
                });
            }
        }
        if exits.is_empty() || !cfg!(any(windows, target_os = "linux")) {
            return Ok(cfg!(windows));
        }
        #[cfg(target_os = "linux")]
        if exits.iter().all(|sample| sample.record.role == "child") {
            return Ok(false);
        }
        require_managed_cleanup_path(&self.inner.data_root, Path::new(&preparation.worktree_path))?;
        // Leave the group leader until the last page if recovery is interrupted.
        #[cfg(target_os = "linux")]
        exits.sort_unstable_by_key(|sample| sample.record.role != "child");
        let mut store = self.inner.store.admission().await;
        if store.get_workspace(agent)?.as_ref() != Some(preparation) {
            return Ok(false);
        }
        for samples in exits.chunks(PAGE_SIZE) {
            self.publish(&store.observe_workspace_processes(
                agent,
                generation,
                &ProcessSnapshot {
                    samples: samples.to_vec(),
                    complete: false,
                },
                now_ms(),
            )?);
        }
        *slot.last.lock_recover() = Some(RunResult {
            state: RunState::Interrupted,
            quiescent: true,
            code: "workspace_restart_readback",
        });
        Ok(true)
    }

    pub(crate) async fn recheck_removal_custody(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<()> {
        let slot = self.register_slot(preparation).await?;
        let _gate = slot.gate.lock().await;
        // Store admission checks the remaining writers, including unknown rows.
        self.reconcile_previous_processes(&slot, preparation)
            .await?;
        Ok(())
    }

    pub(crate) async fn recover(&self) -> Result<Vec<String>> {
        let mut forward = Vec::new();
        let mut after = None;
        loop {
            let page = self.preparations(after.as_deref()).await?;
            if page.is_empty() {
                return Ok(forward);
            }
            after = page.last().map(|preparation| preparation.agent.clone());
            for preparation in page {
                let result = self.recover_workspace(&preparation).await;
                self.retire_slots(&preparation.agent).await;
                if let Some(id) = result? {
                    forward.push(id);
                }
            }
        }
    }

    async fn verify_ready_start(
        &self,
        git: &WorkspaceGit,
        preparation: &WorkspacePreparation,
    ) -> Result<WorkspaceCreationOutcome> {
        let marker = preparation.marker();
        let recorded_drift = (marker.reuse == Some(true))
            .then_some(marker.result)
            .filter(|result| {
                result["branch_drift"].is_object() || result["state"] == "verified_detached"
            });
        let readback = if recorded_drift.is_some() {
            self.inspect_resume_git(git, preparation).await
        } else {
            git.inspect_retained(preparation).await
        };
        if recorded_drift.is_none() {
            verified_checkout(&readback)?;
        } else if let Some(error) = workspace_creation_error(&readback) {
            return Err(error);
        }
        if let Some(recorded) = recorded_drift {
            let same = match &readback {
                WorkspaceCreationOutcome::Verified { branch, head, .. } => {
                    recorded["state"] == "verified"
                        && recorded["branch"].as_str() == Some(branch)
                        && recorded["head"].as_str() == Some(head)
                }
                WorkspaceCreationOutcome::VerifiedDetached { head, .. } => {
                    recorded["state"] == "verified_detached"
                        && recorded["head"].as_str() == Some(head)
                }
                _ => false,
            };
            if !same {
                return Err(problem(
                    ErrorCode::SourceIntegrity,
                    "workspace changed after resume verification",
                ));
            }
        }
        Ok(readback)
    }

    async fn pending_start(&self, preparation: &WorkspacePreparation) -> Result<bool> {
        if !(matches!(
            preparation.phase,
            WorkspacePhase::Ready | WorkspacePhase::SetupReady
        ) || (preparation.phase == WorkspacePhase::Creating
            && eliot_store::Store::resume_workspace_preflight_unperformed(preparation)))
            || preparation.marker().cancel_requested == Some(true)
        {
            return Ok(false);
        }
        let store = self.inner.store.readers().snapshot()?;
        let command = store
            .get_command(&preparation.start_command_id)?
            .ok_or_else(|| problem(ErrorCode::SourceIntegrity, "workspace start is missing"))?;
        let agent = store
            .get_agent(&preparation.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace Agent disappeared"))?;
        Ok(
            matches!(command.state, CommandState::Accepted | CommandState::Queued)
                && agent.generation.checked_add(1) == Some(preparation.target_generation)
                && command.generation == Some(agent.generation),
        )
    }

    async fn recover_workspace(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<String>> {
        let marker = preparation.marker();
        let readback = preparation.phase == WorkspacePhase::Unknown
            && (marker.stage == Some("removal")
                || marker.stage == Some("creation") && marker.cancel_requested != Some(true));
        if require_managed_cleanup_path(
            &self.inner.data_root,
            Path::new(&preparation.worktree_path),
        )
        .is_err()
        {
            // Recovery may restore directory protections recorded by the
            // removal write guard. A copied Store carries those records too.
            return Ok(None);
        }
        if preparation.phase == WorkspacePhase::Creating
            && eliot_store::Store::resume_workspace_preflight_unperformed(preparation)
        {
            return Ok(Some(preparation.start_command_id.clone()));
        }
        let slot = self.register_slot(preparation).await?;
        let _operation = slot.operation.lock().await;
        let quiescent = {
            let _gate = slot.gate.lock().await;
            self.reconcile_previous_processes(&slot, preparation).await
        };
        if !quiescent? {
            return Ok(None);
        }
        if preparation.phase == WorkspacePhase::Unknown
            && matches!(marker.stage, Some("setup" | "cancel"))
            && marker.cancel_requested == Some(true)
            && let Some(stop) = marker.stop_command_id
            && self
                .inner
                .store
                .read(|store| store.get_command(stop))?
                .is_some_and(|cmd| {
                    matches!(cmd.state, CommandState::Dispatched | CommandState::Unknown)
                })
        {
            self.cancel(stop).await?;
            return Ok(None);
        }
        if !readback && !self.pending_start(preparation).await? {
            return Ok(None);
        }
        let git = WorkspaceGit::new()?;
        if preparation.phase == WorkspacePhase::Unknown {
            match marker.stage {
                Some("creation") if marker.cancel_requested != Some(true) => {
                    let Some(reuse) = preparation.marker().reuse else {
                        return Ok(None);
                    };
                    let outcome = if reuse {
                        self.inspect_resume_git(&git, preparation).await
                    } else {
                        self.finish_workspace_create(
                            &git,
                            Some(&slot),
                            preparation,
                            RunResult {
                                state: RunState::Interrupted,
                                quiescent: true,
                                code: "workspace_restart_readback",
                            },
                        )
                        .await?
                    };
                    if !matches!(outcome, WorkspaceCreationOutcome::Unknown { .. }) {
                        let _gate = slot.gate.clone().lock_owned().await;

                        match self
                            .inner
                            .store
                            .settle_workspace_creation(
                                &preparation.start_command_id,
                                preparation.target_generation,
                                outcome,
                            )
                            .await
                        {
                            Ok(change) => self.publish(&change.events),
                            Err(error) if error.code == ErrorCode::StaleAssignment => {
                                return Ok(None);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                Some("removal") => {
                    let id = marker.command_id.ok_or_else(|| {
                        problem(
                            ErrorCode::SourceIntegrity,
                            "unknown removal has no command id",
                        )
                    })?;
                    // Older releases persisted the original permissions before
                    // activating the fence. Settle that exact record before readback.
                    let restored;
                    let preparation = if let Some(journal) = marker.removal_write_guard {
                        if crate::platform::worktree_guard::recover(
                            Path::new(&preparation.worktree_path),
                            journal,
                        )
                        .is_err()
                        {
                            return Ok(None);
                        }
                        restored = self
                            .inner
                            .store
                            .clear_workspace_removal_write_guard(preparation, id)
                            .await?;
                        &restored
                    } else {
                        preparation
                    };
                    if preparation.outcome.as_ref().is_some_and(|outcome| {
                        outcome["result"]["code"] == "identity_changed"
                            // The existing paced reconciliation records the
                            // no-write proof with the original command.
                            || eliot_store::Store::is_no_write_unknown_removal(outcome, id)
                    }) {
                        return Ok(None);
                    }
                    if marker.native_git_write_dispatched == Some(false) {
                        let _gate = slot.gate.clone().lock_owned().await;
                        let change = self
                            .inner
                            .store
                            .settle_workspace_removal(
                                id,
                                preparation.target_generation,
                                removal_refused(
                                    "workspace_git_not_dispatched",
                                    "Git worktree removal was never dispatched.",
                                    "restart_readback",
                                ),
                            )
                            .await?;
                        self.publish(&change.events);
                        return Ok(None);
                    }
                    let branch = marker
                        .branch_tip_before_remove
                        .map_or(RemovalBranch::Retained, RemovalBranch::At);
                    if let outcome @ WorkspaceRemovalOutcome::Removed { .. } =
                        git.inspect_removal(preparation, branch).await
                    {
                        let _gate = slot.gate.clone().lock_owned().await;

                        let change = self
                            .inner
                            .store
                            .settle_workspace_removal(id, preparation.target_generation, outcome)
                            .await?;
                        self.publish(&change.events);
                    }
                }
                _ => {}
            }
        }
        let agent = preparation.agent.clone();
        let current = crate::common::read_snapshot(&self.inner.projection_readers, move |store| {
            store.get_workspace(&agent)
        })
        .await?
        .ok_or_else(|| problem(ErrorCode::NotFound, "workspace disappeared during recovery"))?;
        if self.pending_start(&current).await?
            && self.verify_ready_start(&git, &current).await.is_ok()
        {
            return Ok(Some(current.start_command_id));
        }
        Ok(None)
    }

    pub(crate) fn has_owned_processes(&self) -> bool {
        self.inner
            .slots
            .lock_recover()
            .values()
            .any(|slot| slot.active.lock_recover().is_some() || slot.operation.try_lock().is_err())
    }

    pub(crate) fn close_startup_admission(&self) {
        self.inner.startup_closed.store(true, Ordering::SeqCst);
    }

    pub(crate) async fn stop_all(&self, force: bool) {
        if !force {
            // Drain rejects new starts in Router and waits for this manager's blockers.
            return;
        }
        self.close_startup_admission();
        let slots: Vec<_> = {
            // A spawn already inside this gate must register its cancellation
            // owner before the snapshot. Later registrations/effects refuse.
            let _startup = self.inner.startup_gate.lock().await;
            self.inner.slots.lock_recover().values().cloned().collect()
        };
        // In-memory custody cancellation must still run if Store cannot read or
        // persist cancellation. Durable unsettled effects remain unknown.
        let mut after = None;
        loop {
            let Ok(page) = self.preparations(after.as_deref()).await else {
                break;
            };
            if page.is_empty() {
                break;
            }
            after = page.last().map(|preparation| preparation.agent.clone());
            for preparation in page {
                if preparation.phase == WorkspacePhase::Removing {
                    let slot = self.slot(&preparation);
                    let _gate = slot.gate.clone().lock_owned().await;
                    let Some(id) = preparation.marker().removal_id() else {
                        continue;
                    };
                    let mut store = self.inner.store.admission().await;
                    let Ok(Some(current)) = store.get_workspace(&preparation.agent) else {
                        continue;
                    };
                    // A worker may have settled while the preparation snapshot was
                    // collected. Never replace an already uncertain/settled outcome.
                    if current.phase != WorkspacePhase::Removing {
                        continue;
                    }
                    let Ok(change) = store.settle_workspace_removal(
                        id,
                        preparation.target_generation,
                        slot.refuse_removal(
                            id,
                            &current,
                            "daemon_stopping",
                            "daemon shutdown interrupted worktree removal before effects",
                            "shutdown",
                        ),
                        now_ms(),
                    ) else {
                        continue;
                    };
                    self.publish(&change.events);
                    drop(store);
                    if let Some(active) = slot.active.lock_recover().as_ref() {
                        active.cancel.send_replace(true);
                    }
                    continue;
                }
                let id = if let Some(id) = preparation.marker().stop_command_id {
                    id.to_owned()
                } else {
                    let mut store = self.inner.store.admission().await;
                    let Ok(Some(start)) = store.get_command(&preparation.start_command_id) else {
                        continue;
                    };
                    if !matches!(
                        start.state,
                        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
                    ) {
                        continue;
                    }
                    let Ok(Some(agent)) = store.get_agent(&preparation.agent) else {
                        continue;
                    };
                    let id = Ulid::generate().to_string();
                    let request = SubmitCommand {
                        id: id.clone(),
                        target: Some(agent.id),
                        selector: None,
                        verb: "stop".to_owned(),
                        args: json!({"force": true}),
                        expected_generation: Some(agent.generation),
                        expected_turn_id: None,
                        request_id: None,
                        probe: false,
                        trusted_review_labels: None,
                    };
                    let Ok(admission) = store.submit("owner", request, now_ms()) else {
                        continue;
                    };
                    self.publish(&admission.events);
                    id
                };
                let (code, error) = match self.cancel(&id).await {
                    Ok(true) => continue,
                    Ok(false) => ("daemon.workspace_shutdown_cancel_not_applied", None),
                    Err(error) => ("daemon.workspace_shutdown_cancel_failed", Some(error)),
                };
                let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
                crate::logging::record(
                    &SecretPolicy::new(secrets),
                    code,
                    &[("agent", &preparation.agent), ("command", &id)],
                    error.as_ref(),
                );
            }
        }
        // Removal cancellation also waits for the owner, without replaying a signal.
        for slot in slots {
            // Healthy Store cancellation above commits its marker first. FORCE
            // still owns cleanup if those reads/writes failed; the closed gate
            // prevents any later child from escaping this cancellation owner.
            let active = {
                let _gate = slot.gate.clone().lock_owned().await;
                let active = slot.active.lock_recover().clone();
                if let Some(active) = &active {
                    active.cancel.send_replace(true);
                }
                active
            };
            if let Some(mut active) = active {
                let deadline = Instant::now() + CANCEL_TIME;
                while active.done.borrow().is_none() {
                    if !matches!(
                        timeout_at(deadline, active.done.changed()).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
            }
        }
    }

    async fn preparations(&self, after: Option<&str>) -> Result<Vec<WorkspacePreparation>> {
        self.inner
            .store
            .read(|snapshot| snapshot.list_pending_workspace_preparations(after, PAGE_SIZE))
    }

    async fn start(&self, id: &str) -> Result<Option<(Agent, WorkspacePreparation)>> {
        let store = self.inner.store.readers().snapshot()?;
        let command = store
            .get_command(id)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace command was not found"))?;
        let target = command
            .target
            .as_deref()
            .ok_or_else(|| problem(ErrorCode::Invalid, "workspace command has no Agent"))?;
        let Some(preparation) = store.get_workspace(target)? else {
            return Ok(None);
        };
        let agent = store
            .get_agent(target)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace Agent was not found"))?;
        if preparation.start_command_id != id
            || !is_start_verb(command.verb.as_str())
            || !matches!(
                command.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Unknown
            )
            || agent.generation.checked_add(1) != Some(preparation.target_generation)
        {
            return Err(problem(
                ErrorCode::StaleGeneration,
                "workspace no longer precedes its exact start",
            ));
        }
        Ok(Some((agent, preparation)))
    }

    /// Whether this creating preparation's Store marker still says no Git
    /// write was dispatched. Read under the slot gate, which every Git write
    /// reservation holds, so no reservation can be in progress.
    async fn git_write_never_dispatched(
        &self,
        slot: &Slot,
        expected: &WorkspacePreparation,
    ) -> Result<bool> {
        let _gate = slot.gate.clone().lock_owned().await;
        let store = self.inner.store.readers().snapshot()?;
        let actual = store
            .get_workspace(&expected.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        require_same(expected, &actual)?;
        Ok(actual.phase == WorkspacePhase::Creating
            && actual.marker().native_git_write_dispatched == Some(false))
    }

    async fn require_current(
        &self,
        expected: &WorkspacePreparation,
        phase: WorkspacePhase,
    ) -> Result<()> {
        let store = self.inner.store.readers().snapshot()?;
        let actual = store
            .get_workspace(&expected.agent)?
            .ok_or_else(|| problem(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        require_same(expected, &actual)?;
        if actual.phase != phase
            || actual.setup_index != expected.setup_index
            || actual.marker().cancel_requested == Some(true)
        {
            return Err(problem(
                ErrorCode::BadState,
                "workspace marker changed or cancellation is pending",
            ));
        }
        Ok(())
    }

    /// Only a private-directory ACL refusal on a Git-verified root permits repair.
    async fn check_managed_worktree_acl(&self, preparation: &WorkspacePreparation) -> Result<()> {
        let path = Path::new(&preparation.worktree_path);
        require_managed_cleanup_path(&self.inner.data_root, path)?;
        #[cfg(windows)]
        match eliot_client::data_dir::validate_private_root(path) {
            Ok(()) => return Ok(()),
            Err(error) if eliot_client::data_dir::repairable_data_dir_acl(&error) => {}
            Err(error) => return Err(error),
        }
        require_present_worktree_identity(preparation)?;
        let foreign_aces = crate::platform::repair_managed_dir_acl(path)?;
        if foreign_aces.is_empty() {
            return Ok(());
        }
        let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
        let policy = SecretPolicy::new(secrets);
        self.inner
            .acl_notices
            .report(
                &self.inner.store,
                &self.inner.bus,
                &policy,
                &self.inner.data_root,
                foreign_aces,
            )
            .await;
        Ok(())
    }

    fn slot(&self, preparation: &WorkspacePreparation) -> Arc<Slot> {
        // Cancellation reserves this same gate even before the first spawn slot exists.
        self.inner
            .slots
            .lock_recover()
            .entry(Key {
                agent: preparation.agent.clone(),
                target_generation: preparation.target_generation,
            })
            .or_default()
            .clone()
    }

    async fn register_slot(&self, preparation: &WorkspacePreparation) -> Result<Arc<Slot>> {
        let _startup = self.inner.startup_gate.lock().await;
        if self.inner.startup_closed.load(Ordering::SeqCst) {
            return Err(problem(
                ErrorCode::Unavailable,
                "workspace startup is closed",
            ));
        }
        self.retire_slots_locked(&preparation.agent).await;
        Ok(self.slot(preparation))
    }

    async fn retire_slots(&self, agent: &str) {
        let _startup = self.inner.startup_gate.lock().await;
        self.retire_slots_locked(agent).await;
    }

    // Caller holds startup_gate, as do registration, spawn and FORCE's snapshot.
    // Keep Store through map removal so the retained identity cannot change
    // between the durable decision and retirement. All slot lookups use this map.
    async fn retire_slots_locked(&self, agent: &str) {
        let store = self.inner.store.admission().await;
        let current = match store.get_workspace(agent) {
            Ok(current) => current,
            Err(_) => return,
        };
        let needs_current = match current.as_ref() {
            Some(current) => match current.phase {
                WorkspacePhase::Removed => false,
                WorkspacePhase::Ready | WorkspacePhase::Failed => {
                    match store.get_command(&current.start_command_id) {
                        Ok(Some(command)) => matches!(
                            command.state,
                            CommandState::Accepted | CommandState::Queued | CommandState::Unknown
                        ),
                        _ => return,
                    }
                }
                _ => true,
            },
            None => false,
        };
        self.inner.slots.lock_recover().retain(|key, slot| {
            if key.agent != agent
                || (needs_current
                    && current
                        .as_ref()
                        .is_some_and(|current| key.target_generation == current.target_generation))
            {
                return true;
            }
            // Strong references cover callers waiting on operation/cancel/run.
            // Checking while holding the lookup map prevents two independent
            // gates for one key. Unconfirmed custody remains live evidence even
            // when the durable workspace has advanced to another generation.
            Arc::strong_count(slot) != 1
                || Arc::strong_count(&slot.gate) != 1
                || slot.operation.try_lock().is_err()
                || slot.active.lock_recover().is_some()
                || slot.last.lock_recover().is_some_and(|last| !last.quiescent)
        });
    }

    fn publish(&self, events: &[eliot_core::Event]) {
        self.inner.bus.publish(events);
        self.signal_progress();
    }

    fn signal_progress(&self) {
        self.inner
            .progress
            .send_modify(|value| *value = value.wrapping_add(1));
    }

    fn redact_removal(&self, mut outcome: WorkspaceRemovalOutcome) -> WorkspaceRemovalOutcome {
        if let WorkspaceRemovalOutcome::Failed { message, .. }
        | WorkspaceRemovalOutcome::Unknown { message, .. } = &mut outcome
        {
            let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
            *message = SecretPolicy::new(secrets).redact_bounded(message, 1024);
        }
        outcome
    }

    fn check_nonsecret(&self, value: Value) -> Result<()> {
        let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
        if SecretPolicy::new(secrets).contains_value(&value) {
            return Err(problem(
                ErrorCode::SecretInPayload,
                "workspace preparation contains a known credential",
            ));
        }
        Ok(())
    }

    pub(crate) async fn cancel(&self, stop_command_id: &str) -> Result<bool> {
        let preparation = {
            let store = self.inner.store.readers().snapshot()?;
            let stop = store
                .get_command(stop_command_id)?
                .ok_or_else(|| problem(ErrorCode::NotFound, "stop command was not found"))?;
            if stop.verb != "stop" {
                return Err(problem(
                    ErrorCode::Invalid,
                    "workspace cancellation requires a stop command",
                ));
            }
            let Some(agent) = stop.target.as_deref() else {
                return Ok(false);
            };
            let Some(preparation) = store.get_workspace(agent)? else {
                return Ok(false);
            };
            let start = store
                .get_command(&preparation.start_command_id)?
                .ok_or_else(|| problem(ErrorCode::SourceIntegrity, "workspace start is missing"))?;
            if !matches!(
                start.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Unknown
            ) || matches!(
                preparation.phase,
                WorkspacePhase::Removing | WorkspacePhase::Removed
            ) {
                return Ok(false);
            }
            preparation
        };
        let result = self.cancel_workspace(stop_command_id, &preparation).await;
        self.retire_slots(&preparation.agent).await;
        result
    }

    async fn cancel_workspace(
        &self,
        stop_command_id: &str,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
        let slot = self.slot(preparation);
        let gate = slot.gate.clone().lock_owned().await;
        let current = {
            let mut store = self.inner.store.admission().await;
            let mut current = store
                .get_workspace(&preparation.agent)?
                .ok_or_else(|| problem(ErrorCode::NotFound, "workspace preparation disappeared"))?;
            require_same(preparation, &current)?;
            let marker = current.marker();
            if marker.cancel_requested == Some(true) {
                if marker.stop_command_id != Some(stop_command_id) {
                    return Err(problem(
                        ErrorCode::Unknown,
                        "another workspace cancellation is unresolved",
                    ));
                }
            } else {
                let change = store.request_workspace_cancel(
                    stop_command_id,
                    &current.start_command_id,
                    current.target_generation,
                    now_ms(),
                )?;
                self.publish(&change.events);
                current = change.value;
            }
            current
        };
        let marker = current.marker();
        let creation = matches!(
            current.phase,
            WorkspacePhase::Creating | WorkspacePhase::Unknown
        ) && marker.stage == Some("creation");
        let no_git_write = creation && marker.native_git_write_dispatched == Some(false);
        // The durable marker is committed before any cancellation signal is sent.
        let active = slot.active.lock_recover().clone();
        if let Some(active) = &active {
            active.cancel.send_replace(true);
        }
        let quiescent = match active {
            Some(mut active) => {
                drop(gate);
                let deadline = Instant::now() + CANCEL_TIME;
                loop {
                    if let Some(result) = *active.done.borrow() {
                        break result.quiescent;
                    }
                    if !matches!(
                        timeout_at(deadline, active.done.changed()).await,
                        Ok(Ok(()))
                    ) {
                        break false;
                    }
                }
            }
            None => {
                let drained = if matches!(
                    current.phase,
                    WorkspacePhase::Unknown | WorkspacePhase::SetupRunning
                ) && !no_git_write
                {
                    self.reconcile_previous_processes(&slot, &current)
                        .await
                        .unwrap_or(false)
                } else {
                    slot.last
                        .lock_recover()
                        .is_none_or(|result| result.quiescent)
                };
                drop(gate);
                drained
            }
        };
        let _gate = slot.gate.clone().lock_owned().await;
        let mut store = self.inner.store.admission().await;
        // Empty custody proves the process stopped, but cannot resolve whether
        // an interrupted Git write left a worktree or branch behind.
        let outcome = if creation && !no_git_write {
            WorkspaceCancelOutcome::Unknown {
                code: "workspace_git_write_unknown".to_owned(),
                message: "Git creation may have run. Verify the reserved path, registration and branch before resolving the start and stop commands.".to_owned(),
            }
        } else if quiescent {
            WorkspaceCancelOutcome::Stopped
        } else {
            WorkspaceCancelOutcome::Unknown {
                code: "workspace_custody_unknown".to_owned(),
                message: "workspace process quiescence is not confirmed".to_owned(),
            }
        };
        let change = store.settle_workspace_cancel(
            stop_command_id,
            &preparation.start_command_id,
            preparation.target_generation,
            outcome,
            now_ms(),
        )?;
        self.publish(&change.events);
        Ok(true)
    }

    // Caller holds the same per-target gate used by cancel, and has checked/committed
    // the exact Store marker. The gate is released only after handle registration.
    #[expect(
        clippy::disallowed_types,
        reason = "This runner executes the admitted worktree command through process custody."
    )]
    async fn run_owned(
        &self,
        slot: &Arc<Slot>,
        command: Command,
        deadline: Instant,
        gate: OwnedMutexGuard<()>,
        context: WorkspaceProcessContext,
        run: WorkspaceRun<'_>,
    ) -> RunResult {
        // Pair the close flag with cleanup's gate, rather than checking once
        // before an await. Hold through observation preparation and active
        // registration so cleanup cannot miss an owned child.
        let startup = self.inner.startup_gate.lock().await;
        if self.inner.startup_closed.load(Ordering::SeqCst) {
            let result = RunResult {
                state: RunState::Interrupted,
                quiescent: true,
                code: "workspace_process_not_started",
            };
            *slot.last.lock_recover() = Some(result);
            return result;
        }
        // Commit observation ownership before spawning, without advancing the
        // Agent's native generation or granting any control authority.
        if self
            .inner
            .monitoring
            .prepare_workspace_process(&context)
            .await
            .is_err()
            || Instant::now() >= deadline
        {
            let result = RunResult {
                state: RunState::Interrupted,
                quiescent: true,
                code: "workspace_process_not_started",
            };
            *slot.last.lock_recover() = Some(result);
            drop(gate);
            return result;
        }
        let input = match run {
            WorkspaceRun::Retirement(input) => Some(input),
            _ => None,
        };

        if let WorkspaceRun::Removal {
            preparation,
            launch_tip,
        } = run
        {
            let code = {
                let mut store = self.inner.store.admission().await;
                let identity = require_present_worktree_identity(preparation);
                if let Err(error) = identity {
                    Some(if error.code == ErrorCode::IdentityChanged {
                        "workspace_remove_creation_identity_changed"
                    } else {
                        "workspace_remove_creation_identity_unconfirmed"
                    })
                } else {
                    match store.begin_workspace_git_effect(
                        &context.command_id,
                        preparation,
                        Some(launch_tip),
                        now_ms(),
                    ) {
                        Ok(WorkspaceGitReservation::Reserved) => None,
                        Ok(WorkspaceGitReservation::Deferred) => {
                            Some("workspace_remove_repository_busy")
                        }
                        Ok(WorkspaceGitReservation::OverlappingAgent) => {
                            Some("workspace_remove_overlapping_agent")
                        }
                        Ok(WorkspaceGitReservation::MayHaveBegun) | Err(_) => {
                            Some("workspace_removal_marker_changed")
                        }
                    }
                }
            };
            if let Some(code) = code {
                let _ = self
                    .inner
                    .monitoring
                    .workspace_process_unavailable(&context)
                    .await;
                let result = RunResult {
                    state: RunState::Interrupted,
                    quiescent: true,
                    code,
                };
                *slot.last.lock_recover() = Some(result);
                return result;
            }
            slot.note_removal_effect(&context.command_id);
        }
        let mut child = match GitProcess::start(command, true, input.map(str::as_bytes)) {
            Ok(child) => child,
            Err(_) => {
                let _ = self
                    .inner
                    .monitoring
                    .workspace_process_unavailable(&context)
                    .await;
                let result = RunResult {
                    state: RunState::Interrupted,
                    quiescent: false,
                    code: "workspace_spawn_unknown",
                };
                *slot.last.lock_recover() = Some(result);
                drop(gate);
                return result;
            }
        };

        let (cancel, mut cancellation) = watch::channel(false);
        let (done, done_rx) = watch::channel(None);
        *slot.active.lock_recover() = Some(ActiveRun {
            cancel,
            done: done_rx,
        });
        drop(startup);
        drop(gate);
        let observation = match child.observer.as_ref() {
            Some(observer) => self
                .inner
                .monitoring
                .attach_workspace_process(context.clone(), observer.clone())
                .await
                .ok(),
            None => None,
        };
        if observation.is_none() {
            let _ = self
                .inner
                .monitoring
                .workspace_process_unavailable(&context)
                .await;
        }
        let capture = child.workspace(deadline, Some(&mut cancellation)).await;
        let quiescent = capture.quiescence_class.is_none();
        let result = match capture.result {
            Ok((status, _, _)) => match status.code() {
                Some(code) => RunResult {
                    state: RunState::Exited(code),
                    quiescent,
                    code: "workspace_process_exit",
                },
                None => RunResult {
                    state: RunState::Interrupted,
                    quiescent,
                    code: "workspace_exit_unknown",
                },
            },
            Err(error) => RunResult {
                state: RunState::Interrupted,
                quiescent,
                code: match error.code {
                    ErrorCode::Cancelled => "workspace_cancelled",
                    ErrorCode::Timeout => "workspace_timeout",
                    ErrorCode::ProcessPipes => "workspace_pipes_unavailable",
                    _ if !quiescent => "workspace_exit_unknown",
                    _ => "workspace_capture_unknown",
                },
            },
        };

        // Persist the terminal edge while the exact owned child/observer still
        // exists; the periodic sampler alone would miss short-lived setup.
        if let Some(observation) = observation {
            let _ = self
                .inner
                .monitoring
                .finish_workspace_process(&observation)
                .await;
        }
        let _gate = slot.gate.clone().lock_owned().await;
        *slot.last.lock_recover() = Some(result);
        *slot.active.lock_recover() = None;
        let _ = done.send_replace(Some(result));
        self.inner
            .progress
            .send_modify(|value| *value = value.wrapping_add(1));
        result
    }
}

async fn wait_for_git_write_progress(progress: &mut watch::Receiver<u64>, observed: u64) {
    if *progress.borrow_and_update() == observed {
        let _ = progress.changed().await;
    }
}

pub(crate) fn task_cleanup_root_key(root: &Path) -> String {
    root.join("worktrees")
        .to_str()
        .map(eliot_core::workspace_path_key)
        .map(std::borrow::Cow::into_owned)
        .unwrap_or_default()
}

fn workspace_git_effect_quiescent(slot: &Slot) -> bool {
    if slot.active.lock_recover().is_some() {
        return false;
    }
    // `last` records the owned process-family result. After exclusive daemon
    // acquisition, Windows Job close proves a prior child family empty; Unix
    // cannot infer quiescence when no birth-checked result was retained.
    match *slot.last.lock_recover() {
        Some(result) => result.quiescent,
        None => cfg!(windows),
    }
}

fn preserved_launch_cleanup(
    error: &Error,
    fallback_where: &str,
    location: &str,
) -> Option<WorkspaceLaunchCleanup> {
    matches!(
        error.code.as_str(),
        "dirty" | "workspace_commits" | "workspace_branch_preserved"
    )
    .then(|| WorkspaceLaunchCleanup::Preserved {
        code: error.code.as_str().to_owned(),
        message: (*error.message).clone(),
        failure_where: error
            .failure_where
            .as_deref()
            .unwrap_or(fallback_where)
            .to_owned(),
        location: location.to_owned(),
    })
}

fn require_same(expected: &WorkspacePreparation, actual: &WorkspacePreparation) -> Result<()> {
    if expected.agent != actual.agent
        || expected.target_generation != actual.target_generation
        || expected.start_command_id != actual.start_command_id
    {
        return Err(problem(
            ErrorCode::StaleGeneration,
            "workspace preparation identity changed",
        ));
    }
    Ok(())
}

fn problem(code: ErrorCode, message: &str) -> Error {
    Error::new(code, message)
}

/// Execution-time values stay in memory; incomplete Agent identity prevents owner fallback.
fn build_setup_environment(
    profile: &Value,
    agent: &str,
    target_generation: i64,
    stand_store_root: Option<&Path>,
    runtime_temp: Option<&str>,
) -> Result<Vec<(OsString, OsString)>> {
    if eliot_core::parse_agent_id(agent).is_err() || target_generation <= 0 {
        return Err(problem(
            ErrorCode::ProfileError,
            "setup requires an exact Agent and positive target generation",
        ));
    }
    let mut environment = crate::config::build_verified_process_environment(
        stand_store_root,
        profile["harness"].as_str().unwrap_or_default(),
        profile,
    )?;
    crate::update_backup::apply_runtime_temp_environment(&mut environment, runtime_temp);
    environment.insert("ELIOT_AGENT_ID".to_owned(), Value::String(agent.to_owned()));
    environment.insert(
        "ELIOT_AGENT_GENERATION".to_owned(),
        Value::String(target_generation.to_string()),
    );
    environment
        .into_iter()
        .map(|(name, value)| {
            let value = value.as_str().ok_or_else(|| {
                problem(
                    ErrorCode::ProfileError,
                    "setup environment values must be strings",
                )
            })?;
            Ok((OsString::from(name), OsString::from(value)))
        })
        .collect()
}

fn frozen_scratch(profile: &Value) -> Result<Vec<String>> {
    let directories = match profile.get("scratch") {
        None => return Ok(vec!["target/".to_owned(), "node_modules/".to_owned()]),
        Some(Value::Array(values)) if values.len() <= 64 => values,
        _ => {
            return Err(problem(
                ErrorCode::Invalid,
                "frozen scratch directories are invalid",
            ));
        }
    };
    let mut scratch = Vec::with_capacity(directories.len());
    for directory in directories {
        let directory = directory
            .as_str()
            .ok_or_else(|| problem(ErrorCode::Invalid, "frozen scratch directory is not text"))?;
        let relative = directory.trim_end_matches('/');
        if relative.is_empty()
            || directory.len() > 4096
            || directory.contains(['\\', ':', '\0'])
            || relative.split('/').any(|part| {
                part.is_empty() || part == "." || part == ".." || part.eq_ignore_ascii_case(".git")
            })
        {
            return Err(problem(
                ErrorCode::Invalid,
                "frozen scratch directory is not a safe relative path",
            ));
        }
        scratch.push(directory.to_owned());
    }
    Ok(scratch)
}

fn reject_path_components(path: &Path) -> Result<()> {
    for component in path.components() {
        match component {
            Component::ParentDir | Component::CurDir => {
                return Err(problem(
                    ErrorCode::Invalid,
                    "scratch path contains traversal",
                ));
            }
            Component::Normal(part) => {
                let part = part
                    .to_str()
                    .ok_or_else(|| problem(ErrorCode::Invalid, "scratch path is not UTF-8"))?;
                if part.contains([':', '\0']) || part.eq_ignore_ascii_case(".git") {
                    return Err(problem(
                        ErrorCode::Invalid,
                        "scratch path contains Git metadata or an alternate stream",
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn removal_refused(code: &str, message: &str, location: &str) -> WorkspaceRemovalOutcome {
    WorkspaceRemovalOutcome::Failed {
        code: code.to_owned(),
        message: message.to_owned(),
        failure_where: Some(format!("daemon.workspace.remove.{location}")),
    }
}

#[cfg(windows)]
fn retained_worktree_identity(preparation: &WorkspacePreparation) -> Option<&str> {
    preparation.marker().worktree_identity
}

fn require_present_worktree_identity(preparation: &WorkspacePreparation) -> Result<()> {
    #[cfg(not(windows))]
    let _ = preparation;
    #[cfg(windows)]
    if let Some(expected) = retained_worktree_identity(preparation) {
        let path =
            crate::platform::script_file::CleanupPath::open(Path::new(&preparation.worktree_path))?;
        if path.creation_identity()? != expected {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "directory is not the originally created worktree",
            ));
        }
    }
    Ok(())
}

fn native_removal_may_have_begun(preparation: &WorkspacePreparation) -> bool {
    // Recovery marks interrupted removals Unknown: a false Git marker alone
    // cannot rule out scratch deletion before restart. Only a live Removing
    // intent can seed no-effect progress; missing markers stay conservative.
    if preparation.phase != WorkspacePhase::Removing {
        return true;
    }
    preparation.marker().native_git_write_dispatched != Some(false)
}

/// Only Windows currently has both exact Job custody and a retained
/// directory creation identity. Missing-path readback needs neither.
pub(crate) fn require_worktree_removal_support() -> Result<()> {
    if !cfg!(windows) {
        return Err(problem(
            ErrorCode::Unsupported,
            "worktree cleanup requires exact process custody and directory identity",
        ));
    }
    Ok(())
}

pub(crate) fn require_managed_cleanup_path(data_root: &Path, path: &Path) -> Result<()> {
    let path = crate::platform::script_file::CleanupPath::open(path)?;
    if !path.in_root(&data_root.join("worktrees"))? {
        return Err(problem(
            ErrorCode::WorktreeRootForeign,
            "worktree is outside this daemon's managed root",
        ));
    }
    Ok(())
}

fn removal_preflight_error(error: &Error, location: &str) -> WorkspaceRemovalOutcome {
    if matches!(error.code.as_str(), "unknown" | "timeout") {
        WorkspaceRemovalOutcome::Unknown {
            code: error.code.as_str().to_owned(),
            message: error.message.to_string(),
        }
    } else {
        WorkspaceRemovalOutcome::Failed {
            code: error.code.as_str().to_owned(),
            message: error.message.to_string(),
            failure_where: Some(error.failure_where.as_deref().map_or_else(
                || format!("daemon.workspace.remove.{location}"),
                str::to_owned,
            )),
        }
    }
}

fn cleanup_plan_tip(command: &CoreCommand) -> Option<&str> {
    // Manual and automatic plans both pin a checkout tip. Launch-refusal
    // cleanup also pins a tip but must keep its frozen creation check.
    if command.args.get("refused_launch_command").is_some() {
        return None;
    }
    command.args["expected_tip"].as_str()
}

fn creation_rollback_failed(
    verification: &str,
    subject: &str,
    reason: &str,
) -> WorkspaceCreationOutcome {
    let message = format!(
        "Git worktree verification failed ({verification}). Git {subject} rollback failed ({reason}). Verify and clean up the remaining workspace artifacts."
    );
    WorkspaceCreationOutcome::Failed {
        code: "workspace_rollback_failed".to_owned(),
        origin_evidence: Some(message.clone()),
        message,
        failure_where: Some("store.dispatch.workspace_gate".to_owned()),
        origin: Some(eliot_core::FailureOrigin::Swarm),
    }
}

fn verified_checkout(outcome: &WorkspaceCreationOutcome) -> Result<(&str, Option<&str>)> {
    match outcome {
        WorkspaceCreationOutcome::Verified {
            head,
            worktree_identity,
            ..
        } => Ok((head, worktree_identity.as_deref())),
        other => Err(workspace_creation_error(other).unwrap_or_else(|| {
            problem(
                ErrorCode::Unknown,
                "Workspace branch identity is unconfirmed",
            )
        })),
    }
}

fn workspace_creation_error(outcome: &WorkspaceCreationOutcome) -> Option<Error> {
    let (code, message, failure_where, origin, origin_evidence) = match outcome {
        WorkspaceCreationOutcome::Verified { .. }
        | WorkspaceCreationOutcome::VerifiedDetached { .. } => return None,
        WorkspaceCreationOutcome::Failed {
            code,
            message,
            failure_where,
            origin,
            origin_evidence,
        }
        | WorkspaceCreationOutcome::Unknown {
            code,
            message,
            failure_where,
            origin,
            origin_evidence,
        } => (code, message, failure_where, origin, origin_evidence),
    };
    let Some(code) = ErrorCode::decode_wire(code) else {
        return Some(problem(
            ErrorCode::InvalidReply,
            "stored workspace creation error code is invalid",
        ));
    };
    let mut error = problem(code, message).with_where(
        failure_where
            .as_deref()
            .unwrap_or("store.dispatch.workspace_gate"),
    );
    if let (Some(origin), Some(evidence)) = (origin, origin_evidence) {
        error = error.with_origin(*origin, evidence.as_str());
    }
    Some(error)
}

fn creation_unknown(code: &str) -> WorkspaceCreationOutcome {
    WorkspaceCreationOutcome::Unknown {
        code: code.to_owned(),
        message: "workspace creation or child quiescence is unknown".to_owned(),
        failure_where: Some("store.dispatch.workspace_gate".to_owned()),
        origin: Some(eliot_core::FailureOrigin::Swarm),
        origin_evidence: Some(
            "managed workspace preparation gate left the creation state unresolved".to_owned(),
        ),
    }
}

fn removal_unknown(code: &str) -> WorkspaceRemovalOutcome {
    WorkspaceRemovalOutcome::Unknown {
        code: code.to_owned(),
        message: "workspace removal or child quiescence is unknown".to_owned(),
    }
}

const WORKSPACE_TARGET_EXISTS: &str = "workspace_target_exists";

/// A creation refused before any Git write because its branch or worktree
/// registration already exists elsewhere: definite, not unknown.
fn target_exists_refusal(error: &Error) -> WorkspaceCreationOutcome {
    WorkspaceCreationOutcome::Failed {
        code: WORKSPACE_TARGET_EXISTS.to_owned(),
        message: error.message.to_string(),
        failure_where: Some("daemon.workspace.create.preflight".to_owned()),
        origin: Some(eliot_core::FailureOrigin::Swarm),
        origin_evidence: Some(
            "the target already existed and this preparation dispatched no Git write".to_owned(),
        ),
    }
}

//! Manage Agent and Task Git worktrees, setup and cancellation.

use crate::{
    bus::Bus,
    common::now_ms,
    monitor::{Monitoring, WorkspaceProcessContext},
    redaction::SecretSet,
    scripts::process::GitProcess,
    setup,
    workspace_git::{
        WorkspaceGit, frozen_worktree_repository_absent, require_managed_cleanup_path,
    },
};
use eliot_core::ErrorCode;
use eliot_core::is_start_verb;
use eliot_core::{
    Agent, Command as CoreCommand, CommandState, Error, ProcessSample, ProcessSnapshot,
    ProcessState, Result, SecretPolicy, WorkspacePhase, WorkspacePreparation,
    WorkspacePreparationInput, WorkspaceRemovalOutcome,
};
use eliot_plugin::sync::LockExt;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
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
    sync::{Mutex as AsyncMutex, watch},
    time::{Instant, sleep_until, timeout_at},
};
use ulid::Ulid;

mod task;

const CLEANUP_TIME: Duration = Duration::from_secs(5);
const CANCEL_TIME: Duration = Duration::from_secs(15);
const PAGE_SIZE: usize = 100;

use crate::store_lock::StoreHandle;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Key {
    agent: String,
    target_generation: i64,
}

struct Slot {
    operation: AsyncMutex<()>,
    cancel: watch::Sender<bool>,
}
impl Slot {
    fn stopped(&self) -> bool {
        *self.cancel.borrow()
    }
}

#[derive(Clone, Copy)]
enum CheckoutOwner<'a> {
    Agent(&'a Slot),
    Attempt(
        &'a eliot_core::CommandScope,
        Option<&'a eliot_core::ProcessIdentity>,
    ),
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
    slots: Mutex<HashMap<Key, Weak<Slot>>>,
    check_locks: Mutex<HashMap<PathBuf, Weak<AsyncMutex<()>>>>,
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
        project: &str,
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
            project: project.to_owned(),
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

    pub(crate) async fn prepare(&self, id: &str, stand_store_root: Option<&Path>) -> Result<()> {
        let Some((agent, p)) = self.start(id).await? else {
            return Ok(());
        };
        let slot = self.slot(&p);
        let _operation = slot.operation.lock().await;
        let git = WorkspaceGit::new()?;
        let result = self
            .prepare_agent(&git, &agent, &p, &slot, stand_store_root)
            .await;
        if slot.stopped() || p.stop_command_id().is_some() {
            return Err(problem(ErrorCode::Cancelled, "Workspace start was stopped"));
        }
        if p.phase == WorkspacePhase::Creating && (!p.reuse() || result.is_ok()) {
            let change = self.inner.store.write(|s, now| {
                s.settle_workspace_creation(id, p.target_generation, result.clone(), now)
            })?;
            self.publish(&change.events);
        }
        result
    }

    async fn prepare_agent(
        &self,
        git: &WorkspaceGit,
        agent: &Agent,
        p: &WorkspacePreparation,
        slot: &Slot,
        stand_store_root: Option<&Path>,
    ) -> Result<()> {
        if self.inner.startup_closed.load(Ordering::SeqCst) || p.stop_command_id().is_some() {
            return Err(problem(ErrorCode::Cancelled, "Workspace start was stopped"));
        }
        self.prepare_checkout(git, p, CheckoutOwner::Agent(slot))
            .await?;
        let fresh = p.phase == WorkspacePhase::Creating && !p.reuse();
        let result = async {
            self.check_managed_worktree_acl(p).await?;
            if !fresh || p.frozen_setup.is_empty() {
                return Ok(());
            }
            let temp = crate::runtime_temp::prepare(
                &self.inner.data_root,
                &format!("{}-{}", p.agent, p.target_generation),
            )?;
            let environment = build_setup_environment(
                &agent.profile_snapshot,
                &p.agent,
                p.target_generation,
                stand_store_root,
                temp.as_deref(),
            )?;
            for (index, entry) in p.frozen_setup.iter().enumerate() {
                let command =
                    setup::verify_command(entry, Path::new(&p.worktree_path), &environment)?;
                self.run_owned(
                    slot,
                    command,
                    Duration::from_millis(entry.timeout_ms),
                    WorkspaceProcessContext::new(p, &p.start_command_id, "setup", Some(index)),
                )
                .await?;
            }
            Ok(())
        }
        .await;
        if fresh && result.is_err() && !slot.stopped() {
            let _repo = self.check_lock(&p.repo_common_dir).lock_owned().await;
            // Only a newly-created, still unused checkout is ours to roll back.
            if git.task_result_head(p).await.as_deref() == Ok(p.base_oid.as_str())
                && let Ok(command) = git.prepare_remove(p, true).await
                && self
                    .run_owned(
                        slot,
                        command,
                        git_timeout(),
                        WorkspaceProcessContext::new(
                            p,
                            &p.start_command_id,
                            "workspace_rollback",
                            None,
                        ),
                    )
                    .await
                    .is_ok()
            {
                let _ = git.drop_new_branch(p).await;
            }
        }
        result
    }

    async fn prepare_checkout(
        &self,
        git: &WorkspaceGit,
        p: &WorkspacePreparation,
        owner: CheckoutOwner<'_>,
    ) -> Result<String> {
        let _repo = self.check_lock(&p.repo_common_dir).lock_owned().await;
        require_managed_cleanup_path(&self.inner.data_root, Path::new(&p.worktree_path))?;
        let resume = p.phase == WorkspacePhase::Ready || p.reuse();
        let present = Path::new(&p.worktree_path)
            .try_exists()
            .map_err(|_| problem(ErrorCode::Unavailable, "Cannot access worktree"))?;
        // The Agent name is finalized after launch admission. Don't adopt a
        // pre-existing checkout or branch on the first add, even at the base.
        let continuing = resume
            || match owner {
                CheckoutOwner::Attempt(_, prior) => prior.is_some(),
                CheckoutOwner::Agent(_) => self.inner.store.read(|s| {
                    Ok(s.list_source_states(&p.agent, p.target_generation)?
                        .iter()
                        .any(|row| row["source"] == "workspace_process"))
                })?,
            };
        let head = if present {
            if !continuing {
                return Err(problem(
                    ErrorCode::AlreadyExists,
                    "Workspace folder already exists",
                ));
            }
            git.finish_add(p).await?
        } else {
            let source = git.source(p, None).await?;
            let tip = git
                .branch_oid(&source.root, &p.requested_branch, None)
                .await?;
            if resume && tip.is_none() {
                return Err(problem(
                    ErrorCode::NotFound,
                    &format!("Worktree and branch '{}' are both gone", p.requested_branch),
                ));
            }
            if !resume
                && tip
                    .as_ref()
                    .is_some_and(|oid| !continuing || oid != &p.base_oid)
            {
                return Err(problem(
                    ErrorCode::AlreadyExists,
                    "Requested branch already exists",
                ));
            }
            let command = git.prepare_create(p, tip.is_some()).await?;
            let added = match owner {
                CheckoutOwner::Attempt(scope, prior) => {
                    if let Some(identity) = prior {
                        self.inner
                            .store
                            .write(|s, now| s.clear_task_workspace_process(scope, identity, now))?;
                    }
                    self.run_attempt_mutator(
                        scope,
                        #[cfg(windows)]
                        &p.start_command_id,
                        command,
                    )
                    .await
                }
                CheckoutOwner::Agent(slot) => {
                    self.run_owned(
                        slot,
                        command,
                        git_timeout(),
                        WorkspaceProcessContext::new(
                            p,
                            &p.start_command_id,
                            "workspace_create",
                            None,
                        ),
                    )
                    .await
                }
            };
            if let Err(error) = added {
                if tip.is_none()
                    && error.code == ErrorCode::Failed
                    && !Path::new(&p.worktree_path).exists()
                {
                    let _ = git.drop_new_branch(p).await;
                }
                return Err(error);
            }
            crate::platform::data_dir::protect_new_managed_dir(Path::new(&p.worktree_path))?;
            tip.unwrap_or_else(|| p.base_oid.clone())
        };
        if let CheckoutOwner::Attempt(scope, _) = owner
            && (p.phase != WorkspacePhase::Ready || !present)
        {
            self.inner
                .store
                .write(|s, now| s.confirm_task_workspace(scope, now))?;
        }
        Ok(head)
    }

    pub(crate) async fn remove(&self, command: &CoreCommand) -> Result<()> {
        let agent = command
            .target
            .as_deref()
            .ok_or_else(|| problem(ErrorCode::Invalid, "Removal has no Agent"))?;
        let p = self
            .inner
            .store
            .read(|s| s.get_workspace(agent))?
            .ok_or_else(|| problem(ErrorCode::NotFound, "Managed workspace not found"))?;
        let slot = self.slot(&p);
        let _operation = slot.operation.lock().await;
        let _repo = self.check_lock(&p.repo_common_dir).lock_owned().await;
        if p.removal_id() != Some(&command.id) || p.phase != WorkspacePhase::Removing {
            return Err(problem(
                ErrorCode::BadState,
                "Worktree is not pending removal",
            ));
        }
        let outcome = match self.remove_checkout(command, &p, &slot).await {
            Ok(outcome) => outcome,
            Err(error) => {
                let policy = SecretPolicy::new(
                    self.inner
                        .secrets
                        .lock_recover()
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>(),
                );
                WorkspaceRemovalOutcome::Failed {
                    code: error.code.as_str().to_owned(),
                    message: policy.redact_bounded(&error.message, 1024),
                    failure_where: Some("workspace.remove".to_owned()),
                }
            }
        };
        let change = self.inner.store.write(|s, now| {
            s.settle_workspace_removal(&command.id, p.target_generation, outcome, now)
        })?;
        self.publish(&change.events);
        Ok(())
    }

    async fn remove_checkout(
        &self,
        command: &CoreCommand,
        p: &WorkspacePreparation,
        slot: &Slot,
    ) -> Result<WorkspaceRemovalOutcome> {
        let path = Path::new(&p.worktree_path);
        require_managed_cleanup_path(&self.inner.data_root, path)?;
        let git = WorkspaceGit::new()?;
        let missing = !path
            .try_exists()
            .map_err(|_| problem(ErrorCode::Busy, "Cannot access worktree"))?;
        let source_gone = missing && frozen_worktree_repository_absent(p)?;
        let retained = if source_gone {
            false
        } else if missing {
            git.prune(p).await?
        } else {
            if command.args["observe_missing"] == true {
                return Err(problem(ErrorCode::WorktreePresent, "Worktree is present"));
            }
            if self
                .inner
                .store
                .read(|s| s.has_open_git_sources_within(&p.worktree_path))?
            {
                return Err(problem(
                    ErrorCode::Busy,
                    "Workspace Git monitor is still running",
                ));
            }
            if let Some(expected) = command.args["expected_tip"].as_str()
                && git.task_result_head(p).await? != expected
            {
                return Err(problem(
                    ErrorCode::IdentityChanged,
                    "Worktree branch moved since preview",
                ));
            }
            git.save_changes(p).await?;
            let remove = git.prepare_remove(p, false).await?;
            self.run_owned(
                slot,
                remove,
                git_timeout(),
                WorkspaceProcessContext::new(p, &command.id, "workspace_remove", None),
            )
            .await?;
            true
        };
        Ok(WorkspaceRemovalOutcome::Removed {
            repo_common_dir: p.repo_common_dir.clone(),
            worktree_path: p.worktree_path.clone(),
            branch: p.requested_branch.clone(),
            branch_retained: retained,
            directory_absent_before_remove: missing,
            branch_absent_before_remove: !retained && !source_gone,
            reason: source_gone.then(|| "source_repository_absent".to_owned()),
        })
    }

    async fn reconcile_previous_processes(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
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
            return Ok(true);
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
        if store.read()?.get_workspace(agent)?.as_ref() != Some(preparation) {
            return Ok(false);
        }
        for samples in exits.chunks(PAGE_SIZE) {
            self.publish(&store.write(|s, now| {
                s.observe_workspace_processes(
                    agent,
                    generation,
                    &ProcessSnapshot {
                        samples: samples.to_vec(),
                        complete: false,
                    },
                    now,
                )
            })?);
        }
        Ok(true)
    }

    pub(crate) async fn recheck_removal_custody(&self, p: &WorkspacePreparation) -> Result<()> {
        self.reconcile_previous_processes(p).await?;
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
            after = page.last().map(|p| p.agent.clone());
            for p in page {
                if !self.reconcile_previous_processes(&p).await? {
                    continue;
                }
                if let Some(id) = p.removal_id()
                    && p.phase == WorkspacePhase::Removing
                {
                    if let Some(command) = self.inner.store.read(|s| s.get_command(id))? {
                        self.remove(&command).await?;
                    }
                } else if let Some(stop) = p.stop_command_id() {
                    self.cancel(stop).await?;
                } else {
                    forward.push(p.start_command_id);
                }
            }
        }
    }

    pub(crate) fn has_owned_processes(&self) -> bool {
        self.inner
            .slots
            .lock_recover()
            .values()
            .any(|slot| slot.strong_count() > 0)
    }

    pub(crate) fn close_startup_admission(&self) {
        self.inner.startup_closed.store(true, Ordering::SeqCst);
    }

    pub(crate) async fn stop_all(&self, force: bool) {
        if !force {
            return;
        }
        self.close_startup_admission();
        let slots: Vec<_> = self
            .inner
            .slots
            .lock_recover()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for slot in &slots {
            slot.cancel.send_replace(true);
        }
        let deadline = Instant::now() + CANCEL_TIME;
        for slot in slots {
            if timeout_at(deadline, slot.operation.lock()).await.is_err() {
                break;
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
            || !matches!(command.state, CommandState::Accepted | CommandState::Queued)
            || agent.generation.checked_add(1) != Some(preparation.target_generation)
        {
            return Err(problem(
                ErrorCode::StaleGeneration,
                "workspace no longer precedes its exact start",
            ));
        }
        Ok(Some((agent, preparation)))
    }

    async fn check_managed_worktree_acl(&self, preparation: &WorkspacePreparation) -> Result<()> {
        let path = Path::new(&preparation.worktree_path);
        require_managed_cleanup_path(&self.inner.data_root, path)?;
        #[cfg(windows)]
        match eliot_client::data_dir::validate_private_root(path) {
            Ok(()) => return Ok(()),
            Err(error) if eliot_client::data_dir::repairable_data_dir_acl(&error) => {}
            Err(error) => return Err(error),
        }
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
        let mut slots = self.inner.slots.lock_recover();
        let key = Key {
            agent: preparation.agent.clone(),
            target_generation: preparation.target_generation,
        };
        if let Some(slot) = slots.get(&key).and_then(Weak::upgrade) {
            return slot;
        }
        slots.retain(|_, slot| slot.strong_count() > 0);
        let slot = Arc::new(Slot {
            operation: AsyncMutex::new(()),
            cancel: watch::channel(false).0,
        });
        slots.insert(key, Arc::downgrade(&slot));
        slot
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
            if !matches!(start.state, CommandState::Accepted | CommandState::Queued)
                || matches!(
                    preparation.phase,
                    WorkspacePhase::Removing | WorkspacePhase::Removed
                )
            {
                return Ok(false);
            }
            preparation
        };
        let slot = self.slot(&preparation);
        if preparation.stop_command_id() != Some(stop_command_id) {
            let change = self.inner.store.write(|s, now| {
                s.request_workspace_cancel(
                    stop_command_id,
                    &preparation.start_command_id,
                    preparation.target_generation,
                    now,
                )
            })?;
            self.publish(&change.events);
        }
        slot.cancel.send_replace(true);
        let _operation = timeout_at(Instant::now() + CANCEL_TIME, slot.operation.lock())
            .await
            .map_err(|_| problem(ErrorCode::Busy, "Workspace process has not stopped"))?;
        if !self.reconcile_previous_processes(&preparation).await? {
            return Err(problem(
                ErrorCode::Busy,
                "Workspace process is still running",
            ));
        }
        let change = self.inner.store.write(|s, now| {
            s.settle_workspace_cancel(
                stop_command_id,
                &preparation.start_command_id,
                preparation.target_generation,
                now,
            )
        })?;
        self.publish(&change.events);
        Ok(true)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Run the prepared Git or setup process under cancellation"
    )]
    async fn run_owned(
        &self,
        slot: &Slot,
        command: Command,
        timeout: Duration,
        context: WorkspaceProcessContext,
    ) -> Result<()> {
        let mut cancellation = slot.cancel.subscribe();
        if *cancellation.borrow() || self.inner.startup_closed.load(Ordering::SeqCst) {
            return Err(problem(ErrorCode::Cancelled, "Workspace process stopped"));
        }
        self.inner
            .monitoring
            .prepare_workspace_process(&context)
            .await?;
        let mut child = match GitProcess::start(command, true, None) {
            Ok(child) => child,
            Err(error) => {
                let _ = self
                    .inner
                    .monitoring
                    .workspace_process_unavailable(&context)
                    .await;
                return Err(error);
            }
        };
        let observation = match child.observer.as_ref() {
            Some(observer) => self
                .inner
                .monitoring
                .attach_workspace_process(context.clone(), observer.clone())
                .await
                .ok(),
            None => None,
        };
        let capture = child
            .workspace(Instant::now() + timeout, Some(&mut cancellation))
            .await;
        if let Some(observation) = observation {
            self.inner
                .monitoring
                .finish_workspace_process(&observation)
                .await?;
        } else {
            self.inner
                .monitoring
                .workspace_process_unavailable(&context)
                .await?;
        }
        if capture.quiescence_class.is_some() {
            return Err(problem(ErrorCode::Busy, "Workspace process has not exited"));
        }
        let (status, _, stderr) = capture.result?;
        if !status.success() {
            let secrets: Vec<_> = self.inner.secrets.lock_recover().iter().cloned().collect();
            let details = SecretPolicy::new(secrets)
                .redact_bounded(String::from_utf8_lossy(&stderr).trim(), 1024);
            return Err(problem(
                ErrorCode::Failed,
                &format!("{} failed ({status}): {details}", context.role),
            ));
        }
        Ok(())
    }
}

fn git_timeout() -> Duration {
    Duration::from_secs(crate::config::external_timings().git_secs)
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
    crate::runtime_temp::apply_environment(&mut environment, runtime_temp);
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

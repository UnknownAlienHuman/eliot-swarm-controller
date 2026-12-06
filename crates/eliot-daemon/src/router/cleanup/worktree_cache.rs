//! Cache-only retention for managed worktrees.
use super::discovery::{
    TaggedWorktreeCache, WorktreeCacheWalk, measure_tagged_cache, prepare_tagged_cache,
};
use super::*;
use crate::workspace_git::{CacheGitCheck, WorkspaceGit};
use eliot_core::{AgentState, ExecutionScope, ProcessSnapshot, ProcessState, WorkspacePreparation};
use eliot_store::{Store, TaskWorkspaceCustodyRow};
use std::collections::BTreeSet;

const WORKSPACES_PER_SLICE: usize = 8;
const MAX_PLAN_SCANS: usize = 16;
const SCAN_BUDGET: Duration = Duration::from_secs(8);
const RETENTION_BUDGET: Duration = Duration::from_secs(45);

enum Workspace {
    Agent(Box<WorkspacePreparation>),
    Task(Box<TaskWorkspaceCustodyRow>),
}

impl Workspace {
    fn path(&self) -> Option<&str> {
        match self {
            Self::Agent(workspace) => Some(&workspace.worktree_path),
            Self::Task(row) => row
                .custody
                .preparation
                .as_ref()
                .map(|workspace| workspace.worktree_path.as_str()),
        }
    }

    fn scope(&self) -> ExecutionScope {
        match self {
            Self::Agent(workspace) => ExecutionScope::AgentGeneration {
                agent_id: workspace.agent.clone(),
                generation: workspace.target_generation,
            },
            Self::Task(row) => row.scope.execution_scope(),
        }
    }

    fn common_dir(&self) -> Option<&str> {
        match self {
            Self::Agent(workspace) => Some(&workspace.repo_common_dir),
            Self::Task(row) => row
                .custody
                .preparation
                .as_ref()
                .map(|workspace| workspace.repo_common_dir.as_str()),
        }
    }

    fn quiescent(&self, store: &Store, disk_pressure: bool) -> Result<bool> {
        match self {
            Self::Agent(workspace) if disk_pressure => {
                store.agent_cache_ready_for_disk_pressure(workspace, &cache_child_is_quiescent)
            }
            Self::Agent(workspace) => store.agent_cache_workspace_quiescent(workspace),
            Self::Task(row) => store.task_cache_workspace_quiescent(row),
        }
    }
}

struct CacheWorkspace {
    workspace: Workspace,
    root: PathBuf,
    identity: String,
    creation_identity: String,
}

struct CacheScan {
    binding: Arc<CacheWorkspace>,
    walk: WorktreeCacheWalk,
}

struct RankedCache {
    bytes: u64,
    binding: Arc<CacheWorkspace>,
    cache: TaggedWorktreeCache,
    git: Arc<CacheGitCheck>,
}

#[derive(Default)]
pub(super) struct CachePass {
    agent_after: Option<String>,
    task_after: Option<(String, i64, String)>,
    agents_done: bool,
    active: Option<CacheScan>,
}

impl CachePass {
    fn next_workspace(
        &mut self,
        store: &Store,
        project: Option<&str>,
    ) -> Result<Option<Workspace>> {
        if !self.agents_done {
            let (rows, _, _) = store.list_managed_workspaces(self.agent_after.as_deref(), 1)?;
            if let Some(row) = rows.into_iter().next() {
                self.agent_after = Some(row.agent.clone());
                return Ok(Some(Workspace::Agent(Box::new(row))));
            }
            self.agents_done = true;
        }
        let after = self
            .task_after
            .as_ref()
            .map(|(task, generation, attempt)| (task.as_str(), *generation, attempt.as_str()));
        let Some(row) = store
            .task_cache_workspace_page(after, project, 1)?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        self.task_after = Some((
            row.scope.task.clone(),
            row.scope.r#gen,
            row.scope.attempt_id.clone(),
        ));
        Ok(Some(Workspace::Task(Box::new(row))))
    }
}

pub(super) struct ParkedCachePass {
    binding: String,
    saved_at: Instant,
    pass: CachePass,
}

impl Router {
    pub(super) async fn cache_plan_page(
        &self,
        token: Option<&str>,
        binding: &str,
        project: Option<&str>,
    ) -> Result<(Vec<CleanupWorktreeCache>, Option<String>)> {
        let mut pass = match token {
            Some(token) => {
                let mut state = self.inner.automatic_cleanup.lock_recover();
                if !state.cache_plans.get(token).is_some_and(|saved| {
                    saved.binding == binding && saved.saved_at.elapsed() < Duration::from_secs(300)
                }) {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "worktree cache plan expired",
                    ));
                }
                state.cache_plans.remove(token).unwrap().pass
            }
            None => CachePass::default(),
        };
        let (items, done) = self.run_cache_slice(&mut pass, project, false).await?;
        let next = if done {
            None
        } else {
            let token = ulid::Ulid::generate().to_string();
            let mut state = self.inner.automatic_cleanup.lock_recover();
            if state.cache_plans.len() >= MAX_PLAN_SCANS
                && let Some(oldest) = state
                    .cache_plans
                    .iter()
                    .min_by_key(|(_, saved)| saved.saved_at)
                    .map(|(id, _)| id.clone())
            {
                state.cache_plans.remove(&oldest);
            }
            state.cache_plans.insert(
                token.clone(),
                ParkedCachePass {
                    binding: binding.to_owned(),
                    saved_at: Instant::now(),
                    pass,
                },
            );
            Some(token)
        };
        Ok((items, next))
    }

    pub(super) async fn sweep_worktree_caches(&self) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        let mut pass = std::mem::take(&mut self.inner.automatic_cleanup.lock_recover().cache_pass);
        let result = self.run_cache_slice(&mut pass, None, true).await;
        if !result.as_ref().is_ok_and(|(_, done)| *done) {
            self.inner.automatic_cleanup.lock_recover().cache_pass = pass;
        }
        let (items, _) = result?;
        self.record_cache_reclaim(items).await
    }

    pub(in crate::router) async fn reclaim_caches_for_disk_reserve(
        &self,
        volume: u64,
        reserve: u64,
    ) -> Result<()> {
        let pressure = Arc::clone(&self.inner.automatic_cleanup.lock_recover().cache_pressure);
        let _pass = pressure.lock().await;
        let root = self.inner.data_root.join("worktrees");
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
            || crate::platform::windows::disk_volume_serial(&root).ok() != Some(volume)
            || crate::platform::disk_space(&root)?.0 >= reserve
        {
            return Ok(());
        }
        let deadline = Instant::now() + SCAN_BUDGET;
        let mut candidates = Vec::new();
        let mut after = None;
        while Instant::now() < deadline {
            let (rows, _, more) = self
                .inner
                .store
                .lock()
                .await
                .list_managed_workspaces(after.as_deref(), WORKSPACES_PER_SLICE)?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().map(|row| row.agent.clone());
            for row in rows {
                if Instant::now() >= deadline {
                    break;
                }
                if !self
                    .inner
                    .store
                    .lock()
                    .await
                    .agent_cache_ready_for_disk_pressure(&row, &cache_child_is_quiescent)?
                {
                    continue;
                }
                let Some(scan) = self
                    .start_cache_scan(Workspace::Agent(Box::new(row)))
                    .await?
                else {
                    continue;
                };
                if crate::platform::windows::disk_volume_serial(&scan.binding.root).ok()
                    != Some(volume)
                {
                    continue;
                }
                self.rank_cache_scan(scan, deadline, &mut candidates)
                    .await?;
            }
            if !more {
                break;
            }
        }
        candidates.sort_unstable_by(|a, b| {
            b.bytes
                .cmp(&a.bytes)
                .then_with(|| a.cache.path.cmp(&b.cache.path))
        });
        let policy = self.secret_policy_snapshot();
        let deadline = Instant::now() + RETENTION_BUDGET;
        let mut items = Vec::new();
        for candidate in candidates {
            if Instant::now() >= deadline
                || !crate::platform::disk_space(&root).is_ok_and(|(free, _)| free < reserve)
            {
                break;
            }
            let path = policy.redact_bounded(&candidate.cache.path.to_string_lossy(), 4096);
            let (bytes, error) = match self
                .reclaim_cache(
                    &candidate.binding,
                    candidate.cache,
                    candidate.git,
                    deadline,
                    Some(reserve),
                )
                .await
            {
                Ok(Some(result)) => result,
                Ok(None) => continue,
                Err(error) => (0, Some(error)),
            };
            if let Some(error) = error {
                crate::logging::record(
                    &policy,
                    "daemon.worktree_cache_cleanup_failed",
                    &[("cache", &path)],
                    Some(&error),
                );
                if bytes == 0 {
                    continue;
                }
            }
            items.push(CleanupWorktreeCache {
                owner: candidate.binding.workspace.scope(),
                worktree: policy.redact_bounded(&candidate.binding.root.to_string_lossy(), 4096),
                path,
                bytes: Some(bytes),
            });
        }
        self.record_cache_reclaim(items).await
    }

    async fn rank_cache_scan(
        &self,
        mut scan: CacheScan,
        deadline: Instant,
        candidates: &mut Vec<RankedCache>,
    ) -> Result<()> {
        while Instant::now() < deadline {
            let Some((updated, caches, finished)) = advance_cache_scan(scan, deadline).await?
            else {
                break;
            };
            scan = updated;
            if let Some((caches, git)) = self
                .screen_cache_targets(&scan.binding, caches, deadline)
                .await
            {
                let binding = Arc::clone(&scan.binding);
                let measured = tokio::task::spawn_blocking(move || {
                    caches
                        .into_iter()
                        .filter_map(|cache| {
                            let bytes = measure_tagged_cache(
                                &binding.root,
                                &binding.identity,
                                &cache,
                                deadline,
                            )
                            .ok()?;
                            Some(RankedCache {
                                bytes,
                                binding: Arc::clone(&binding),
                                cache,
                                git: Arc::clone(&git),
                            })
                        })
                        .collect::<Vec<_>>()
                })
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Internal, "worktree cache size did not settle")
                })?;
                candidates.extend(measured);
            }
            if finished {
                break;
            }
        }
        Ok(())
    }

    async fn record_cache_reclaim(&self, items: Vec<CleanupWorktreeCache>) -> Result<()> {
        if !items.is_empty() {
            let mut store = self.inner.store.lock().await;
            let event = store.record_automatic_cleanup(
                json!({
                    "plan_id": ulid::Ulid::generate().to_string(),
                    "worktree_caches": items,
                    "items": [],
                    "reclaimed_bytes": items.iter().filter_map(|item| item.bytes).sum::<u64>(),
                }),
                now_ms(),
            )?;
            self.publish_locked(&[event]);
        }
        Ok(())
    }

    async fn start_cache_scan(&self, workspace: Workspace) -> Result<Option<CacheScan>> {
        let Some(source) = workspace.path() else {
            return Ok(None);
        };
        let scope = workspace.scope();
        let Some(creation_identity) = self
            .inner
            .store
            .lock()
            .await
            .worktree_cache_identity(&scope, source)?
        else {
            return Ok(None);
        };
        let Ok(binding) = CleanupPath::open(Path::new(source)) else {
            return Ok(None);
        };
        if !matches!(
            binding.creation_identity(),
            Ok(ref current) if current == &creation_identity
        ) || !matches!(
            binding.in_root(&self.inner.data_root.join("worktrees")),
            Ok(true)
        ) {
            return Ok(None);
        }
        let root = binding.path().to_path_buf();
        let Ok(identity) = directory_identity(&root) else {
            return Ok(None);
        };
        if binding.require_identity(&identity).is_err() {
            return Ok(None);
        }
        Ok(Some(CacheScan {
            walk: WorktreeCacheWalk::new(root.clone()),
            binding: Arc::new(CacheWorkspace {
                workspace,
                root,
                identity,
                creation_identity,
            }),
        }))
    }

    async fn run_cache_slice(
        &self,
        pass: &mut CachePass,
        project: Option<&str>,
        reclaim: bool,
    ) -> Result<(Vec<CleanupWorktreeCache>, bool)> {
        let deadline = Instant::now() + SCAN_BUDGET;
        for _ in 0..WORKSPACES_PER_SLICE {
            if Instant::now() >= deadline {
                break;
            }
            let scan = match pass.active.take() {
                Some(scan) => scan,
                None => {
                    let workspace = {
                        let store = self.inner.store.lock().await;
                        pass.next_workspace(&store, project)?
                    };
                    let Some(workspace) = workspace else {
                        return Ok((Vec::new(), true));
                    };
                    if let Workspace::Agent(row) = &workspace
                        && project.is_some_and(|project| project != row.project)
                    {
                        continue;
                    }
                    let Some(scan) = self.start_cache_scan(workspace).await? else {
                        continue;
                    };
                    scan
                }
            };
            if !scan
                .binding
                .workspace
                .quiescent(&*self.inner.store.lock().await, false)?
            {
                continue;
            }
            let Some((updated, caches, finished)) = advance_cache_scan(scan, deadline).await?
            else {
                continue;
            };
            let items = self.cache_items(&updated.binding, caches, reclaim).await?;
            if !finished {
                pass.active = Some(updated);
            }
            if !items.is_empty() || !finished {
                return Ok((items, false));
            }
        }
        Ok((Vec::new(), false))
    }

    async fn screen_cache_targets(
        &self,
        workspace: &CacheWorkspace,
        caches: Vec<TaggedWorktreeCache>,
        deadline: Instant,
    ) -> Option<(Vec<TaggedWorktreeCache>, Arc<CacheGitCheck>)> {
        if caches.is_empty() {
            return None;
        }
        let mut eligible = caches
            .iter()
            .map(|cache| cache.path.clone())
            .collect::<BTreeSet<_>>();
        let common_dir = workspace.workspace.common_dir()?;
        let git_check = async {
            WorkspaceGit::new()?
                .screen_cache_directories(&workspace.root, common_dir, &mut eligible, deadline)
                .await
        };
        match git_check.await {
            Ok(check) => Some((
                caches
                    .into_iter()
                    .filter(|cache| eligible.contains(&cache.path))
                    .collect(),
                Arc::new(check),
            )),
            Err(error) => {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.worktree_cache_git_unverified",
                    &[],
                    Some(&error),
                );
                None
            }
        }
    }

    async fn cache_items(
        &self,
        scan: &CacheWorkspace,
        caches: Vec<TaggedWorktreeCache>,
        reclaim: bool,
    ) -> Result<Vec<CleanupWorktreeCache>> {
        let deadline = Instant::now()
            + if reclaim {
                RETENTION_BUDGET
            } else {
                SCAN_BUDGET
            };
        let Some((caches, git_check)) = self.screen_cache_targets(scan, caches, deadline).await
        else {
            return Ok(Vec::new());
        };
        let policy = self.secret_policy_snapshot();
        let mut items = Vec::new();
        for cache in caches {
            let path = cache.path.to_string_lossy().into_owned();
            let bytes = if reclaim {
                if Instant::now() >= deadline {
                    break;
                }
                let (bytes, error) = match self
                    .reclaim_cache(scan, cache, Arc::clone(&git_check), deadline, None)
                    .await
                {
                    Ok(Some(result)) => result,
                    Ok(None) => continue,
                    Err(error) => (0, Some(error)),
                };
                if let Some(error) = error {
                    crate::logging::record(
                        &policy,
                        "daemon.worktree_cache_cleanup_failed",
                        &[("cache", &path)],
                        Some(&error),
                    );
                    if bytes == 0 {
                        continue;
                    }
                }
                Some(bytes)
            } else {
                let root = scan.root.clone();
                let identity = scan.identity.clone();
                tokio::task::spawn_blocking(move || {
                    measure_tagged_cache(&root, &identity, &cache, deadline).ok()
                })
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Internal, "worktree cache size did not settle")
                })?
            };
            items.push(CleanupWorktreeCache {
                owner: scan.workspace.scope(),
                worktree: policy.redact_bounded(&scan.root.to_string_lossy(), 4096),
                path: policy.redact_bounded(&path, 4096),
                bytes,
            });
        }
        if !reclaim && git_check.confirm().is_err() {
            return Ok(Vec::new());
        }
        Ok(items)
    }

    async fn reclaim_cache(
        &self,
        scan: &CacheWorkspace,
        cache: TaggedWorktreeCache,
        git_check: Arc<CacheGitCheck>,
        deadline: Instant,
        reserve: Option<u64>,
    ) -> Result<Option<(u64, Option<Error>)>> {
        let Some(path) = scan.workspace.path() else {
            return Ok(None);
        };
        let binding = CleanupPath::open(Path::new(path))?;
        if !matches!(
            binding.creation_identity(),
            Ok(ref current) if current == &scan.creation_identity
        ) {
            return Ok(None);
        }
        let (reservation, live_agent) = {
            let store = self.inner.store.lock().await;
            self.check_cleanup_worker_shutdown()?;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
                || !scan.workspace.quiescent(&store, reserve.is_some())?
            {
                return Ok(None);
            }
            let live_agent = match &scan.workspace {
                Workspace::Agent(workspace) if reserve.is_some() => store
                    .get_agent(&workspace.agent)?
                    .filter(|agent| agent.state == AgentState::Idle)
                    .map(|agent| (agent.id, agent.generation)),
                _ => None,
            };
            let Some(reservation) = store.reserve_worktree_cache(
                path,
                &scan.workspace.scope(),
                &scan.creation_identity,
            )?
            else {
                return Ok(None);
            };
            (reservation, live_agent)
        };
        let root = scan.root.clone();
        let identity = scan.identity.clone();
        let creation_identity = scan.creation_identity.clone();
        let router = self.clone();
        tokio::task::spawn_blocking(move || {
            let family_is_idle = || -> Result<bool> {
                let Some((agent, generation)) = &live_agent else {
                    return Ok(true);
                };
                Ok(router
                    .inner
                    .monitoring
                    .fresh_agent_job(agent, *generation)?
                    .is_some_and(idle_cache_job))
            };
            let result = (|| {
                router.check_cleanup_worker_shutdown()?;
                if !family_is_idle()? {
                    return Ok(None);
                }
                git_check.require_creation_identity(&creation_identity)?;
                let prepared = prepare_tagged_cache(&root, &identity, &cache, deadline)?;
                let _git_locks = git_check.lock_for_removal()?;
                router.check_cleanup_worker_shutdown()?;
                if let Some(reserve) = reserve
                    && crate::platform::disk_space(&root)?.0 >= reserve
                {
                    return Ok(None);
                }
                if !family_is_idle()? {
                    return Ok(None);
                }
                Ok(Some(match prepared.remove() {
                    Ok(bytes) => (bytes, None),
                    Err((error, bytes)) => (bytes, Some(*error)),
                }))
            })();
            drop(reservation);
            router.signal_progress();
            result
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "worktree cache removal did not settle"))?
    }
}

async fn advance_cache_scan(
    mut scan: CacheScan,
    deadline: Instant,
) -> Result<Option<(CacheScan, Vec<TaggedWorktreeCache>, bool)>> {
    tokio::task::spawn_blocking(move || {
        let (caches, finished) = scan.walk.advance(&scan.binding.identity, deadline).ok()?;
        Some((scan, caches, finished))
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Internal, "worktree cache scan did not settle"))
}

fn cache_child_is_quiescent(pid: u32, birth: u64) -> bool {
    matches!(
        crate::platform::windows::recorded_process_alive_with_snapshot(pid, birth),
        Ok(false)
    ) || is_system_console(pid, birth)
}

fn idle_cache_job(snapshot: ProcessSnapshot) -> bool {
    if !snapshot.complete {
        return false;
    }
    let mut harness = false;
    let mut supervisor = false;
    for sample in snapshot.samples {
        let record = sample.record;
        if record.state != ProcessState::Running {
            return false;
        }
        match record.role.as_str() {
            "harness" if !harness => harness = true,
            "plugin" if !supervisor => supervisor = true,
            "child" if is_system_console(record.identity.pid, record.identity.start_time) => {}
            _ => return false,
        }
    }
    harness && supervisor
}

fn is_system_console(pid: u32, birth: u64) -> bool {
    use crate::platform::windows::recorded_process_image;
    // Windows' console broker persists while a native session is idle.
    // Verify the process birth and exact system image before excluding it.
    std::env::var_os("SystemRoot").is_some_and(|system_root| {
        let console = PathBuf::from(system_root)
            .join("System32")
            .join("conhost.exe");
        recorded_process_image(pid, birth).is_ok_and(|image| {
            eliot_core::workspace_path_key(&image.to_string_lossy())
                == eliot_core::workspace_path_key(&console.to_string_lossy())
        })
    })
}

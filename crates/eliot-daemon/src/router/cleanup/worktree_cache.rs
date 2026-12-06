//! Cache-only retention for managed worktrees.
use super::discovery::{
    TaggedWorktreeCache, WorktreeCacheWalk, measure_tagged_cache, prepare_tagged_cache,
};
use super::*;
use crate::workspace_git::{CacheGitCheck, WorkspaceGit};
use eliot_core::{ExecutionScope, WorkspacePreparation};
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

    fn quiescent(&self, store: &Store) -> Result<bool> {
        match self {
            Self::Agent(workspace) => store.agent_cache_workspace_quiescent(workspace),
            Self::Task(row) => store.task_cache_workspace_quiescent(row),
        }
    }
}

struct CacheScan {
    workspace: Workspace,
    root: PathBuf,
    identity: String,
    creation_identity: String,
    walk: WorktreeCacheWalk,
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
        #[cfg(target_os = "linux")]
        if self
            .inner
            .automatic_cleanup
            .lock_recover()
            .cache_upgrade_boot
            || !crate::platform::unix::supervisor::cache_lock_recovery_supported()
        {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        let mut recovered = self.recover_worktree_cache_stages().await?;
        let mut pass = std::mem::take(&mut self.inner.automatic_cleanup.lock_recover().cache_pass);
        let result = self.run_cache_slice(&mut pass, None, true).await;
        if !result.as_ref().is_ok_and(|(_, done)| *done) {
            self.inner.automatic_cleanup.lock_recover().cache_pass = pass;
        }
        let (items, _) = result?;
        #[cfg(target_os = "linux")]
        let items = {
            recovered.extend(items);
            recovered
        };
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

    #[cfg(target_os = "linux")]
    async fn recover_worktree_cache_stages(&self) -> Result<Vec<CleanupWorktreeCache>> {
        let worktrees = self.inner.data_root.join("worktrees");
        let router = self.clone();
        let recovered = tokio::task::spawn_blocking(move || {
            router.check_cleanup_worker_shutdown()?;
            super::discovery::recover_tagged_cache_stages(
                &worktrees,
                (Instant::now() + RETENTION_BUDGET).into_std(),
            )
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "cache stage recovery did not settle"))??;
        let policy = self.secret_policy_snapshot();
        Ok(recovered
            .into_iter()
            .filter_map(|stage| {
                let path = policy.redact_bounded(&stage.path.to_string_lossy(), 4096);
                if let Some(error) = stage.error {
                    crate::logging::record(
                        &policy,
                        "daemon.worktree_cache_recovery_retained",
                        &[("cache", &path)],
                        Some(&error),
                    );
                }
                let owner = stage.owner.filter(|_| stage.bytes != 0)?;
                Some(CleanupWorktreeCache {
                    owner,
                    worktree: policy.redact_bounded(&stage.worktree.to_string_lossy(), 4096),
                    path,
                    bytes: Some(stage.bytes),
                })
            })
            .collect())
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
            let mut scan = match pass.active.take() {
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
                    let Some(source) = workspace.path() else {
                        continue;
                    };
                    let scope = workspace.scope();
                    let creation_identity = {
                        let store = self.inner.store.lock().await;
                        let Some(identity) = store.worktree_cache_identity(&scope, source)? else {
                            continue;
                        };
                        identity
                    };
                    let Ok(binding) = CleanupPath::open(Path::new(source)) else {
                        continue;
                    };
                    if !matches!(
                        binding.creation_identity(),
                        Ok(ref current) if current == &creation_identity
                    ) {
                        continue;
                    }
                    if !matches!(
                        binding.in_root(&self.inner.data_root.join("worktrees")),
                        Ok(true)
                    ) {
                        continue;
                    }
                    let root = binding.path().to_path_buf();
                    let Ok(identity) = directory_identity(&root) else {
                        continue;
                    };
                    if binding.require_identity(&identity).is_err() {
                        continue;
                    }
                    #[cfg(target_os = "linux")]
                    if reclaim && let Some(common) = workspace.common_dir() {
                        let root_path = root.clone();
                        let common = common.to_owned();
                        let expected = creation_identity.clone();
                        let recovery = tokio::task::spawn_blocking(move || {
                            let checkout = crate::workspace_git::DiffCheckout::open(
                                &root_path.to_string_lossy(),
                                Some(&common),
                            )?;
                            if checkout.root.creation_identity()? == expected {
                                checkout.recover_cache_metadata_locks()?;
                            }
                            Ok::<(), Error>(())
                        })
                        .await
                        .map_err(|_| {
                            Error::new(ErrorCode::Internal, "Git lock recovery did not settle")
                        })?;
                        if let Err(error) = recovery {
                            crate::logging::record(
                                &self.secret_policy_snapshot(),
                                "daemon.worktree_cache_lock_recovery_failed",
                                &[],
                                Some(&error),
                            );
                        }
                    }
                    CacheScan {
                        workspace,
                        root: root.clone(),
                        identity,
                        creation_identity,
                        walk: WorktreeCacheWalk::new(root),
                    }
                }
            };
            if !scan.workspace.quiescent(&*self.inner.store.lock().await)? {
                continue;
            }
            let (updated, result) = tokio::task::spawn_blocking(move || {
                let result = scan.walk.advance(&scan.identity, deadline);
                (scan, result)
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "worktree cache scan did not settle"))?;
            let Ok((caches, finished)) = result else {
                continue;
            };
            let items = self.cache_items(&updated, caches, reclaim).await?;
            if !finished {
                pass.active = Some(updated);
            }
            if !items.is_empty() || !finished {
                return Ok((items, false));
            }
        }
        Ok((Vec::new(), false))
    }

    async fn cache_items(
        &self,
        scan: &CacheScan,
        caches: Vec<TaggedWorktreeCache>,
        reclaim: bool,
    ) -> Result<Vec<CleanupWorktreeCache>> {
        if caches.is_empty() {
            return Ok(Vec::new());
        }
        let deadline = Instant::now()
            + if reclaim {
                RETENTION_BUDGET
            } else {
                SCAN_BUDGET
            };
        let policy = self.secret_policy_snapshot();
        let mut eligible = caches
            .iter()
            .map(|cache| cache.path.clone())
            .collect::<BTreeSet<_>>();
        let Some(common_dir) = scan.workspace.common_dir() else {
            return Ok(Vec::new());
        };
        let git_check = async {
            WorkspaceGit::new()?
                .screen_cache_directories(&scan.root, common_dir, &mut eligible, deadline)
                .await
        };
        let git_check = match git_check.await {
            Ok(check) => Arc::new(check),
            Err(error) => {
                crate::logging::record(
                    &policy,
                    "daemon.worktree_cache_git_unverified",
                    &[],
                    Some(&error),
                );
                return Ok(Vec::new());
            }
        };
        let mut items = Vec::new();
        for cache in caches
            .into_iter()
            .filter(|cache| eligible.contains(&cache.path))
        {
            let path = cache.path.to_string_lossy().into_owned();
            let bytes = if reclaim {
                if Instant::now() >= deadline {
                    break;
                }
                let (bytes, error) = match self
                    .reclaim_cache(scan, cache, Arc::clone(&git_check), deadline)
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
        scan: &CacheScan,
        cache: TaggedWorktreeCache,
        git_check: Arc<CacheGitCheck>,
        deadline: Instant,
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
        let reservation = {
            let store = self.inner.store.lock().await;
            self.check_cleanup_worker_shutdown()?;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
                || !scan.workspace.quiescent(&store)?
            {
                return Ok(None);
            }
            let Some(reservation) = store.reserve_worktree_cache(
                path,
                &scan.workspace.scope(),
                &scan.creation_identity,
            )?
            else {
                return Ok(None);
            };
            reservation
        };
        let root = scan.root.clone();
        let identity = scan.identity.clone();
        let creation_identity = scan.creation_identity.clone();
        let router = self.clone();
        #[cfg(target_os = "linux")]
        let owner = scan.workspace.scope();
        tokio::task::spawn_blocking(move || {
            let _reservation = reservation;
            router.check_cleanup_worker_shutdown()?;
            git_check.require_creation_identity(&creation_identity)?;
            let prepared = prepare_tagged_cache(&root, &identity, &cache, deadline)?;
            let _git_locks = git_check.lock_for_removal()?;
            router.check_cleanup_worker_shutdown()?;
            #[cfg(target_os = "linux")]
            let removed = prepared.remove(&router.inner.data_root.join("worktrees"), owner);
            #[cfg(not(target_os = "linux"))]
            let removed = prepared.remove();
            Ok(Some(match removed {
                Ok(bytes) => (bytes, None),
                Err((error, bytes)) => (bytes, Some(*error)),
            }))
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "worktree cache removal did not settle"))?
    }
}

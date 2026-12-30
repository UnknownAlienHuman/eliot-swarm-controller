//! Preview live, finished work. Apply reads the same sources, never a saved list.
use super::*;
use crate::platform::script_file::{cleanup::remove_dir_all, measurement::DirectoryWalk};
use eliot_core::{ErrorCode, api::*};
use futures_util::StreamExt as _;
use std::path::{Path, PathBuf};

mod apply;
mod automatic;
mod delete;
mod inventory;
mod native;
mod projects;
mod worktrees;

pub(super) use automatic::AutomaticCleanupState;
pub(crate) use inventory::agent_artifact_root;
pub(super) use inventory::{private_chat_root, swarm_preparation_failure};
pub(super) use native::needs_owner_native_subtree;
pub(crate) use worktrees::WorktreeWait;

fn cleanup_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode cleanup response"))
}

fn artifact(
    agent: &Agent,
    generation: i64,
    path: &Path,
    kind: ArtifactKind,
    purpose: &str,
) -> ArtifactView {
    let path = path.to_string_lossy().into_owned();
    ArtifactView {
        id: eliot_core::task_revision_digest(
            format!("{}:{generation}:{path}", agent.id).as_bytes(),
        ),
        agent: agent.id.clone(),
        generation,
        project: agent.project.clone(),
        tree: vec![],
        path,
        kind,
        purpose: purpose.into(),
        identity: String::new(),
        created_at: agent.created_at,
        expires_at: None,
        state: "available".into(),
        git: None,
    }
}

fn io_error(e: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, e.to_string())
}

impl Router {
    fn check_cleanup_worker_shutdown(&self) -> Result<()> {
        if self.is_force_requested() {
            return Err(Error::new(ErrorCode::Interrupted, "cleanup interrupted"));
        }
        Ok(())
    }

    pub(in crate::router) async fn recover_custody_pages<
        K: Default + Copy + Send + 'static,
        F: Future<Output = ()>,
    >(
        &self,
        shutdown: &tokio::sync::watch::Receiver<bool>,
        page: impl Fn(&eliot_store::Store, K, usize) -> Result<Vec<(K, String)>> + Copy + Send + 'static,
        recover: impl Fn(String) -> F,
    ) -> Result<()> {
        let mut after = K::default();
        let mut pending = futures_util::stream::FuturesUnordered::new();
        while !*shutdown.borrow() {
            let next = self.read_snapshot(move |store| page(store, after, PAGE_MAX));
            tokio::pin!(next);
            let rows = loop {
                tokio::select! {
                    rows = &mut next => break rows?,
                    _ = pending.next(), if !pending.is_empty() => {}
                }
            };
            let Some((last, _)) = rows.last() else { break };
            after = *last;
            for (_, id) in rows {
                if *shutdown.borrow() {
                    break;
                }
                pending.push(recover(id));
            }
        }
        while pending.next().await.is_some() {}
        Ok(())
    }

    pub(super) async fn artifact_register(
        &self,
        params: RpcParams<'_, ArtifactRegisterRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ArtifactView>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "artifact.register",
                ArtifactRegisterRequest::validate,
            )
        })?;
        let Principal::Agent { id, generation } = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only Agents register artifacts",
            ));
        };
        let agent = self
            .inner
            .store
            .read(|s| s.get_agent(id))?
            .filter(|a| a.generation == *generation)
            .ok_or_else(|| Error::new(ErrorCode::StaleGeneration, "agent changed"))?;
        let root = agent_artifact_root(&self.inner.data_root, id, *generation)?
            .canonicalize()
            .map_err(io_error)?;
        let path = Path::new(&request.path).canonicalize().map_err(io_error)?;
        if !path.is_dir() || path == root || !path.starts_with(&root) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "use a directory inside ELIOT_ARTIFACT_ROOT",
            ));
        }
        let mut item = artifact(&agent, *generation, &path, request.kind, &request.purpose);
        item.expires_at = request.expires_at;
        if let Some(expiry) = request.expires_at {
            let marker = root.join(".swarm-expiry");
            let mut file = std::fs::File::options()
                .create_new(true)
                .write(true)
                .open(&marker);
            if file
                .as_ref()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::AlreadyExists)
            {
                let previous = std::fs::read_to_string(&marker).map_err(io_error)?;
                if previous.parse::<i64>().unwrap_or(0) >= expiry {
                    return cleanup_reply(item);
                }
                std::fs::remove_file(&marker).map_err(io_error)?;
                file = std::fs::File::create_new(marker);
            }
            use std::io::Write;
            write!(file.map_err(io_error)?, "{expiry}").map_err(io_error)?;
        }
        cleanup_reply(item)
    }

    async fn finished_items(
        &self,
        principal: &Principal,
        project: Option<&str>,
        cutoff: Option<i64>,
        measure: bool,
    ) -> Result<Vec<CleanupCandidate>> {
        let data = self.inner.data_root.clone();
        let config = crate::config::load_daemon_config(&data)?;
        let root = config
            .artifact_roots
            .first()
            .map(PathBuf::from)
            .unwrap_or_else(|| data.join("artifacts"));
        let global = matches!(principal, Principal::Owner) && project.is_none();
        let project = project.map(str::to_owned);
        let caller = match principal {
            Principal::Owner => None,
            Principal::Agent { id, generation } => Some((id.clone(), *generation)),
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "cleanup requires an Agent or Owner",
                ));
            }
        };
        let mut items = self
            .read_snapshot(move |s| {
                let mut items = Vec::new();
                let caller = caller
                    .map(|(id, generation)| {
                        s.get_agent(&id)?
                            .filter(|a| a.generation == generation)
                            .ok_or_else(|| Error::new(ErrorCode::StaleGeneration, "agent changed"))
                    })
                    .transpose()?;
                let mut scope = HashSet::new();
                if let Some(caller) = &caller {
                    scope.insert(caller.id.clone());
                }
                let mut after = None;
                loop {
                    let (agents, more) = s.list_agents(after.as_deref(), PAGE_MAX)?;
                    let Some(last) = agents.last() else { break };
                    after = Some(last.id.clone());
                    for agent in agents {
                        if let Some(caller) = &caller {
                            if !agent.parent.as_ref().is_some_and(|p| scope.contains(p))
                                || !s.agent_in_scope(caller, &agent.id)?
                            {
                                continue;
                            }
                            scope.insert(agent.id.clone());
                        }
                        if !agent.is_terminal()
                            || agent.active_turn.is_some()
                            || project.as_ref().is_some_and(|p| p != &agent.project)
                        {
                            continue;
                        }
                        if cutoff.is_some_and(|t| agent.updated_at >= t) {
                            continue;
                        }
                        if let Some(w) = s.get_workspace(&agent.id)?
                            && matches!(w.phase, WorkspacePhase::Ready | WorkspacePhase::Failed)
                        {
                            let a = artifact(
                                &agent,
                                agent.generation,
                                Path::new(&w.worktree_path),
                                ArtifactKind::Worktree,
                                "Managed worktree",
                            );
                            let refusal = if !measure && w.marker().result["code"] == "dirty" {
                                Some(Error::new(ErrorCode::Dirty, "uncommitted changes"))
                            } else {
                                s.workspace_removal_eligibility(&agent.id, now_ms()).err()
                            };
                            items.push(CleanupCandidate {
                                artifact: a,
                                bytes: None,
                                verdict: if refusal.is_some() { "keep" } else { "safe" }.into(),
                                reason: refusal
                                    .as_ref()
                                    .map_or("worktree", |e| e.code.as_str())
                                    .to_owned(),
                                detail: refusal.map(|e| *e.message),
                            });
                        }
                        if !matches!(agent.state, AgentState::Stopped | AgentState::Failed)
                            || !s.runtime_temp_unused(&format!(
                                "{}-{}",
                                agent.id, agent.generation
                            ))?
                        {
                            continue;
                        }
                        for generation in 1..=agent.generation {
                            let path = root.join(format!("{}-{generation}", agent.id));
                            let Ok(meta) = path.symlink_metadata() else {
                                continue;
                            };
                            if !meta.is_dir() || meta.is_symlink() {
                                continue;
                            }
                            let mut a = artifact(
                                &agent,
                                generation,
                                &path,
                                ArtifactKind::Temp,
                                "Agent temporary files",
                            );
                            if let Ok(time) = meta.modified().and_then(|t| {
                                t.duration_since(std::time::UNIX_EPOCH)
                                    .map_err(std::io::Error::other)
                            }) {
                                a.created_at = time.as_millis() as i64;
                            }
                            if cutoff.is_some_and(|t| a.created_at >= t) {
                                continue;
                            }
                            a.expires_at = std::fs::read_to_string(path.join(".swarm-expiry"))
                                .ok()
                                .and_then(|v| v.parse().ok());
                            if a.expires_at.is_some_and(|t| t > now_ms()) {
                                continue;
                            }
                            items.push(CleanupCandidate {
                                artifact: a,
                                bytes: None,
                                verdict: "safe".into(),
                                reason: "finished".into(),
                                detail: None,
                            });
                        }
                    }
                    if !more {
                        break;
                    }
                }
                Ok(items)
            })
            .await?;
        if global {
            for (key, path) in self.idle_check_targets(cutoff)? {
                let artifact = ArtifactView {
                    id: format!("cargo:{key}"),
                    agent: String::new(),
                    generation: 0,
                    project: String::new(),
                    tree: Vec::new(),
                    path: path.to_string_lossy().into_owned(),
                    kind: ArtifactKind::Build,
                    purpose: "Cargo check cache".into(),
                    identity: key,
                    created_at: 0,
                    expires_at: None,
                    state: "available".into(),
                    git: None,
                };
                items.push(CleanupCandidate {
                    artifact,
                    verdict: "safe".into(),
                    bytes: None,
                    reason: "idle".into(),
                    detail: None,
                });
            }
        }
        if measure {
            items = tokio::task::spawn_blocking(move || {
                for item in &mut items {
                    item.bytes = DirectoryWalk::new(PathBuf::from(&item.artifact.path))
                        .advance(None, 500_000)
                        .ok()
                        .flatten();
                }
                items
            })
            .await
            .map_err(|e| Error::new(ErrorCode::Internal, e.to_string()))?;
        }
        Ok(items)
    }

    async fn free_item(&self, a: &ArtifactView) -> Result<()> {
        if a.kind == ArtifactKind::ProjectRegistration {
            return self.remove_project(a).await;
        }
        if a.kind == ArtifactKind::Build {
            return self.remove_check_target(&a.identity).await;
        }
        if a.kind == ArtifactKind::Worktree {
            return self.remove_worktree(&a.agent, a.generation, false).await;
        }
        let root = agent_artifact_root(&self.inner.data_root, &a.agent, a.generation)?;
        if root != Path::new(&a.path) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "artifact directory changed",
            ));
        }
        let parent = root
            .parent()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "missing artifact parent"))?
            .to_owned();
        tokio::task::spawn_blocking(move || remove_dir_all(parent, &root))
            .await
            .map_err(|e| Error::new(ErrorCode::Internal, e.to_string()))?
            .map_err(io_error)
    }

    async fn preview(
        &self,
        principal: &Principal,
        request: &CleanupPlanRequest,
    ) -> Result<CleanupPlan> {
        request.validate()?;
        if matches!(request.scope, CleanupScope::All | CleanupScope::Project) {
            require_owner(principal)?;
        }
        let mut items = self
            .finished_items(
                principal,
                request.project.as_deref(),
                request.older_than,
                true,
            )
            .await?;
        if matches!(principal, Principal::Owner) {
            items.extend(self.project_registrations(request)?);
        }
        let plan_id = serde_json::to_string(request)
            .map_err(|e| Error::new(ErrorCode::Invalid, e.to_string()))?;
        Ok(CleanupPlan { plan_id, items })
    }
    pub(super) async fn cleanup_plan(
        &self,
        params: RpcParams<'_, CleanupPlanRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupPlan>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "cleanup.plan",
                CleanupPlanRequest::validate,
            )
        })?;
        cleanup_reply(self.preview(principal, &request).await?)
    }
    pub(super) async fn cleanup_apply(
        &self,
        params: RpcParams<'_, CleanupApplyRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupApplyResponse>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "cleanup.apply",
                CleanupApplyRequest::validate,
            )
        })?;
        let scope = serde_json::from_str(&request.plan_id)
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid cleanup scope"))?;
        let plan = self.preview(principal, &scope).await?;
        let mut response = CleanupApplyResponse {
            plan_id: plan.plan_id.clone(),
            items: vec![],
            bytes_reclaimed: 0,
        };
        for item in &plan.items {
            let a = &item.artifact;
            let (outcome, reason) = if !request.selects(&a.id) {
                ("skipped", Some("not_selected".into()))
            } else if item.verdict != "safe" {
                ("skipped", Some(item.reason.clone()))
            } else {
                match self.free_item(a).await {
                    Ok(()) => {
                        response.bytes_reclaimed += item.bytes.unwrap_or_default();
                        ("removed", None)
                    }
                    Err(e) => ("skipped", Some(*e.message)),
                }
            };
            response.items.push(CleanupItemOutcome {
                detail: None,
                artifact_id: a.id.clone(),
                outcome: outcome.into(),
                reason,
            });
        }
        if response.bytes_reclaimed > 0 {
            self.signal_disk_reclaimed();
        }
        cleanup_reply(response)
    }
}

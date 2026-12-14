use super::ownership::require_native_cleanup_ownership;
use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;

impl Router {
    pub(in crate::router) async fn inspect_agent_delete(
        &self,
        id: &str,
        agent: &str,
        generation: Option<i64>,
    ) -> Result<(Option<AgentTreeResponse>, Vec<Agent>)> {
        // An interrupted deletion may finish during inspection.
        let change = self
            .inner
            .store
            .inspect_agent_delete(id, agent, generation)
            .await?;
        self.publish_locked(&change.events);
        Ok(change.value)
    }

    pub(in crate::router) async fn agent_delete(
        &self,
        params: RpcParams<'_, AgentDeleteRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<AgentTreeResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;

        let (replay, agents) = self
            .inspect_agent_delete(
                &request.id,
                &request.agent,
                request.native_subtree_generation,
            )
            .await?;
        if let Some(replay) = replay {
            return cleanup_reply(replay);
        }
        self.delete_inspected_agents(request, agents).await
    }

    /// Reservation compares this inspected tree with the current one before
    /// authorizing cleanup, including when a probe was inspected on a reader.
    pub(in crate::router) async fn delete_inspected_agents(
        &self,
        request: AgentDeleteRequest,
        agents: Vec<Agent>,
    ) -> Result<RpcReply<AgentTreeResponse>> {
        let plan = self
            .plan_agent_deletion(&agents, request.native_subtree)
            .await?;
        let started = self
            .inner
            .store
            .reserve_agent_delete(
                &request.id,
                &request.agent,
                request.native_subtree_generation,
                &agents,
                &plan,
            )
            .await?;

        // After reserving the write, settle the operation even if the client
        // disconnects. The durable receipts fence effects across daemon exit.
        let router = self.clone();
        let outcome = tokio::spawn(async move {
            let result = async {
                if let Some((apply, mut response, _attempt)) = started {
                    router
                        .apply_cleanup_artifacts(
                            "owner",
                            &apply,
                            &plan,
                            &mut response,
                            CleanupApplyMode::AgentTree,
                        )
                        .await
                        // The attempt was already reserved. Losing settlement
                        // cannot prove refusal or authorize another effect.
                        .map_err(|error| error.with_code(ErrorCode::Unknown))?;
                    require_agent_delete_cleanup(&plan, &response)?;
                }
                let change = router
                    .inner
                    .store
                    .finish_agent_delete(
                        &request.id,
                        &request.agent,
                        request.native_subtree_generation,
                    )
                    .await?;
                router.publish_locked(&change.events);
                Ok(change.value)
            }
            .await;
            if let Err(error) = &result
                && router
                    .inner
                    .store
                    .fail_agent_delete(
                        &request.id,
                        &request.agent,
                        request.native_subtree_generation,
                        error,
                    )
                    .await
                    .is_err()
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Agent deletion settlement could not be retained",
                ));
            }
            result
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Agent deletion did not report a settlement",
            )
        })??;
        cleanup_reply(outcome)
    }

    async fn plan_agent_deletion(
        &self,
        agents: &[Agent],
        native_subtree: bool,
    ) -> Result<CleanupPlan> {
        let mut items = Vec::new();
        for agent in agents {
            let mut sessions: Vec<_> = self
                .agent_delete_session(agent)
                .await?
                .into_iter()
                .collect();
            if swarm_created_session_agent(agent)
                && agent.state.is_terminal()
                && native_delete_supported(&agent.harness)
                && !needs_owner_native_subtree(agent)
            {
                let store = self.inner.store.readers().snapshot()?;
                sessions = store.native_cleanup_history(agent)?;
                for (scope, reference) in store.agent_native_sessions(&agent.id)? {
                    if store
                        .known_native_session_artifact(
                            &agent.id,
                            &format!("native:{scope}:{reference}"),
                        )?
                        .is_none()
                    {
                        return Err(Error::new(
                            ErrorCode::NativeScopeUnverified,
                            "retained session history lacks artifact custody",
                        ));
                    }
                }
            }
            for artifact in sessions {
                if items.iter().any(|item: &CleanupCandidate| {
                    item.native_cascade.iter().flatten().any(|child| {
                        child
                            .artifact
                            .as_ref()
                            .is_some_and(|row| row.id == artifact.id)
                    })
                }) {
                    continue;
                }
                let delete = agent.state.is_terminal() && native_delete_supported(&agent.harness);
                let native_cascade = if needs_owner_native_subtree(agent) {
                    if !native_subtree {
                        return Err(Error::new(
                            ErrorCode::NativeDeleteRefused,
                            "this native delete can affect the spawned subtree; use --native-subtree <GENERATION> to authorize it",
                        ));
                    }
                    let store = self.inner.store.readers().snapshot()?;
                    let root = native_session_reference(&artifact)?;
                    if store.agent_native_sessions(&agent.id)?.as_slice()
                        != [(artifact.identity.clone(), root)]
                    {
                        return Err(Error::new(
                            ErrorCode::NativeDeleteRefused,
                            "retained native session history is not bound to one exact root",
                        ));
                    }
                    Some(store.frozen_native_delete_artifacts(agent, false)?)
                } else {
                    None
                };
                let mut item = CleanupCandidate {
                    native_cascade,
                    stopped_retirement: None,
                    artifact,
                    bytes: None,
                    verdict: "safe".to_owned(),
                    reason: if delete {
                        "native_delete_pending"
                    } else {
                        "native_archive_pending"
                    }
                    .to_owned(),
                    detail: None,
                };
                self.prepare_native_cleanup("owner", &mut item).await?;
                items.push(item);
            }

            if let Some(mut artifact) = self.agent_delete_worktree(agent).await? {
                let tip = self
                    .worktree_cleanup_preflight(
                        &artifact,
                        false,
                        Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
                    )
                    .await?;
                if let Some(git) = artifact.git.as_mut() {
                    git.planned_tip = tip;
                }
                items.push(CleanupCandidate {
                    native_cascade: None,
                    stopped_retirement: None,
                    artifact,
                    bytes: None,
                    verdict: "safe".to_owned(),
                    reason: "clean_worktree".to_owned(),
                    detail: None,
                });
            }
            #[cfg(windows)]
            if let Some(artifact) = self.agent_delete_probe_chat(agent).await? {
                let (bytes, absent) = self
                    .cleanup_preflight(&artifact, CLEANUP_PLAN_MAX_PREFLIGHT)
                    .await?;
                items.push(CleanupCandidate {
                    native_cascade: None,
                    stopped_retirement: None,
                    artifact,
                    bytes: Some(bytes),
                    verdict: "safe".to_owned(),
                    reason: if absent {
                        "already_absent"
                    } else {
                        "terminal_owned_artifact"
                    }
                    .to_owned(),
                    detail: None,
                });
            }
            if items.len() > MAX_CLEANUP_ITEMS {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Agent cleanup exceeds operation bound",
                ));
            }
        }
        Ok(CleanupPlan {
            plan_id: ulid::Ulid::generate().to_string(),
            created_at: now_ms(),
            items,
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: Vec::new(),
            truncated: false,
            continuation: None,
        })
    }

    #[cfg(windows)]
    async fn agent_delete_probe_chat(&self, agent: &Agent) -> Result<Option<ArtifactView>> {
        if !agent.chat
            || agent
                .profile_snapshot
                .get(eliot_core::PROVIDER_PROBE_LAUNCH_ARG)
                != Some(&Value::Bool(true))
        {
            return Ok(None);
        }
        let path = agent.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "provider probe chat has no workspace",
            )
        })?;
        let path = match std::fs::canonicalize(path) {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "provider probe chat is unavailable",
                ));
            }
        };
        let store = self.inner.store.readers().snapshot()?;
        let artifact = store
            .known_artifact_path(&path.to_string_lossy())?
            .filter(|artifact| {
                artifact.agent == agent.id
                    && artifact.generation == agent.generation
                    && artifact.kind == ArtifactKind::Other
                    && artifact.purpose == "Swarm chat directory"
                    && artifact.state == "registered"
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider probe chat custody changed",
                )
            })?;
        Ok(Some(artifact))
    }

    async fn agent_delete_session(&self, agent: &Agent) -> Result<Option<ArtifactView>> {
        if !swarm_created_session_agent(agent)
            || !(native_archive_supported(&agent.harness)
                || (agent.state.is_terminal() && native_delete_supported(&agent.harness)))
            || agent.native_ref.is_none()
        {
            return Ok(None);
        }
        let expected = native_session_artifact(agent).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Agent's native session has no retained store binding",
            )
        })?;
        let path = expected.path.clone();
        let mut store = self.inner.store.admission().await;
        if store
            .known_native_session_artifact(&agent.id, &path)?
            .is_some_and(|artifact| matches!(artifact.state.as_str(), "removed" | "released"))
        {
            if agent.state.is_terminal()
                && eliot_core::api::HarnessCapabilities::of(&agent.harness).native_archive
                    == Some(eliot_core::api::harness::NativeArchiveBinding::FrozenStore)
                && store
                    .frozen_native_delete_artifacts(agent, false)?
                    .iter()
                    .any(|child| !child.already_removed())
            {
                return Err(Error::new(
                    ErrorCode::NativeDeleteRefused,
                    "prior root cleanup does not prove the retained native child effects",
                ));
            }
            return Ok(None);
        }
        // A copied Store can still record an earlier generation for this session.
        // Check custody before recording or advancing its artifact binding.
        require_native_cleanup_ownership(&store, &expected)?;
        store.record_known_artifact(expected)?;
        let artifact = store
            .known_native_session_artifact(&agent.id, &path)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "native session custody is absent",
                )
            })?;
        if artifact.state != "registered" {
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "native custody is unresolved",
            ));
        }
        frozen_session_profile(agent, &artifact)?;
        Ok(Some(artifact))
    }

    async fn agent_delete_worktree(&self, agent: &Agent) -> Result<Option<ArtifactView>> {
        let id = agent.id.clone();
        let observed = self
            .read_snapshot(move |store| {
                let Some(workspace) = store.get_workspace(&id)? else {
                    return Ok(None);
                };
                let current = store.known_artifact_path(&workspace.worktree_path)?;
                Ok(Some((workspace, current)))
            })
            .await?;
        let Some((workspace, current)) = observed else {
            return Ok(None);
        };
        if workspace.phase == WorkspacePhase::Removed {
            return Ok(None);
        }
        if workspace.phase == WorkspacePhase::Failed
            && let Err(error) = std::fs::symlink_metadata(&workspace.worktree_path)
            && error.kind() == std::io::ErrorKind::NotFound
        {
            return Ok(None);
        }
        let artifact = if let Some(artifact) = current {
            artifact
        } else {
            self.record_agent_artifacts(agent).await?;
            self.inner
                .store
                .read(|snapshot| snapshot.known_artifact_path(&workspace.worktree_path))?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "managed worktree custody is absent",
                    )
                })?
        };
        // The workspace row is the live custody binding: resume, restart-resume
        // and switch advance the agent generation (and re-bind the workspace)
        // without rolling the creation-time artifact fence forward. A fence
        // from an older generation of the same agent and path is stale
        // metadata, not a custody change. Refuse only when the live binding
        // does not cover this generation either.
        let generation_drifted = artifact.generation != agent.generation
            && workspace.target_generation != agent.generation;
        if artifact.kind != ArtifactKind::Worktree
            || artifact.agent != agent.id
            || generation_drifted
            || artifact.state != "registered"
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "managed worktree custody changed",
            ));
        }
        Ok(Some(artifact))
    }
}

fn require_agent_delete_cleanup(plan: &CleanupPlan, response: &CleanupApplyResponse) -> Result<()> {
    if let Some((item, outcome)) = plan
        .items
        .iter()
        .zip(&response.items)
        .find(|(_, outcome)| outcome.outcome == "unknown")
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "{} cleanup is uncertain for artifact {} ({}). Swarm kept the task.",
                item.artifact.agent,
                item.artifact.id,
                outcome.reason.as_deref().unwrap_or("unknown"),
            ),
        ));
    }
    if let Some((item, outcome)) = plan
        .items
        .iter()
        .zip(&response.items)
        .filter(|(_, outcome)| outcome.outcome != "removed")
        .min_by_key(|(item, _)| item.artifact.kind != ArtifactKind::NativeSession)
    {
        let object = match item.artifact.kind {
            ArtifactKind::NativeSession => "native chat",
            ArtifactKind::Other => "provider probe directory",
            _ => "managed worktree",
        };
        let message = format!(
            "{} {object} cleanup was refused. Swarm kept the task.",
            item.artifact.agent
        );
        return Err(match outcome.reason.as_deref() {
            Some(code) => super::super::error_from_wire_code(code, &message),
            None => Error::new(ErrorCode::CleanupRefused, message),
        });
    }
    Ok(())
}

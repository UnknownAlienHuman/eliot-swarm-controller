use super::*;

impl Router {
    pub(in crate::router) async fn agent_delete(
        &self,
        params: RpcParams<'_, AgentDeleteRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<AgentTreeResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let agents = self.inner.store.write(|s, now| {
            s.inspect_agent_delete(
                &request.id,
                &request.agent,
                request.native_subtree_generation,
                now,
            )
        })?;
        self.delete_inspected_agents(request, agents).await
    }

    pub(in crate::router) async fn delete_inspected_agents(
        &self,
        request: AgentDeleteRequest,
        agents: Vec<Agent>,
    ) -> Result<RpcReply<AgentTreeResponse>> {
        let data = &self.inner.data_root;
        // A busy or dirty checkout anywhere in the tree must leave every session intact.
        for agent in &agents {
            let Some(w) = self.inner.store.read(|s| s.get_workspace(&agent.id))? else {
                continue;
            };
            if w.phase == WorkspacePhase::Removed {
                continue;
            }
            let path = self
                .inner
                .store
                .read(|s| s.workspace_removal_eligibility(&agent.id, now_ms()))?
                .worktree_path;
            if crate::workspace_git::observe_worktree_absence(Path::new(&path))?.is_some() {
                continue;
            }
            let status = crate::git_monitor::GitProbe::new()?
                .scope_state(&path)
                .await?;
            if !status.changed.is_empty() {
                return Err(Error::new(
                    ErrorCode::Dirty,
                    format!("Uncommitted changes: {path}"),
                ));
            }
        }
        for agent in agents.iter().rev() {
            // Workspace-bound readers need the checkout to open the session.
            self.delete_native_session(agent, request.native_subtree)
                .await?;
            if let Some(w) = self.inner.store.read(|s| s.get_workspace(&agent.id))?
                && w.phase != WorkspacePhase::Removed
            {
                self.remove_worktree(&agent.id, agent.generation, false)
                    .await?;
            }
            for generation in 1..=agent.generation {
                let path = agent_artifact_root(data, &agent.id, generation)?;
                if let Some(parent) = path.parent() {
                    remove_folder(parent, &path)?;
                }
            }
            if agent.chat
                && agent.parent.is_none()
                && let Some(path) = agent.workspace.as_deref()
            {
                let config = crate::config::load_daemon_config(data)?;
                let root =
                    crate::config::validate_chats_location(data, config.chats_root.as_deref())?;
                let path = Path::new(path);
                if path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|name| name.starts_with(&format!("{}-", agent.id)))
                {
                    remove_folder(&root, path)?;
                }
            }
        }
        let change = self
            .inner
            .store
            .write(|s, now| s.delete_agent_tree(&request.agent, now))?;
        self.publish_locked(&change.events);
        cleanup_reply(change.value)
    }
}

fn remove_folder(root: &Path, path: &Path) -> Result<()> {
    match remove_dir_all(root, path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(Error::new(
            ErrorCode::PlatformIo,
            format!("{}: {e}", path.display()),
        )),
        _ => Ok(()),
    }
}

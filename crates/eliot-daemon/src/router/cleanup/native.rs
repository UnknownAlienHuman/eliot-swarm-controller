use super::*;

impl Router {
    pub(super) async fn delete_native_session(&self, agent: &Agent, subtree: bool) -> Result<()> {
        if !swarm_created_session_agent(agent) {
            return Ok(());
        }
        let (Some(scope), Some(reference)) = (&agent.native_scope, &agent.native_ref) else {
            return Ok(());
        };
        let capabilities = HarnessCapabilities::of(&agent.harness);
        let host = &self.inner.plugin_host;
        if capabilities.native_archive
            == Some(eliot_core::api::harness::NativeArchiveBinding::Workspace)
        {
            if agent.workspace_phase == Some(WorkspacePhase::Removed) {
                return Ok(());
            }
            let ids = host.native_subtree_inventory(agent, reference).await?;
            if !subtree && !ids.is_empty() {
                return Err(Error::new(
                    ErrorCode::NativeDeleteRefused,
                    "confirm native subtree deletion",
                ));
            }
            host.archive_native_subtree(agent, reference, ids).await?;
        } else if capabilities.native_delete {
            if needs_owner_native_subtree(agent) {
                if !subtree {
                    return Err(Error::new(
                        ErrorCode::NativeDeleteRefused,
                        "confirm native subtree deletion",
                    ));
                }
                let sessions = self
                    .inner
                    .store
                    .read(|s| s.agent_native_sessions(&agent.id))?;
                require_delete_session_scopes(Some(scope), &sessions)?;
            }
            host.delete_native_session(agent.profile_snapshot.clone(), scope, reference, agent)
                .await?;
        } else if capabilities.native_archive.is_some() {
            host.archive_native_session(agent.profile_snapshot.clone(), reference, agent)
                .await?;
        }
        Ok(())
    }
}
/// Only a Swarm-created Agent's retained session may be archived: a
/// launched Agent, never an attached or observed session (including
/// observed native children) that belongs to its own producer.
pub(super) fn swarm_created_session_agent(agent: &Agent) -> bool {
    !agent.observe_only && matches!(agent.origin, eliot_core::AgentOrigin::Eliot)
}

pub(in crate::router) fn needs_owner_native_subtree(agent: &Agent) -> bool {
    let capabilities = eliot_core::api::HarnessCapabilities::of(&agent.harness);
    swarm_created_session_agent(agent)
        && agent.state.is_terminal()
        && agent.native_ref.is_some()
        && capabilities.native_delete
        && capabilities.native_archive
            == Some(eliot_core::api::harness::NativeArchiveBinding::FrozenStore)
}

fn require_delete_session_scopes(
    frozen_scope: Option<&str>,
    sessions: &[(String, String)],
) -> Result<()> {
    if frozen_scope.is_some_and(|expected| sessions.iter().any(|(scope, _)| scope != expected)) {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "native session history spans stores without a retained binding for every store",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod frozen_delete_scope_tests {
    use super::*;

    #[test]
    fn frozen_delete_refuses_the_whole_mixed_store_list_regardless_of_order() {
        let current = ("current-store".into(), "current-thread".into());
        let historical = ("prior-store".into(), "prior-thread".into());
        for sessions in [
            [current.clone(), historical.clone()],
            [historical.clone(), current.clone()],
        ] {
            assert_eq!(
                require_delete_session_scopes(Some("current-store"), &sessions)
                    .unwrap_err()
                    .code,
                ErrorCode::NativeScopeUnverified
            );
            // A workspace-bound or ambient adapter retains its own scope checks.
            require_delete_session_scopes(None, &sessions).unwrap();
        }
        require_delete_session_scopes(
            Some("current-store"),
            &[current, ("current-store".into(), "another-thread".into())],
        )
        .unwrap();
    }
}

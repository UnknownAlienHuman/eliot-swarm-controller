use super::*;

impl Router {
    pub(super) async fn prepare_native_cleanup(
        &self,
        principal: &str,
        item: &mut CleanupCandidate,
    ) -> Result<()> {
        let artifact = &item.artifact;
        let (agent, root) = {
            let store = self.inner.store.lock().await;
            let agent = store.native_cleanup_owner(principal, artifact)?;
            let (_, root) = frozen_session_profile(&agent, artifact)?;
            (agent, root)
        };
        if artifact.workspace_native_session() {
            let ids = self
                .inner
                .plugin_host
                .native_subtree_inventory(&agent, &root)
                .await?;
            let store = self.inner.store.lock().await;
            store.native_cleanup_owner(principal, artifact)?;
            item.native_cascade =
                Some(store.native_cleanup_children(principal, artifact, &ids, None)?);
        }
        Ok(())
    }

    pub(super) async fn cleanup_native_session(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        automatic: bool,
        confirmed: &[String],
    ) -> Result<CleanupRemoval> {
        let artifact = &item.artifact;
        let prepare = async {
            let store = self.inner.store.lock().await;
            let agent = store.native_cleanup_owner(principal, artifact)?;
            let (profile, root) = frozen_session_profile(&agent, artifact)?;
            let cascade = item.native_cascade.as_deref();
            let refuse = || {
                Error::new(
                    ErrorCode::NativeDeleteRefused,
                    "native cleanup subject changed",
                )
            };
            if automatic {
                return Err(refuse());
            }
            if artifact.workspace_native_session() {
                let expected = cascade.ok_or_else(refuse)?;
                let ids: Vec<_> = expected.iter().map(|c| c.native_ref.clone()).collect();
                if store.native_cleanup_children(principal, artifact, &ids, Some(confirmed))?
                    != expected
                {
                    return Err(refuse());
                }
            } else if needs_owner_native_subtree(&agent) {
                let sessions = store.agent_native_sessions(&agent.id)?;
                require_delete_session_scopes(Some(&artifact.identity), &sessions)?;
                if principal != "owner"
                    || sessions.as_slice() != [(artifact.identity.clone(), root.clone())]
                    || store.frozen_native_delete_artifacts(&agent, true)?
                        != cascade.ok_or_else(refuse)?
                {
                    return Err(refuse());
                }
            } else if cascade.is_some() {
                return Err(refuse());
            }
            self.check_cleanup_worker_shutdown()?;
            Ok((agent, profile, root))
        };
        let (agent, profile, root) = prepare
            .await
            .map_err(|e| before_native_cascade_dispatch(item, e))?;
        let host = &self.inner.plugin_host;
        let evidence = if artifact.workspace_native_session() {
            let ids = item
                .native_cascade
                .iter()
                .flatten()
                .map(|c| c.native_ref.clone())
                .collect();
            host.archive_native_subtree(&agent, &root, ids, confirmed)
                .await
                .map_err(|error| {
                    if error.code == ErrorCode::NativeArchiveRefused {
                        Error::new(ErrorCode::NativeDeleteRefused, *error.message)
                    } else {
                        Error::new(ErrorCode::Unknown, *error.message)
                    }
                })?
        } else if agent.state.is_terminal() && native_delete_supported(&agent.harness) {
            host.delete_native_session(profile, &artifact.identity, &root, &agent)
                .await
                .map_err(frozen_native_cascade_dispatch_error)?
        } else {
            host.archive_native_session(profile, &root, &agent)
                .await
                .map_err(|error| Error::new(ErrorCode::Unknown, *error.message))?;
            return Ok(CleanupRemoval::Removed(0));
        };
        let Some(expected) = &item.native_cascade else {
            return Ok(CleanupRemoval::NativeSessionsDeleted);
        };
        let mut confirmed: Vec<_> = expected
            .iter()
            .filter(|child| evidence.deleted_native_refs.contains(&child.native_ref))
            .map(|child| child.native_ref.clone())
            .collect();
        if artifact.workspace_native_session() && evidence.deleted_native_refs.contains(&root) {
            confirmed.push(root);
        }
        Ok(cascade_removal(
            evidence.deleted,
            expected
                .iter()
                .filter(|child| !child.already_removed())
                .map(|child| child.native_ref.as_str()),
            confirmed,
        ))
    }
}

/// Split the recorded `native:{scope}:{reference}` path into its reference.
/// The scope is cross-checked against the retained native identity so a
/// substituted path can never archive a different thread.
pub(super) fn native_session_reference(artifact: &ArtifactView) -> Result<String> {
    let path = artifact.path.strip_prefix("native:").ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native session path is malformed",
        )
    })?;
    let scope = artifact.identity.as_str();
    let reference = path
        .strip_prefix(scope)
        .and_then(|rest| rest.strip_prefix(':'))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "native session path is malformed",
            )
        })?;
    if reference.is_empty() || reference.len() > 512 || reference.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native session reference is malformed",
        ));
    }
    Ok(reference.to_owned())
}

pub(super) fn frozen_session_profile(
    agent: &Agent,
    artifact: &ArtifactView,
) -> Result<(Value, String)> {
    let reference = native_session_reference(artifact)?;
    let profile = agent.profile_snapshot.clone();
    if !swarm_created_session_agent(agent)
        || agent.id != artifact.agent
        || agent.generation != artifact.generation
        || agent.native_scope.as_deref() != Some(artifact.identity.as_str())
        || agent.native_ref.as_deref() != Some(reference.as_str())
        || !(native_archive_supported(&agent.harness)
            || agent.state.is_terminal() && native_delete_supported(&agent.harness))
        || artifact.purpose != agent.harness
        || profile["harness"] != agent.harness.as_str()
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "archive identity differs from the frozen native store",
        ));
    }
    if eliot_core::api::HarnessCapabilities::of(&agent.harness).native_archive
        == Some(eliot_core::api::harness::NativeArchiveBinding::FrozenStore)
    {
        let binding: eliot_core::NativeStoreBinding = profile
            .get("native_store_binding")
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "archive requires the frozen native store",
                )
            })
            .and_then(|value| {
                serde_json::from_value(value).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "frozen archive store is malformed",
                    )
                })
            })?;
        if binding.native_scope != artifact.identity {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "archive identity differs from the frozen native store",
            ));
        }
    }
    Ok((profile, reference))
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

pub(super) fn native_archive_supported(harness: &str) -> bool {
    eliot_core::api::HarnessCapabilities::of(harness)
        .native_archive
        .is_some()
}

pub(super) fn native_delete_supported(harness: &str) -> bool {
    eliot_core::api::HarnessCapabilities::of(harness).native_delete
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

fn frozen_native_cascade_dispatch_error(error: Error) -> Error {
    if error.code == ErrorCode::NativeDeleteRefused {
        error
    } else {
        Error::new(
            ErrorCode::Unknown,
            "native subtree delete may have taken effect; no replay",
        )
    }
}

pub(super) fn before_native_cascade_dispatch(item: &CleanupCandidate, error: Error) -> Error {
    if item.native_cascade.is_some() {
        Error::new(ErrorCode::NativeDeleteRefused, *error.message)
    } else {
        error
    }
}

fn cascade_removal<'a>(
    deleted: bool,
    mut expected: impl Iterator<Item = &'a str>,
    confirmed: Vec<String>,
) -> CleanupRemoval {
    let complete = deleted && expected.all(|id| confirmed.iter().any(|seen| seen == id));
    CleanupRemoval::NativeCascade {
        complete,
        confirmed,
    }
}

pub(super) fn native_session_artifact(agent: &Agent) -> Option<ArtifactView> {
    Some(native_session_custody(
        agent,
        agent.native_scope.as_deref()?,
        agent.native_ref.as_deref()?,
    ))
}

pub(in crate::router) fn native_session_custody(
    agent: &Agent,
    scope: &str,
    reference: &str,
) -> ArtifactView {
    ArtifactView {
        reconciliation: None,
        id: ulid::Ulid::generate().to_string(),
        agent: agent.id.clone(),
        generation: agent.generation,
        project: agent.project.clone(),
        tree: Vec::new(),
        path: format!("native:{scope}:{reference}"),
        kind: ArtifactKind::NativeSession,
        purpose: agent.harness.clone(),
        identity: scope.to_owned(),
        created_at: agent.created_at,
        expires_at: None,
        state: "registered".to_owned(),
        git: None,
    }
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

    #[test]
    fn native_delete_batch_preserves_partial_effect_and_stops_after_refusal() {
        let sessions = ["first", "second", "third"];
        let refused = Error::new(ErrorCode::NativeDeleteRefused, "fixture refusal");
        assert_eq!(
            frozen_native_cascade_dispatch_error(refused).code,
            ErrorCode::NativeDeleteRefused
        );
        let first = vec!["first".to_owned()];
        // Acknowledgements belong to the exact affected sessions. A later
        // refusal cannot turn a partial batch into a skip or success.
        for deleted in [false, true] {
            assert!(matches!(
                cascade_removal(deleted, sessions.into_iter(), first.clone()),
                CleanupRemoval::NativeCascade { complete: false, confirmed } if confirmed == first
            ));
        }
        let all = sessions.map(str::to_owned).to_vec();
        assert!(matches!(
            cascade_removal(true, sessions.into_iter(), all.clone()),
            CleanupRemoval::NativeCascade {complete:true,confirmed} if confirmed == all
        ));
    }
}

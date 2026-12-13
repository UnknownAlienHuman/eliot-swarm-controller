use super::*;

impl Router {
    /// Delete every native session recorded for one terminal
    /// Swarm-created Agent (retained projection plus per-generation
    /// session identities) through each harness's own delete. Only
    /// sessions this Agent created are ever addressed: attached or
    /// observed sessions belong to their own producer, and live Agents
    /// never reach here. A definitive failure fails the item; an
    /// uncertain effect stays unknown and is never replayed as skipped.
    pub(super) async fn cleanup_delete_native_sessions(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        agent: &Agent,
        automatic: bool,
    ) -> Result<CleanupRemoval> {
        let artifact = &item.artifact;
        let prepare = async {
            {
                let store = self.inner.store.lock().await;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "native session authority changed",
                    ));
                }
            }
            let (profile, frozen_scope) = frozen_delete_profile(agent, artifact)?;
            let sessions = {
                self.inner
                    .store
                    .lock()
                    .await
                    .agent_native_sessions(&agent.id)?
            };
            // One frozen profile is reused for this whole list. A historical
            // session from another store cannot be addressed by that profile,
            // and refusal must precede even the first same-store delete.
            require_delete_session_scopes(frozen_scope.as_deref(), &sessions)?;
            self.check_cleanup_worker_shutdown()?;
            Ok((profile, frozen_scope, sessions))
        };
        let (profile, frozen_scope, sessions) = prepare
            .await
            .map_err(|error| before_native_cascade_dispatch(item, error))?;
        if let Some(scope) = frozen_scope.as_deref() {
            let refuse = || {
                Error::new(
                    ErrorCode::NativeDeleteRefused,
                    "permanent frozen-store cleanup requires exact Owner subtree authorization",
                )
            };
            let expected = item
                .native_cascade
                .as_deref()
                .filter(|_| principal == "owner" && !automatic)
                .ok_or_else(refuse)?;
            let root = native_session_reference(artifact).map_err(|_| refuse())?;
            if sessions.as_slice() != [(scope.to_owned(), root.clone())]
                || self
                    .inner
                    .store
                    .lock()
                    .await
                    .frozen_native_delete_artifacts(agent, true)
                    .map_err(|_| refuse())?
                    != expected
            {
                return Err(refuse());
            }
            let evidence = self
                .inner
                .plugin_host
                .delete_native_session(profile, scope, &root, agent)
                .await
                .map_err(frozen_native_cascade_dispatch_error)?;
            let confirmed: Vec<_> = expected
                .iter()
                .filter(|child| evidence.deleted_native_refs.contains(&child.native_ref))
                .map(|child| child.native_ref.clone())
                .collect();
            let complete = evidence.deleted
                && expected
                    .iter()
                    .all(|child| child.already_removed() || confirmed.contains(&child.native_ref));
            return Ok(CleanupRemoval::NativeCascade {
                complete,
                confirmed,
            });
        }
        delete_session_batch(&sessions, |scope, reference| {
            let profile = profile.clone();
            async move {
                self.inner
                    .plugin_host
                    .delete_native_session(profile, scope, reference, agent)
                    .await
                    .map(|_| ())
            }
        })
        .await?;
        Ok(CleanupRemoval::NativeSessionsDeleted)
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

pub(super) fn frozen_archive_profile(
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
        || !native_archive_supported(&agent.harness)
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

pub(super) fn frozen_delete_profile(
    agent: &Agent,
    artifact: &ArtifactView,
) -> Result<(Value, Option<String>)> {
    let reference = native_session_reference(artifact)?;
    let profile = agent.profile_snapshot.clone();
    if !swarm_created_session_agent(agent)
        || agent.id != artifact.agent
        || agent.generation != artifact.generation
        || agent.native_scope.as_deref() != Some(artifact.identity.as_str())
        || agent.native_ref.as_deref() != Some(reference.as_str())
        || !native_delete_supported(&agent.harness)
        || artifact.purpose != agent.harness
        || profile["harness"] != agent.harness.as_str()
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "delete identity differs from the frozen native store",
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
                    "delete requires the frozen native store",
                )
            })
            .and_then(|value| {
                serde_json::from_value(value).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "frozen delete store is malformed",
                    )
                })
            })?;
        if binding.native_scope != artifact.identity {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "delete identity differs from the frozen native store",
            ));
        }
        return Ok((profile, Some(binding.native_scope)));
    }
    Ok((profile, None))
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

/// A later pre-effect refusal proves only that call did not delete anything. Earlier
/// acknowledgements may already represent permanent effects, so the shared
/// cleanup item cannot be marked skipped after even one acknowledgement.
async fn delete_session_batch<'a, F>(
    sessions: &'a [(String, String)],
    mut delete: impl FnMut(&'a str, &'a str) -> F,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send,
{
    for (index, (scope, reference)) in sessions.iter().enumerate() {
        delete(scope, reference).await.map_err(|error| {
            if index != 0 {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "native session cleanup may be partial after an earlier acknowledgement; later result: {}",
                        error.code.as_str()
                    ),
                )
            } else if matches!(
                error.code.as_str(),
                "unavailable" | "unknown" | "cancelled" | "busy" | "native_readback" | "source_integrity"
            ) {
                // Transport, timeout or shutdown may have followed dispatch.
                Error::new(ErrorCode::Unknown, (*error.message).clone())
            } else {
                error
            }
        })?;
    }
    Ok(())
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

    #[tokio::test]
    async fn native_delete_batch_preserves_partial_effect_and_stops_after_refusal() {
        let sessions = ["first", "second", "third"].map(|id| ("store".into(), id.into()));
        let refused = || Error::new(ErrorCode::NativeDeleteRefused, "fixture refusal");
        let mut dispatched = Vec::new();
        let first = delete_session_batch(&sessions, |_, id| {
            dispatched.push(id.to_owned());
            std::future::ready(Err(refused()))
        })
        .await
        .unwrap_err();
        assert_eq!(first.code, ErrorCode::NativeDeleteRefused);
        assert_eq!(dispatched, ["first"]);

        dispatched.clear();
        let later = delete_session_batch(&sessions, |_, id| {
            dispatched.push(id.to_owned());
            std::future::ready(if id == "second" {
                Err(refused())
            } else {
                Ok(())
            })
        })
        .await
        .unwrap_err();
        assert_eq!(later.code, ErrorCode::Unknown);
        assert_eq!(dispatched, ["first", "second"]);

        dispatched.clear();
        delete_session_batch(&sessions, |_, id| {
            dispatched.push(id.to_owned());
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();
        assert_eq!(dispatched, ["first", "second", "third"]);
    }
}

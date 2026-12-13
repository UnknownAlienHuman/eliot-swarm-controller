use super::*;
use crate::workspace_git::branch_retirement::delete_local_branch;

pub(super) const CLEANUP_ABSENCE_OBSERVATION_BUDGET: Duration = Duration::from_secs(25);

#[derive(Clone, Copy)]
pub(super) enum CleanupApplyMode<'a> {
    Manual,
    Automatic,
    ChildCompletion(&'a eliot_store::ChildCleanupJob),
    AgentTree,
    Bulk(&'a HashSet<String>),
}

pub(super) enum CleanupRemoval {
    Removed(u64),
    AlreadyAbsent,
    NativeSessionsDeleted,
    NativeCascade {
        confirmed: Vec<String>,
        complete: bool,
    },
}

impl CleanupRemoval {
    fn outcome(self, artifact_id: &str) -> CleanupItemOutcome {
        let (bytes_reclaimed, reason, native_effects, complete) = match self {
            Self::Removed(bytes) => (bytes, None, Vec::new(), true),
            Self::AlreadyAbsent => (0, Some("already_absent".to_owned()), Vec::new(), true),
            Self::NativeSessionsDeleted => (
                0,
                Some("native_session_deleted".to_owned()),
                Vec::new(),
                true,
            ),
            Self::NativeCascade {
                confirmed,
                complete,
            } => {
                let reason = if complete {
                    "native_session_deleted"
                } else {
                    "native_cascade_unproved"
                };
                (0, Some(reason.to_owned()), confirmed, complete)
            }
        };
        CleanupItemOutcome {
            native_effects,
            artifact_id: artifact_id.to_owned(),
            outcome: if complete { "removed" } else { "unknown" }.to_owned(),
            reason,
            detail: None,
            bytes_reclaimed,
        }
    }
}

pub(super) fn encoded(value: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

pub(super) fn cleanup_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

pub(super) fn cleanup_tree_root(artifact: &ArtifactView) -> Option<&str> {
    let (agent, _) = artifact.tree.last()?.split_once(':')?;
    Some(agent)
}

pub(super) fn cleanup_operation_failed(code: &str) -> bool {
    matches!(
        code,
        "internal" | "platform_io" | "store_io" | "source_integrity" | "native_delete_failed"
    )
}

impl Router {
    pub(super) async fn apply_cleanup_artifacts(
        &self,
        name: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &mut CleanupApplyResponse,
        mode: CleanupApplyMode<'_>,
    ) -> Result<()> {
        let mut page_error = None;
        // A native reader may need the managed workspace as its directory.
        let (sessions, other): (Vec<_>, Vec<_>) = plan
            .items
            .iter()
            .enumerate()
            .partition(|(_, item)| item.artifact.kind == ArtifactKind::NativeSession);
        let mut ordered = sessions.into_iter().chain(other);
        let automatic = matches!(
            mode,
            CleanupApplyMode::Automatic | CleanupApplyMode::ChildCompletion(_)
        );
        let mut pending = futures_util::stream::FuturesUnordered::new();
        if automatic {
            // Automatic plans never select native sessions or branches. The
            // Store has reserved each leaf, skipping roots with descendants.
            for (index, item) in ordered.by_ref() {
                if item.verdict != "safe" || response.items[index].outcome != "unknown" {
                    continue;
                }
                pending.push(async move {
                    let gate = match mode {
                        CleanupApplyMode::ChildCompletion(job) => {
                            self.child_completion_effect_gate(job, &item.artifact).await
                        }
                        _ => self.automatic_cleanup_effect_gate(item).await,
                    };
                    let result = match gate {
                        Ok(()) => self.cleanup_remove(name, item, request, true).await,
                        Err(error) => Err(error),
                    };
                    (index, item, result)
                });
            }
        }
        // One writer merges completions into the original receipt by index.
        // Drain dispatched effects even if another item fails settlement.
        loop {
            let (index, item, removal) = if let Some(result) = pending.next().await {
                result
            } else if let Some((index, item)) = ordered.next() {
                if item.artifact.kind == ArtifactKind::ProjectRegistration
                    || item.verdict != "safe"
                    || response.items[index].outcome != "unknown"
                {
                    continue;
                }
                if self.is_force_requested()
                    && matches!(mode, CleanupApplyMode::Manual | CleanupApplyMode::Bulk(_))
                {
                    return Err(Error::new(
                        ErrorCode::Interrupted,
                        "forced shutdown interrupted cleanup",
                    ));
                }
                let workspace = item.artifact.kind == ArtifactKind::Worktree
                    || (matches!(mode, CleanupApplyMode::Bulk(_))
                        && item.artifact.purpose == "Swarm chat directory");
                let blocked_workspace =
                    workspace
                        && item.reason != "already_absent"
                        && (matches!(mode, CleanupApplyMode::Bulk(blocked) if blocked.contains(
                            cleanup_tree_root(&item.artifact).unwrap_or(&item.artifact.agent)
                        )) || plan.items.iter().zip(&response.items).any(
                            |(session, outcome)| {
                                session.artifact.kind == ArtifactKind::NativeSession
                                    && (session.verdict == "safe"
                                        || (session.verdict == "failed"
                                            && (matches!(mode, CleanupApplyMode::Bulk(_))
                                                || session.reason
                                                    == ErrorCode::NativeDeleteRefused.as_str())))
                                    && request.selects(&session.artifact.id)
                                    && outcome.outcome != "removed"
                                    && (matches!(mode, CleanupApplyMode::AgentTree)
                                        || session.artifact.agent == item.artifact.agent
                                        || cleanup_tree_root(&session.artifact).is_some_and(
                                            |root| cleanup_tree_root(&item.artifact) == Some(root),
                                        ))
                            },
                        ));
                let removal = if blocked_workspace {
                    Err(Error::new(
                        ErrorCode::NativeSessionKept,
                        "The tree's native session cleanup did not complete",
                    ))
                } else {
                    self.cleanup_remove(name, item, request, false).await
                };
                (index, item, removal)
            } else {
                break;
            };
            if removal
                .as_ref()
                .is_err_and(|error| error.code == ErrorCode::Interrupted)
            {
                if automatic && let Err(error) = removal {
                    page_error.get_or_insert(error);
                    continue;
                }
                return removal.map(|_| ());
            }
            if automatic && let Err(error) = &removal {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.auto_cleanup_item_failed",
                    &[
                        ("artifact_id", &item.artifact.id),
                        ("agent", &item.artifact.agent),
                    ],
                    Some(error),
                );
            }
            let outcome = match removal {
                Ok(removal) => removal.outcome(&item.artifact.id),
                Err(error) => CleanupItemOutcome {
                    native_effects: Vec::new(),
                    artifact_id: item.artifact.id.clone(),
                    detail: (matches!(
                        item.artifact.kind,
                        ArtifactKind::Branch | ArtifactKind::NativeSession | ArtifactKind::Worktree
                    ) || matches!(mode, CleanupApplyMode::ChildCompletion(_)))
                    .then(|| {
                        let secrets: Vec<_> =
                            self.inner.secrets.lock_recover().iter().cloned().collect();
                        eliot_core::SecretPolicy::new(secrets).redact_bounded(&error.message, 512)
                    }),
                    outcome: if matches!(error.code.as_str(), "unknown" | "remote_delete_failed") {
                        // A failed remote deletion lands here only after the
                        // local branch is already gone: the item is partial,
                        // never a clean skip, and never replayed.
                        "unknown"
                    } else if cleanup_operation_failed(error.code.as_str()) {
                        "failed"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    bytes_reclaimed: 0,
                },
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            let previous = std::mem::replace(&mut response.items[index], outcome.clone());
            let mut store = self.inner.store.lock().await;
            let settled =
                store.settle_cleanup_item(name, request, response, &item.artifact, &outcome);
            if let Err(error) = settled {
                response.items[index] = previous;
                response.bytes_reclaimed -= outcome.bytes_reclaimed;
                if !automatic
                    && (!matches!(mode, CleanupApplyMode::Bulk(_)) || store.is_write_faulted())
                {
                    return Err(error);
                }
                page_error.get_or_insert(error);
            }
        }
        page_error.map_or(Ok(()), Err)
    }

    async fn cleanup_remove(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        request: &CleanupApplyRequest,
        automatic: bool,
    ) -> Result<CleanupRemoval> {
        let artifact = &item.artifact;
        let retired_store = ownership::is_retired_opencode_store(artifact);
        if retired_store
            && (automatic
                || principal != "owner"
                || !request
                    .artifacts
                    .as_ref()
                    .is_some_and(|ids| ids.contains(&artifact.id)))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "retired native store removal requires explicit Owner selection",
            ));
        }
        let owned_path = self
            .require_cleanup_ownership(artifact)
            .await
            .map_err(|error| before_native_cascade_dispatch(item, error))?;
        if artifact.kind == ArtifactKind::Branch {
            let git = artifact
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch binding absent"))?;
            {
                let store = self.inner.store.lock().await;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "branch authority changed",
                    ));
                }
            }
            // Local retirement pins the current local tip. An explicit remote
            // deletion retains its existing fresh upstream and containment gate.
            let remote_classification = if request.delete_remote {
                Some(self.cleanup_branch_classification(artifact, git).await?)
            } else {
                None
            };
            let tip = if let Some(classification) = &remote_classification {
                classification.tip.as_str().to_owned()
            } else {
                self.cleanup_branch_tip(artifact, git, Instant::now() + Duration::from_secs(30))
                    .await?
            };
            if tip != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "branch tip moved since the plan was retained",
                ));
            }
            self.check_cleanup_worker_shutdown()?;
            delete_local_branch(git, &artifact.identity).await?;
            if let Some(classification) = remote_classification {
                Self::delete_remote_branch(
                    &self.inner.data_root,
                    git,
                    &classification.remote,
                    &classification.url,
                )
                .await
                .map_err(|error| {
                    Error::new(ErrorCode::RemoteDeleteFailed, (*error.message).clone())
                })?;
            }
            return Ok(CleanupRemoval::Removed(0));
        }
        if artifact.kind == ArtifactKind::NativeSession {
            // Local native stores are never deleted as files. Codex threads
            // are archived through the harness app-server API and OpenCode
            // sessions are deleted through the harness's documented session
            // delete on the retained per-Agent store; every other harness
            // has no documented archive surface and stays kept. Only a
            // Swarm-created Agent's session is ever archived: attached or
            // observed sessions belong to their own producer. Terminal
            // agents on delete-capable harnesses delete every recorded
            // native session instead of merely archiving it.
            let agent = self
                .inner
                .store
                .lock()
                .await
                .get_agent(&artifact.agent)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
            if agent.state.is_terminal()
                && swarm_created_session_agent(&agent)
                && native_delete_supported(&agent.harness)
            {
                return self
                    .cleanup_delete_native_sessions(principal, item, &agent, automatic)
                    .await;
            }
            if !swarm_created_session_agent(&agent) || !native_archive_supported(&artifact.purpose)
            {
                return Err(Error::new(
                    ErrorCode::NoNativeArchive,
                    "harness has no native archive method",
                ));
            }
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
            let (profile, native_ref) = frozen_archive_profile(&agent, artifact)?;
            self.check_cleanup_worker_shutdown()?;
            return self
                .inner
                .plugin_host
                .archive_native_session(profile, &native_ref, &agent)
                .await
                .map_err(|error| {
                    if matches!(
                        error.code.as_str(),
                        "unavailable"
                            | "unknown"
                            | "cancelled"
                            | "busy"
                            | "native_readback"
                            | "source_integrity"
                            | "native_archive_failed"
                    ) {
                        // Transport, timeout or shutdown: the archive may or
                        // may not have happened. Never claim a skip.
                        Error::new(ErrorCode::Unknown, (*error.message).clone())
                    } else {
                        error
                    }
                })
                .map(|()| CleanupRemoval::Removed(0));
        }
        if artifact.kind == ArtifactKind::Worktree {
            return self
                .cleanup_remove_worktree(principal, item, &request.id, automatic)
                .await
                .map(|bytes| {
                    if item.reason == "already_absent" {
                        CleanupRemoval::AlreadyAbsent
                    } else {
                        CleanupRemoval::Removed(bytes)
                    }
                });
        }
        if let Some(expires_at) = artifact.expires_at
            && now_ms() < expires_at
        {
            return Err(Error::new(
                if is_stand_artifact(artifact) {
                    ErrorCode::StandNotExpired
                } else {
                    ErrorCode::NotExpired
                },
                "artifact has not expired",
            ));
        }
        if let Some((missing, parent)) = self.observe_cleanup_directory_absence(artifact)? {
            if item.reason != "already_absent" && missing != Path::new(&artifact.path) {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact ancestor disappeared after planning",
                ));
            }
            let absence_deadline = Instant::now() + CLEANUP_ABSENCE_OBSERVATION_BUDGET;
            {
                let store = self.inner.store.lock().await;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            crate::workspace_git::wait_for_absence_grace(absence_deadline).await?;
            let store = self.inner.store.lock().await;
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "cleanup authority or generation changed",
                ));
            }
            crate::workspace_git::confirm_worktree_absence(&missing, &parent).map_err(|error| {
                if error.code == ErrorCode::WorktreePresent {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "artifact reappeared during absence verification",
                    )
                } else {
                    error
                }
            })?;
            return Ok(CleanupRemoval::AlreadyAbsent);
        }
        if item.reason == "already_absent" {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "artifact directory reappeared after planning",
            ));
        }
        let retired_anchor = if retired_store {
            Some(self.recheck_retired_opencode_store(artifact).await?)
        } else {
            None
        };
        if is_stand_artifact(artifact) {
            if !cfg!(windows) {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "handle deletion is unavailable on this platform",
                ));
            }
            owned_path
                .as_ref()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "stand directory is no longer held",
                    )
                })?
                .require_identity(&artifact.identity)?;
        }
        let agent = self
            .inner
            .store
            .lock()
            .await
            .get_agent(&artifact.agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        let path = self
            .checked_cleanup_artifact_path(&agent, artifact, true)
            .await?;
        let owned_path = require_same_cleanup_path(owned_path, &path)?;
        self.cleanup_check_git(
            &agent,
            &path,
            retired_store || artifact.is_owned_cleanup_child(),
        )
        .await?;
        if is_stand_artifact(artifact) {
            Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            {
                let store = self.inner.store.lock().await;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            return crate::stand_cleanup::apply_stand_artifact(
                &self.inner.data_root,
                owned_path,
                &artifact.identity,
            )
            .await
            .map(CleanupRemoval::Removed);
        }
        #[cfg(windows)]
        {
            let tree = open_cleanup_tree(
                owned_path,
                Duration::from_secs(120),
                is_cargo_target_artifact(artifact),
            )
            .await?;
            if tree.identity != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact directory was substituted",
                ));
            }
            if artifact.kind == ArtifactKind::DataDir {
                // Re-verify at apply time: a live private daemon or a process
                // holding the directory keeps it, even if the lock lapsed at
                // plan time.
                Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            }
            let store = self.inner.store.lock().await;
            self.check_cleanup_worker_shutdown()?;
            if let Some(anchor) = &retired_anchor {
                let current = store.retired_native_store_anchor(&artifact.agent)?;
                if current.generation != artifact.generation
                    || current.native_scope != anchor.native_scope
                    || current.native_ref != anchor.native_ref
                {
                    return Err(Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "retired store binding changed after verification",
                    ));
                }
            }
            let owned_tree =
                artifact.state == "ownership_root" || artifact.is_owned_cleanup_child();
            if (owned_tree || retired_store) && tree.contains_daemon_lock {
                return Err(Error::new(
                    ErrorCode::NestedDaemonLock,
                    "owned artifact root contains a private daemon.lock marker",
                ));
            }
            if store.cleanup_root_has_descendants(artifact)? {
                return Err(Error::new(
                    ErrorCode::ArtifactRootHasDescendants,
                    "owned artifact root still has retained descendants",
                ));
            }
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "cleanup authority or generation changed",
                ));
            }
            // The reservation fences Agent resume and another artifact
            // attempt after this dispatch check. The pinned tree owns removal
            // while the Store remains available to readers and other Agents.
            let router = self.clone();
            let delete =
                tokio::task::spawn_blocking(move || tree.remove(|| router.is_force_requested()));
            drop(store);
            delete
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Unknown, "cleanup deletion worker did not settle")
                })?
                .map(CleanupRemoval::Removed)
        }
        #[cfg(not(windows))]
        {
            let _ = owned_path;
            let _ = retired_anchor;
            Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ))
        }
    }

    /// Classify one retirement artifact: the planning gate (quiescence,
    /// then the bound-worktree blocker) runs before any preflight, so a
    /// borrowed or assignment-bound worktree stays `keep` and its row is
    /// never fenced `unknown` across a restart. The apply-time recheck in
    /// `cleanup_remove` stays as the second gate.
    async fn classify_retirement_artifact(&self, artifact: ArtifactView) -> CleanupCandidate {
        let mut candidate = CleanupCandidate {
            native_cascade: None,
            stopped_retirement: None,
            artifact,
            bytes: None,
            verdict: "keep".to_owned(),
            reason: "retirement_preflight".to_owned(),
            detail: None,
        };
        if let Err(error) = self.require_cleanup_ownership(&candidate.artifact).await {
            candidate.reason = error.code.as_str().to_owned();
            return candidate;
        }
        if candidate.artifact.kind == ArtifactKind::Worktree {
            self.classify_worktree(
                &mut candidate,
                false,
                true,
                false,
                Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
            )
            .await;
            return candidate;
        }
        let gate = self
            .inner
            .store
            .lock()
            .await
            .retirement_plan_gate(&candidate.artifact);
        match gate {
            Ok(None) => match self
                .cleanup_preflight(&candidate.artifact, CLEANUP_PLAN_MAX_PREFLIGHT)
                .await
            {
                Ok((bytes, absent)) => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else {
                        "retirement_owned_artifact"
                    }
                    .to_owned();
                    candidate.bytes = Some(bytes);
                }
                Err(error) => candidate.reason = error.code.as_str().to_owned(),
            },
            Ok(Some(reason)) => candidate.reason = reason.as_str().to_owned(),
            Err(error) => candidate.reason = error.code.as_str().to_owned(),
        }
        candidate
    }

    /// Retire one assignment Agent's build and temp directories and managed
    /// worktrees after its stop is applied, when the assignment opts in with
    /// `cleanup_on_retire`. This runs inline in the existing stop worker, not
    /// in a second executor: same authority check, same quiescence gate,
    /// same guarded deletion and the same retained receipts as an explicit
    /// `cleanup.plan` + `cleanup.apply` pair. Best effort: a gated-off or
    /// refused item simply stays registered.
    pub(in crate::router) async fn retire_assignment_cleanup(
        &self,
        agent_id: &str,
        generation: i64,
    ) {
        let key = match self
            .inner
            .store
            .lock()
            .await
            .assignment_key_for_agent(agent_id, generation)
        {
            Ok(key) => key,
            Err(_) => return,
        };
        let Some(key) = key else { return };
        let enabled = crate::config::load_automation_config(&self.inner.data_root)
            .map(|config| {
                config
                    .assignments
                    .get(&key)
                    .is_some_and(|assignment| assignment.cleanup_on_retire)
            })
            .unwrap_or(false);
        if !enabled {
            return;
        }
        let agent = match self.inner.store.lock().await.get_agent(agent_id) {
            Ok(Some(agent)) if agent.generation == generation => agent,
            _ => return,
        };
        if self.record_agent_artifacts(&agent).await.is_err() {
            // Backfill is best effort; registered artifacts still clean up.
        }
        let (inventory, retirement_truncated) = match self
            .inner
            .store
            .lock()
            .await
            .cleanup_retirement_inventory(&agent)
        {
            Ok((artifacts, truncated)) => (artifacts, truncated),
            Err(_) => return,
        };
        let mut plan = empty_cleanup_plan();
        plan.truncated |= retirement_truncated;
        for artifact in inventory {
            if plan.items.len() >= MAX_CLEANUP_ITEMS {
                plan.truncated = true;
                break;
            }
            plan.items
                .push(self.classify_retirement_artifact(artifact).await);
        }
        if !plan.items.iter().any(|item| item.verdict == "safe") {
            return;
        }
        if self
            .inner
            .store
            .lock()
            .await
            .retain_cleanup_plan("owner", &plan, now_ms())
            .is_err()
        {
            return;
        }
        let apply = CleanupApplyRequest {
            id: ulid::Ulid::generate().to_string(),
            plan_id: plan.plan_id.clone(),
            delete_remote: false,
            artifacts: None,
        };
        let (_, mut response, attempt) = match self.inner.store.lock().await.begin_cleanup_apply(
            "owner",
            &apply,
            now_ms(),
            false,
        ) {
            Ok(applied) => applied,
            Err(_) => return,
        };
        let Some(_attempt) = attempt else {
            return;
        };
        for (index, item) in plan.items.iter().enumerate() {
            if item.verdict != "safe" || response.items[index].outcome != "unknown" {
                continue;
            }
            let outcome = match self.cleanup_remove("owner", item, &apply, false).await {
                Ok(removal) => removal.outcome(&item.artifact.id),
                Err(error) => CleanupItemOutcome {
                    native_effects: Vec::new(),
                    artifact_id: item.artifact.id.clone(),
                    detail: None,
                    outcome: if error.code == ErrorCode::Unknown {
                        "unknown"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    bytes_reclaimed: 0,
                },
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            response.items[index] = outcome.clone();
            let _ = self.inner.store.lock().await.settle_cleanup_item(
                "owner",
                &apply,
                &response,
                &item.artifact,
                &outcome,
            );
        }
    }
}

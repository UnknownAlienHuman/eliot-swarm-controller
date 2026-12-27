use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;

enum NativeRecovery {
    Cascade(String, CleanupApplyRequest),
    Session(Box<(ArtifactView, Agent)>),
}

fn native_presence_subject(store: &eliot_store::Store, id: &str) -> Result<(ArtifactView, Agent)> {
    let artifact = store.unknown_cleanup_artifact(id)?;
    ownership::require_native_cleanup_ownership(store, &artifact)?;
    let agent = store
        .get_agent(&artifact.agent)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Artifact Agent is missing"))?;
    if artifact.kind != ArtifactKind::NativeSession
        || HarnessCapabilities::of(&agent.harness)
            .native_archive
            .is_none()
        || agent.profile_snapshot["harness"] != agent.harness
        || !swarm_created_session_agent(&agent)
        || agent.generation != artifact.generation
        || !store.artifact_reconciliation_quiescent(&artifact)?
    {
        return Err(Error::new(
            ErrorCode::ReadbackUnavailable,
            "Native custody cannot be verified for this generation",
        ));
    }
    Ok((artifact, agent))
}

impl Router {
    async fn read_native_presence(
        &self,
        (artifact, mut agent): (ArtifactView, Agent),
    ) -> Result<(ArtifactView, bool)> {
        {
            let store = self.inner.store.readers().snapshot()?;
            self.check_cleanup_worker_shutdown()?;
            // Live attempt leases exist only on the writer. Fence the exact
            // snapshot subject again before launching a native reader.
            if store.unknown_cleanup_artifact(&artifact.id)? != artifact
                || store.get_agent(&artifact.agent)?.as_ref() != Some(&agent)
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact or Agent changed before native readback",
                ));
            }
            ownership::require_native_cleanup_ownership(&store, &artifact)?;
        }
        // A failed start retains the exact subject on the artifact before the
        // Agent has a session binding. Never change the Agent row to adopt it.
        let reference = if artifact.purpose == "failed native start" {
            native_session_reference(&artifact)?
        } else {
            frozen_session_profile(&agent, &artifact)?.1
        };
        agent.native_scope = Some(artifact.identity.clone());
        let present = self
            .inner
            .plugin_host
            .native_session_present(&agent, &reference)
            .await?;
        Ok((artifact, present))
    }

    async fn reconcile_native_session(&self, id: String) -> Result<()> {
        let recovery = self
            .read_snapshot(move |store| {
                if let Some((principal, request, _)) = store.pending_native_cleanup(&id)? {
                    return Ok(NativeRecovery::Cascade(principal, request));
                }
                Ok(NativeRecovery::Session(Box::new(native_presence_subject(
                    store, &id,
                )?)))
            })
            .await?;
        let subject = match recovery {
            NativeRecovery::Session(subject) => *subject,
            NativeRecovery::Cascade(principal, request) => {
                let mut store = self.inner.store.admission().await;
                if let Ok(worker) = self.claim_cleanup_worker(&request.id)
                    && let Some((plan, response)) =
                        store.reconcile_cleanup_receipt(&principal, &request)?
                {
                    self.resume_native_apply(
                        worker, &mut store, &principal, &request, &plan, &response,
                    )?;
                }
                return Ok(());
            }
        };
        let (artifact, present) = self.read_native_presence(subject).await?;
        let mut store = self.inner.store.admission().await;
        self.check_cleanup_worker_shutdown()?;
        ownership::require_native_cleanup_ownership(&store, &artifact)?;
        store.settle_native_session_readback(&artifact, present, now_ms())?;
        self.cleanup_wake().notify_one();
        Ok(())
    }

    pub(crate) async fn reconcile_native_sessions(
        &self,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        self.recover_custody_pages(
            shutdown,
            eliot_store::Store::unknown_native_sessions,
            |id| async move {
                if let Err(error) = self.reconcile_native_session(id.clone()).await {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.native_session_readback_failed",
                        &[("artifact_id", &id)],
                        Some(&error),
                    );
                }
            },
        )
        .await
    }

    // Page only the inventory. Keep polling earlier work while fetching the
    // next snapshot, without making later IDs wait for a slow native process.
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

    pub(super) async fn reconcile_missing_directories(
        &self,
        items: &mut [CleanupCandidate],
    ) -> Result<()> {
        let mut unknown = items
            .iter_mut()
            .filter(|item| {
                item.artifact.state == "unknown"
                    && eliot_store::Store::generation_directory(&item.artifact)
            })
            .peekable();
        if unknown.peek().is_none() {
            return Ok(());
        }
        let probes = self.inner.store.read(|store| {
            Ok(unknown
                .map(|item| {
                    let owned = self.cleanup_ownership(&item.artifact, false, Some(store));
                    (item, owned)
                })
                .collect::<Vec<_>>())
        })?;
        for (item, owned) in probes {
            let artifact = &item.artifact;
            let result = async {
                let _owned = owned?;
                let Some((missing, parent)) = self.observe_cleanup_directory_absence(artifact)?
                else {
                    return Ok(None);
                };
                let mut store = self.inner.store.admission().await;
                self.check_cleanup_worker_shutdown()?;
                crate::workspace_git::confirm_worktree_absence(&missing, &parent)?;
                store
                    .settle_missing_generation_directory(artifact, now_ms())
                    .map(Some)
            }
            .await;
            match result {
                Ok(Some(removed)) => item.artifact = removed,
                Ok(None) => {}
                Err(error) => item.reason = error.code.as_str().to_owned(),
            }
        }
        Ok(())
    }

    pub(in crate::router) async fn artifact_reconcile(
        &self,
        params: RpcParams<'_, ArtifactReconcileRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ArtifactView>> {
        require_owner(principal)?;
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "artifact.reconcile",
                ArtifactReconcileRequest::validate,
            )
        })?;
        let payload = encoded(&request)?;
        let artifact = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(replay) = store.cleanup_replay::<ArtifactView>(
                "owner",
                &request.id,
                "artifact.reconcile",
                &payload,
            )? {
                return cleanup_reply(replay);
            }
            self.check_cleanup_admission()?;
            let artifact = store.unknown_cleanup_artifact(&request.artifact)?;
            if !store.artifact_reconciliation_quiescent(&artifact)? {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "artifact Agent custody is still active",
                ));
            }
            artifact
        };
        if matches!(
            artifact.kind,
            ArtifactKind::Worktree | ArtifactKind::Branch | ArtifactKind::ProjectRegistration
        ) || artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "artifact has separate workspace, Git or generation-root custody",
            ));
        }
        let mut absence = None;
        let mut present = None;
        let native = artifact.kind == ArtifactKind::NativeSession;
        let (artifact, native_absent) = if native && request.release_custody.is_none() {
            let subject = self
                .read_snapshot(move |store| native_presence_subject(store, &artifact.id))
                .await?;
            let (observed, present) = self.read_native_presence(subject).await?;
            (observed, !present)
        } else {
            (artifact, false)
        };
        if request.release_custody.is_none() && !native {
            let (_, absent) = self
                .cleanup_preflight(&artifact, CLEANUP_PLAN_MAX_PREFLIGHT)
                .await?;
            if absent {
                let observed = self
                    .observe_cleanup_directory_absence(&artifact)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::IdentityChanged, "artifact directory reappeared")
                    })?;
                crate::workspace_git::wait_for_absence_grace(
                    Instant::now() + CLEANUP_ABSENCE_OBSERVATION_BUDGET,
                )
                .await?;
                absence = Some(observed);
            } else {
                present = self.require_cleanup_ownership(&artifact)?;
            }
        }
        let mut store = self.inner.store.admission().await;
        self.check_cleanup_admission()?;
        if native && request.release_custody.is_none() {
            ownership::require_native_cleanup_ownership(&store, &artifact)?;
        }
        if let Some((missing, parent)) = &absence {
            crate::workspace_git::confirm_worktree_absence(missing, parent)?;
        }
        if let Some(path) = &present {
            path.require_identity(&artifact.identity)?;
        }
        let settled = store.reconcile_cleanup_artifact(
            &artifact,
            &request,
            native_absent || absence.is_some(),
            now_ms(),
        )?;
        self.cleanup_wake().notify_one();
        cleanup_reply(settled)
    }
}

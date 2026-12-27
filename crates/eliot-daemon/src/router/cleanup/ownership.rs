use super::*;
use crate::workspaces::require_managed_cleanup_path;
use eliot_core::ErrorCode;
use eliot_plugin::protocol::RetiredNativeStore;
use eliot_plugin::session::paths_equal;

pub(super) fn is_retired_opencode_store(artifact: &ArtifactView) -> bool {
    artifact.kind == ArtifactKind::DataDir
        && artifact.purpose == SWARM_RETIRED_OPENCODE_STORE_PURPOSE
}

pub(super) fn require_native_cleanup_ownership(
    store: &impl crate::rpc_latency::StoreChecks,
    artifact: &ArtifactView,
) -> Result<()> {
    if !store.owns_native_session(artifact)? {
        return Err(Error::new(
            ErrorCode::NativeSessionForeign,
            format!(
                "native session {} has no local custody binding",
                artifact.id
            ),
        ));
    }
    Ok(())
}

impl Router {
    pub(super) async fn register_retired_opencode_store(&self, id: &str) -> Result<()> {
        if !cfg!(windows) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ));
        }
        let anchor = self
            .inner
            .store
            .read(|snapshot| snapshot.retired_native_store_anchor(id))?;
        let path = self.retired_store_path(&anchor)?;
        let identity = directory_identity(path.path())?;
        path.require_identity(&identity)?;
        let proof = self
            .inner
            .plugin_host
            .verify_retired_native_store(&anchor)
            .await?;
        check_retired_store_proof(&anchor, &proof, &path)?;
        self.inner
            .store
            .record_retired_native_store(
                ArtifactView {
                    id: ulid::Ulid::generate().to_string(),
                    agent: anchor.id.clone(),
                    generation: anchor.generation,
                    project: anchor.project.clone(),
                    tree: Vec::new(),
                    path: path.path().to_string_lossy().into_owned(),
                    kind: ArtifactKind::DataDir,
                    purpose: SWARM_RETIRED_OPENCODE_STORE_PURPOSE.to_owned(),
                    identity,
                    created_at: now_ms(),
                    expires_at: None,
                    state: "registered".to_owned(),
                    git: None,
                    reconciliation: None,
                },
                &anchor,
            )
            .await
    }

    fn retired_store_path(&self, anchor: &Agent) -> Result<CleanupPath> {
        self.retired_store_path_with(anchor, CleanupPath::open)
    }

    fn retired_store_path_with(
        &self,
        anchor: &Agent,
        open: fn(&Path) -> Result<CleanupPath>,
    ) -> Result<CleanupPath> {
        let root = &self.inner.data_root;
        let expected = if legacy_shared_store(anchor) {
            root.join("native-login").join(&anchor.harness)
        } else {
            root.join("plugins")
                .join(format!("{}-{}", anchor.harness, anchor.id))
                .join("data")
        };
        let path = open(&expected)?;
        if !path.in_root(root)? {
            return Err(Error::new(
                ErrorCode::ArtifactRootForeign,
                "retired store is outside this daemon's root",
            ));
        }
        Ok(path)
    }

    pub(super) async fn recheck_retired_opencode_store(
        &self,
        artifact: &ArtifactView,
    ) -> Result<Agent> {
        let anchor = self
            .inner
            .store
            .read(|snapshot| snapshot.retired_native_store_anchor(&artifact.agent))?;
        let path = self.retired_store_path(&anchor)?;
        path.require_identity(&artifact.identity)?;
        let proof = self
            .inner
            .plugin_host
            .verify_retired_native_store(&anchor)
            .await?;
        check_retired_store_proof(&anchor, &proof, &path)?;
        Ok(anchor)
    }

    pub(super) fn require_cleanup_ownership(
        &self,
        artifact: &ArtifactView,
    ) -> Result<Option<CleanupPath>> {
        self.cleanup_ownership(artifact, false, None)
    }

    pub(super) fn cleanup_ownership(
        &self,
        artifact: &ArtifactView,
        measurement: bool,
        snapshot: Option<&eliot_store::Store>,
    ) -> Result<Option<CleanupPath>> {
        let fresh = || {
            snapshot
                .is_none()
                .then(|| self.inner.store.readers().snapshot())
                .transpose()
        };
        let open = if measurement {
            CleanupPath::open_for_measurement
        } else {
            CleanupPath::open
        };
        let data_root = &self.inner.data_root;
        if is_retired_opencode_store(artifact) {
            let reader = fresh()?;
            let store = snapshot.or(reader.as_deref()).expect("cleanup reader");
            let anchor = store.retired_native_store_anchor(&artifact.agent)?;
            if anchor.generation != artifact.generation
                || !store.artifact_registered_here(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::ArtifactRootForeign,
                    "retired store has no matching local custody record",
                ));
            }
            let path = self.retired_store_path_with(&anchor, open)?;
            if !paths_equal(path.path(), Path::new(&artifact.path)) {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "retired store path changed",
                ));
            }
            return Ok(Some(path));
        }
        match artifact.kind {
            ArtifactKind::Worktree if measurement => {
                let path = open(Path::new(&artifact.path))?;
                if !path.in_root(&data_root.join("worktrees"))? {
                    return Err(Error::new(
                        ErrorCode::WorktreeRootForeign,
                        "worktree is outside this daemon's managed root",
                    ));
                }
                return Ok(Some(path));
            }
            ArtifactKind::Worktree => {
                return require_managed_cleanup_path(data_root, Path::new(&artifact.path))
                    .map(|()| None);
            }
            ArtifactKind::Branch => {
                let git = artifact.git.as_ref().ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "branch Git binding absent")
                })?;
                return require_managed_cleanup_path(data_root, Path::new(&git.worktree))
                    .map(|()| None);
            }
            ArtifactKind::NativeSession => {
                let reader = fresh()?;
                let store = snapshot.or(reader.as_deref()).expect("cleanup reader");
                require_native_cleanup_ownership(store, artifact)?;
                return Ok(None);
            }
            ArtifactKind::ProjectRegistration => return Ok(None),
            _ => {}
        }
        let path = Path::new(&artifact.path);
        validate_cleanup_path(path)?;
        let path = open(path)?;
        for local in ["artifacts", "plugins"] {
            if path.in_root(&data_root.join(local))? {
                return Ok(Some(path));
            }
        }
        // Implicit chat roots are derived from the daemon's data directory.
        // A shared configured chat root is only usable through a bound row.
        if artifact.purpose == "Swarm chat directory"
            && let Ok(root) = crate::config::validate_chats_location(data_root, None)
            && path.in_root(&root)?
        {
            return Ok(Some(path));
        }
        let root = {
            let reader = fresh()?;
            let store = snapshot.or(reader.as_deref()).expect("cleanup reader");
            if store.artifact_registered_here(artifact)? {
                return Ok(Some(path));
            }
            let root = store.agent_artifact_root(&artifact.agent, artifact.generation)?;
            match root {
                Some(root) if store.artifact_registered_here(&root)? => Some(root),
                _ => None,
            }
        };
        if let Some(root) = root
            && path.in_root(Path::new(&root.path))?
        {
            return Ok(Some(path));
        }
        Err(Error::new(
            ErrorCode::ArtifactRootForeign,
            "artifact is outside this daemon's roots and has no local custody binding",
        ))
    }
}

fn check_retired_store_proof(
    anchor: &Agent,
    proof: &RetiredNativeStore,
    path: &CleanupPath,
) -> Result<()> {
    if proof.shared != legacy_shared_store(anchor) || !paths_equal(path.path(), &proof.path) {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "retired store proof resolved a different directory",
        ));
    }
    Ok(())
}

fn legacy_shared_store(agent: &Agent) -> bool {
    agent
        .native_scope
        .as_deref()
        .is_some_and(|scope| scope.starts_with("opencode-login-store:"))
}

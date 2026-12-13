use super::*;

impl PluginHost {
    pub(super) fn create_instance_dir(&self, key: &AgentKey) -> Result<(PathBuf, String)> {
        let (path, credential) = self.create_instance_dir_with_policy(key, true)?;
        let credential = credential.ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "standard plugin instance was created without its credential",
            )
        })?;
        Ok((path, credential))
    }

    pub(super) fn create_discovery_instance_dir(&self, key: &AgentKey) -> Result<PathBuf> {
        self.create_instance_dir_with_policy(key, false)
            .map(|(path, _)| path)
    }

    fn create_instance_dir_with_policy(
        &self,
        key: &AgentKey,
        create_credential: bool,
    ) -> Result<(PathBuf, Option<String>)> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            self.create_instance_dir_with(key, create_credential, |path| {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            })
        }
        #[cfg(not(unix))]
        {
            self.create_instance_dir_with(key, create_credential, |_| Ok(()))
        }
    }

    pub(super) async fn register_plugin_instance_dir(
        &self,
        agent: &Agent,
        path: &Path,
    ) -> Result<PathBuf> {
        let path = self.canonical_plugin_instance_dir(path)?;
        let path_text = path.to_string_lossy().into_owned();
        let identity = crate::platform::script_file::directory_identity(&path)?;
        let mut store = self.state.store.lock().await;
        let current = store.get_agent(&agent.id)?.ok_or_else(|| {
            Error::new(ErrorCode::StaleGeneration, "plugin Agent generation absent")
        })?;
        if current.generation != agent.generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "plugin Agent generation changed before instance registration",
            ));
        }
        let artifact = ArtifactView {
            reconciliation: None,
            id: Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: path_text.clone(),
            kind: ArtifactKind::Other,
            purpose: "Swarm plugin instance directory".to_owned(),
            identity: identity.clone(),
            created_at: now_ms(),
            expires_at: None,
            state: "registered".to_owned(),
            git: None,
        };
        store.record_known_artifact(artifact)?;
        let Some(readback) = store.known_artifact_path(&path_text)? else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "plugin instance ownership was not retained",
            ));
        };
        if readback.agent != agent.id
            || readback.generation != agent.generation
            || readback.kind != ArtifactKind::Other
            || readback.purpose != "Swarm plugin instance directory"
            || readback.identity != identity
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "plugin instance ownership readback changed",
            ));
        }
        Ok(path)
    }

    pub(super) async fn repair_plugin_instance_dir(
        &self,
        agent: &Agent,
        path: &Path,
    ) -> Result<()> {
        let path = self.canonical_plugin_instance_dir(path)?;
        let path_text = path.to_string_lossy().into_owned();
        let identity = crate::platform::script_file::directory_identity(&path)?;
        {
            let store = self.state.store.lock().await;
            let Some(readback) = store.known_artifact_path(&path_text)? else {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "plugin instance ownership is absent before ACL repair",
                ));
            };
            if readback.agent != agent.id
                || readback.generation != agent.generation
                || readback.kind != ArtifactKind::Other
                || readback.purpose != "Swarm plugin instance directory"
                || readback.identity != identity
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "plugin instance ownership changed before ACL repair",
                ));
            }
        }

        let foreign_aces = crate::platform::repair_managed_dir_acl(&path)?;
        if foreign_aces.is_empty() {
            return Ok(());
        }
        let secrets: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        let policy = SecretPolicy::new(secrets);
        self.state
            .acl_notices
            .report(&self.state.store, &self.state.bus, &policy, foreign_aces)
            .await;
        Ok(())
    }

    fn plugin_instance_root(&self) -> Result<PathBuf> {
        let data_root = std::fs::canonicalize(&self.state.data_root)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon data root is unavailable"))?;
        let path = self.state.data_root.join("plugins");
        crate::git_monitor::reject_links(&path)?;
        let plugins = std::fs::canonicalize(&path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "plugin instance root is unavailable",
            )
        })?;
        crate::git_monitor::reject_links(&plugins)?;
        if plugins.parent() != Some(data_root.as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance root is outside the daemon data directory",
            ));
        }
        Ok(plugins)
    }

    pub(super) fn canonical_plugin_instance_dir(&self, path: &Path) -> Result<PathBuf> {
        crate::git_monitor::reject_links(path)?;
        let plugins = self.plugin_instance_root()?;
        let path = std::fs::canonicalize(path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "plugin instance directory unavailable",
            )
        })?;
        crate::git_monitor::reject_links(&path)?;
        if path.parent() != Some(plugins.as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance directory is outside the daemon-managed plugin root",
            ));
        }
        Ok(path)
    }

    fn create_instance_dir_with(
        &self,
        key: &AgentKey,
        create_credential: bool,
        restrict: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<(PathBuf, Option<String>)> {
        let parent = self.state.data_root.join("plugins");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            std::fs::DirBuilder::new()
                .mode(0o700)
                .recursive(true)
                .create(&parent)
                .map_err(|error| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        format!("create plugin instance root: {error}"),
                    )
                })?;
            self.plugin_instance_root()?;
            if parent.is_dir() {
                std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).map_err(
                    |error| {
                        Error::new(
                            ErrorCode::PlatformIo,
                            format!("restrict plugin instance root: {error}"),
                        )
                    },
                )?;
            }
        }
        #[cfg(not(unix))]
        {
            // A new daemon-owned parent starts protected so children inherit
            // only safe entries. An existing parent stays the timer's repair
            // job; the canonical checks below still own admission.
            match std::fs::symlink_metadata(&parent) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    crate::platform::windows::create_private_directory(&parent).map_err(
                        |error| {
                            Error::new(
                                ErrorCode::PlatformIo,
                                format!("create plugin instance root: {error}"),
                            )
                        },
                    )?;
                }
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("inspect plugin instance root: {error}"),
                    ));
                }
            }
            self.plugin_instance_root()?;
        }
        let instance_dir = parent.join(format!(
            "{}-g{}-{}",
            key.id,
            key.generation,
            Ulid::generate()
        ));
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&instance_dir)
                .map_err(|error| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        format!("create plugin instance directory: {error}"),
                    )
                })?;
        }
        #[cfg(not(unix))]
        {
            // Create with the explicit protected DACL so the lifecycle repair
            // below finds nothing to remove and logs nothing. A raced
            // existing directory is never adopted.
            if !crate::platform::windows::create_private_directory(&instance_dir).map_err(
                |error| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        format!("create plugin instance directory: {error}"),
                    )
                },
            )? {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    "plugin instance directory already exists",
                ));
            }
        }
        if let Err(error) = restrict(&instance_dir) {
            remove_empty_instance_dir(&instance_dir);
            return Err(Error::new(
                ErrorCode::PlatformIo,
                format!("restrict plugin instance directory: {error}"),
            ));
        }
        let credential =
            create_credential.then(|| format!("{}{}", Ulid::generate(), Ulid::generate()));
        Ok((instance_dir, credential))
    }

    /// Managed scratch for one agent generation: `<artifact-root>/scratch`.
    /// The artifact-root row is the custody record; the scratch directory
    /// rides inside it and is removed with the agent's artifacts. Fails
    /// closed when the root is missing or replaced.
    pub(super) async fn ensure_agent_scratch(
        &self,
        agent_id: &str,
        generation: i64,
    ) -> Result<String> {
        let root = self
            .state
            .store
            .lock()
            .await
            .agent_artifact_root(agent_id, generation)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Agent has no Swarm-created artifact root",
                )
            })?;
        let path = std::fs::canonicalize(&root.path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))?;
        if crate::platform::script_file::directory_identity(&path)? != root.identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Agent artifact root changed",
            ));
        }
        let scratch = path.join("scratch");
        std::fs::create_dir_all(&scratch)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "agent scratch unavailable"))?;
        let scratch = scratch
            .to_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "agent scratch path is not Unicode"))?;
        Ok(eliot_core::display_path(scratch))
    }
}

/// Remove exactly a generated instance directory while it is still empty.
/// `remove_dir` refuses nonempty or missing paths; this never deletes recursively.
pub(super) fn remove_empty_instance_dir(path: &Path) {
    let _ = std::fs::remove_dir(path);
}

/// Remove one registered plugin instance only after its exact generation is
/// terminal and quiescent.
/// The filesystem operation remains empty-only and follows both path and inode
/// custody checks so plugin data and substituted directories are preserved.
pub(super) async fn remove_empty_instance_dir_after_generation_end(
    state: &Weak<HostState>,
    key: &AgentKey,
    path: &Path,
    start_command_id: &str,
    progress: &mut watch::Receiver<u64>,
) {
    let Some(host_state) = state.upgrade() else {
        return;
    };
    let Ok(data_root) = std::fs::canonicalize(&host_state.data_root) else {
        return;
    };
    let plugin_root_path = host_state.data_root.join("plugins");
    if crate::git_monitor::reject_links(&plugin_root_path).is_err() {
        return;
    }
    let Ok(plugin_root) = std::fs::canonicalize(&plugin_root_path) else {
        return;
    };
    if crate::git_monitor::reject_links(&plugin_root).is_err()
        || plugin_root.parent() != Some(data_root.as_path())
        || plugin_root.file_name().and_then(|name| name.to_str()) != Some("plugins")
    {
        return;
    }
    let Ok(path) = std::fs::canonicalize(path) else {
        return;
    };
    if crate::git_monitor::reject_links(&path).is_err()
        || path.parent() != Some(plugin_root.as_path())
    {
        return;
    }
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    let prefix = format!("{}-g{}-", key.id, key.generation);
    let Some(instance_id_text) = name.strip_prefix(&prefix) else {
        return;
    };
    let Ok(instance_id) = Ulid::from_string(instance_id_text) else {
        return;
    };
    if instance_id.to_string() != instance_id_text {
        return;
    }
    let path_text = path.to_string_lossy().into_owned();
    let Ok(identity) = crate::platform::script_file::directory_identity(&path) else {
        return;
    };
    let settle_deadline = Instant::now() + STOP_GRACE;
    loop {
        let Some(host_state) = state.upgrade() else {
            return;
        };
        let mut store = host_state.store.lock().await;
        let Ok(Some(agent)) = store.get_agent(&key.id) else {
            return;
        };
        if agent.generation != key.generation {
            return;
        }
        let start_pending = store
            .get_command(start_command_id)
            .ok()
            .flatten()
            .is_some_and(|command| !command.state.is_terminal());
        let stop_pending = store
            .generation_has_open_stop(&key.id, key.generation)
            .unwrap_or(false);
        let cleanup_terminal = agent.state == eliot_core::AgentState::Stopped
            || agent.state == eliot_core::AgentState::Failed
            || (agent.is_automatic_provider_probe() && agent.state == eliot_core::AgentState::Lost);
        if !cleanup_terminal {
            if !start_pending && !stop_pending {
                return;
            }
            drop(store);
            if !matches!(
                timeout_at(settle_deadline, progress.changed()).await,
                Ok(Ok(()))
            ) {
                return;
            }
            continue;
        }
        let Ok(Some(artifact)) = store.known_artifact_path(&path_text) else {
            return;
        };
        if artifact.agent != key.id
            || artifact.generation != key.generation
            || artifact.kind != ArtifactKind::Other
            || artifact.purpose != "Swarm plugin instance directory"
            || artifact.path != path_text
            || artifact.identity != identity
            || artifact.state != "registered"
        {
            return;
        }
        if !store.cleanup_agent_quiescent(&artifact).unwrap_or(false) {
            drop(store);
            if !matches!(
                timeout_at(settle_deadline, progress.changed()).await,
                Ok(Ok(()))
            ) {
                return;
            }
            continue;
        }
        if crate::git_monitor::reject_links(&path).is_err()
            || std::fs::canonicalize(&path).ok().as_deref() != Some(path.as_path())
            || crate::platform::script_file::directory_identity(&path)
                .ok()
                .as_deref()
                != Some(artifact.identity.as_str())
        {
            return;
        }
        match std::fs::remove_dir(&path) {
            Ok(()) => {
                if let Err(error) = store.settle_empty_plugin_instance_removal(&artifact) {
                    record_plugin_instance_cleanup_error(&host_state, key, &error);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if let Err(error) = store.settle_empty_plugin_instance_removal(&artifact) {
                    record_plugin_instance_cleanup_error(&host_state, key, &error);
                }
            }
            Err(error) => {
                let nonempty = std::fs::read_dir(&path)
                    .ok()
                    .is_some_and(|mut entries| entries.next().is_some());
                if !nonempty {
                    let error = Error::new(
                        ErrorCode::PlatformIo,
                        format!("remove empty plugin instance directory: {error}"),
                    );
                    record_plugin_instance_cleanup_error(&host_state, key, &error);
                }
            }
        }
        return;
    }
}

fn record_plugin_instance_cleanup_error(state: &HostState, key: &AgentKey, error: &Error) {
    let secrets: Vec<_> = state.secrets.lock_recover().iter().cloned().collect();
    let policy = eliot_core::SecretPolicy::new(secrets);
    let generation = key.generation.to_string();
    crate::logging::record(
        &policy,
        "daemon.plugin_instance_cleanup_failed",
        &[
            ("agent", key.id.as_str()),
            ("generation", generation.as_str()),
        ],
        Some(error),
    );
}

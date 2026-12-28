use super::*;
use crate::platform::script_file::{self, Directory};
use crate::rpc_latency::StoreChecks as _;

/// Stable local containment and instance key, not an Agent id.
pub(super) fn task_scope_key(scope: &eliot_core::CommandScope) -> String {
    format!("task-{}-{}", scope.task, scope.attempt_id)
}

impl PluginHost {
    #[cfg(windows)]
    pub(crate) async fn reconcile_task_instances(&self, task: String) -> Result<()> {
        let rows = crate::common::read_snapshot(&self.state.projection_readers, move |store| {
            store.retired_task_instances(Some(&task))
        })
        .await?;
        let mut first_error = None;
        for (start, binding) in rows {
            if let Err(error) = self.remove_retired_task_instance(&start, &binding).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    #[cfg(windows)]
    async fn remove_retired_task_instance(
        &self,
        start: &eliot_core::CommandScope,
        binding: &eliot_store::TaskInstanceBinding,
    ) -> Result<()> {
        let key = task_scope_key(start);
        let prefix = format!("{key}-g{}-", start.r#gen);
        let path = Path::new(&binding.leaf);
        let mut components = path.components();
        if !matches!(components.next(), Some(std::path::Component::Normal(_)))
            || components.next().is_some()
            || !binding
                .leaf
                .strip_prefix(&prefix)
                .is_some_and(|leaf| Ulid::from_string(leaf).is_ok_and(|id| id.to_string() == leaf))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Invalid retained Task plugin instance name",
            ));
        }
        let root = self.plugin_instance_root()?;
        let target = root.join(&binding.leaf);
        let parent = binding.parent_identity.clone();
        let directory = binding.directory_identity.clone();
        tokio::task::spawn_blocking(move || {
            script_file::cleanup::remove_task_instance(&target, &parent, &directory)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Task instance cleanup stopped"))??;
        // The Antigravity native home is shared by every start of the
        // Attempt generation, so one drained receipt cannot authorize it.
        // Remove it before settling the row: if the removal fails or the
        // daemon dies between the steps, the row stays and a later pass
        // retries. Settling first would lose the receipt permanently.
        self.remove_retired_attempt_home(start).await?;
        self.state
            .store
            .settle_task_instance_removal(start, binding)
            .await?;
        Ok(())
    }

    /// Remove the shared Antigravity native home (`<attempt>-g<gen>-agy`)
    /// only when the whole Attempt generation is closed: the Attempt is
    /// stopped or parked on a done/cancelled Task so no new Runtime can be
    /// admitted for it (admission requires a starting or running Attempt,
    /// and a parked Attempt of a terminal Task cannot resume), no Runtime
    /// is attached for its scope in this daemon, and no sibling retired
    /// rows remain for the generation. Task done/cancelled alone is not
    /// enough: Cancel commits before the family exits and a replacement
    /// can share the home. The drained receipts that select the rows are
    /// themselves the per-start exit proofs.
    #[cfg(windows)]
    async fn remove_retired_attempt_home(&self, start: &eliot_core::CommandScope) -> Result<()> {
        if !start
            .attempt_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Invalid retained Task plugin instance name",
            ));
        }
        let root = self.plugin_instance_root()?;
        let home = root.join(format!("{}-g{}-agy", start.attempt_id, start.r#gen));
        let closed = self.state.store.read(|snapshot| {
            let terminal = matches!(
                snapshot.task_definition(&start.task)?.0.status,
                eliot_core::api::TaskStatus::Done | eliot_core::api::TaskStatus::Cancelled
            );
            if !terminal {
                return Ok(false);
            }
            let attempt_closed = snapshot.task_runtime_intent(start)?.is_some_and(|intent| {
                matches!(
                    intent.attempt.status,
                    eliot_core::AttemptStatus::Stopped | eliot_core::AttemptStatus::Parked
                )
            });
            if !attempt_closed {
                return Ok(false);
            }
            let siblings = snapshot.retired_task_instances(Some(&start.task))?;
            Ok(!siblings.iter().any(|(sibling, _)| {
                sibling.r#gen == start.r#gen
                    && sibling.attempt_id == start.attempt_id
                    && sibling.op_id != start.op_id
            }))
        })?;
        if !closed {
            return Ok(());
        }
        if self
            .state
            .running
            .lock_recover()
            .task(&start.execution_scope())
            .is_some()
        {
            return Ok(());
        }
        tokio::task::spawn_blocking(move || script_file::cleanup::remove_task_native_home(&home))
            .await
            .map_err(|_| Error::new(ErrorCode::Unavailable, "Task instance cleanup stopped"))??;
        Ok(())
    }

    pub(super) fn create_instance_dir(&self, key: &AgentKey) -> Result<(PathBuf, String)> {
        let path = self.create_discovery_instance_dir(key)?;
        Ok((path, format!("{}{}", Ulid::generate(), Ulid::generate())))
    }

    #[cfg(windows)]
    pub(super) fn create_task_instance_dir(
        &self,
        key: &AgentKey,
    ) -> Result<(PathBuf, String, Option<eliot_store::TaskInstanceBinding>)> {
        let instance = self.instance_path(key, Ulid::generate());
        crate::platform::windows::create_private_directory(&self.state.data_root.join("plugins"))?;
        let parent = Directory::open(&self.plugin_instance_root()?)?;
        let leaf = instance
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "invalid Task plugin instance name"))?;
        let child = parent.create_private_child(leaf)?;
        let binding = parent
            .creation_identity()
            .ok()
            .zip(child.creation_identity().ok())
            .map(
                |(parent_identity, directory_identity)| eliot_store::TaskInstanceBinding {
                    leaf: leaf.to_owned(),
                    parent_identity,
                    directory_identity,
                },
            );
        Ok((
            instance,
            format!("{}{}", Ulid::generate(), Ulid::generate()),
            binding,
        ))
    }

    pub(super) async fn register_plugin_instance_dir(
        &self,
        agent: &Agent,
        path: &Path,
    ) -> Result<PathBuf> {
        let path = self.canonical_plugin_instance_dir(path)?;
        let identity = script_file::directory_identity(&path)?;
        let artifact = ArtifactView {
            reconciliation: None,
            id: Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: path.to_string_lossy().into_owned(),
            kind: ArtifactKind::Other,
            purpose: "Swarm plugin instance directory".to_owned(),
            identity,
            created_at: now_ms(),
            expires_at: None,
            state: "registered".to_owned(),
            git: None,
        };
        // record_known_artifact checks the current generation under the same lock.
        let registration = artifact.clone();
        {
            let mut store = self.state.store.admission().await;
            store.record_known_artifact(registration)?;
            if !store.cleanup_artifact_matches_registration(&artifact)? {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "plugin instance ownership changed",
                ));
            }
        }
        self.pinned_instance(&path, &agent.id, agent.generation, &artifact.identity)?;
        let foreign_aces = crate::platform::repair_managed_dir_acl(&path)?;
        if !foreign_aces.is_empty() {
            let secrets: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
            let policy = SecretPolicy::new(secrets);
            self.state
                .acl_notices
                .report(
                    &self.state.store,
                    &self.state.bus,
                    &policy,
                    &self.state.data_root,
                    foreign_aces,
                )
                .await;
        }
        Ok(path)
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
        if plugins.parent() != Some(data_root.as_path())
            || plugins.file_name().is_none_or(|name| name != "plugins")
        {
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

    fn checked_instance_dir(&self, path: &Path, owner: &str, generation: i64) -> Result<PathBuf> {
        let path = self.canonical_plugin_instance_dir(path)?;
        let suffix = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(&format!("{owner}-g{generation}-")));
        if !suffix
            .is_some_and(|id| Ulid::from_string(id).is_ok_and(|parsed| parsed.to_string() == id))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance generation is invalid",
            ));
        }
        Ok(path)
    }

    fn pinned_instance(
        &self,
        path: &Path,
        owner: &str,
        generation: i64,
        identity: &str,
    ) -> Result<Directory> {
        let dir = Directory::open(&self.checked_instance_dir(path, owner, generation)?)?;
        if dir.identity()? != identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "plugin instance directory binding changed",
            ));
        }
        Ok(dir)
    }

    /// The pinned parent and byte-for-byte recheck confine retirement to one bundled file.
    #[cfg(any(windows, target_os = "linux"))]
    pub(super) fn retire_instance_file(
        &self,
        key: &AgentKey,
        path: &Path,
        identity: &str,
        file: eliot_core::api::RetiredInstanceFile,
    ) {
        let retire = || -> Result<()> {
            let mut dir = self.pinned_instance(path, &key.id, key.generation, identity)?;
            for name in file.directories {
                let Some(child) = dir.open_chat_child(name)? else {
                    return Ok(());
                };
                dir = child;
            }
            if let Ok(mut handle) = dir.file(file.name) {
                let bytes = script_file::read(&mut handle)?;
                drop(handle);
                let digest = eliot_core::api::inference::sha256_hex(&bytes);
                if file.sha256.contains(&digest.as_str()) {
                    dir.remove_file(file.name, &bytes)?;
                }
            }
            Ok(())
        };
        if let Err(error) = retire() {
            record_plugin_instance_cleanup_error(&self.state, key, &error);
        }
    }

    pub(super) fn create_discovery_instance_dir(&self, key: &AgentKey) -> Result<PathBuf> {
        let instance = self.instance_path(key, Ulid::generate());
        self.create_instance_dir_at(&instance)?;
        Ok(instance)
    }

    fn instance_path(&self, key: &AgentKey, id: Ulid) -> PathBuf {
        self.state
            .data_root
            .join("plugins")
            .join(format!("{}-g{}-{id}", key.id, key.generation))
    }

    pub(super) async fn reserve_reader_instance_dir(
        &self,
        key: &AgentKey,
        scope: Option<eliot_core::ExecutionScope>,
    ) -> Result<(PathBuf, eliot_store::ScratchArtifact)> {
        let id = Ulid::generate();
        let instance = self.instance_path(key, id);
        let owner = eliot_store::ScratchOwner::Reader {
            scope,
            reader_id: id.to_string(),
        };
        let store = &self.state.store;
        let row = store.reserve_scratch(owner, &instance).await?;
        let created = self
            .create_instance_dir_at(&instance)
            .and_then(|()| script_file::directory_identity(&instance));
        match created {
            Ok(identity) => Ok((instance, store.bind_scratch(&row, &identity).await?)),
            Err(error) => {
                store
                    .settle_scratch(
                        &row,
                        eliot_store::ScratchOutcome::Orphan(
                            "Reader creation did not establish directory identity.",
                        ),
                    )
                    .await?;
                Err(error)
            }
        }
    }

    fn create_instance_dir_at(&self, instance: &Path) -> Result<()> {
        let parent = self.state.data_root.join("plugins");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            let io = |error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("prepare plugin instance: {error}"),
                )
            };
            let restrict = |path: &Path| {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            };
            std::fs::DirBuilder::new()
                .mode(0o700)
                .recursive(true)
                .create(&parent)
                .map_err(io)?;
            self.plugin_instance_root()?;
            restrict(&parent).map_err(io)?;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(instance)
                .map_err(io)?;
            if let Err(error) = restrict(instance) {
                remove_empty_instance_dir(instance);
                return Err(io(error));
            }
        }
        #[cfg(not(unix))]
        {
            use crate::platform::windows::create_private_directory;
            // Only the parent may already exist. Never adopt a raced instance.
            create_private_directory(&parent)?;
            self.plugin_instance_root()?;
            if !create_private_directory(instance)? {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    "plugin instance directory already exists",
                ));
            }
        }
        Ok(())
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
            .read(|snapshot| snapshot.agent_artifact_root(agent_id, generation))?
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
    let host = PluginHost { state: host_state };
    let Ok(path) = host.checked_instance_dir(path, &key.id, key.generation) else {
        return;
    };
    let path_text = path.to_string_lossy().into_owned();
    let Ok(identity) = script_file::directory_identity(&path) else {
        return;
    };
    let settle_deadline = Instant::now() + STOP_GRACE;
    let artifact = loop {
        let agent_id = key.id.clone();
        let generation = key.generation;
        let start = start_command_id.to_owned();
        let path_text = path_text.clone();
        let observed = crate::common::read_snapshot(&host.state.projection_readers, move |store| {
            let Some(agent) = store.get_agent(&agent_id)? else {
                return Ok(None);
            };
            if agent.generation != generation {
                return Ok(None);
            }
            let terminal = matches!(
                agent.state,
                eliot_core::AgentState::Stopped | eliot_core::AgentState::Failed
            ) || (agent.is_automatic_provider_probe()
                && agent.state == eliot_core::AgentState::Lost);
            if !terminal {
                let pending = store
                    .get_command(&start)?
                    .is_some_and(|command| !command.state.is_terminal())
                    || store.generation_has_open_stop(&agent_id, generation)?;
                return Ok(pending.then_some(None));
            }
            let Some(artifact) = store.known_artifact_path(&path_text)? else {
                return Ok(None);
            };
            if artifact.agent != agent_id
                || artifact.generation != generation
                || artifact.kind != ArtifactKind::Other
                || artifact.purpose != "Swarm plugin instance directory"
                || artifact.path != path_text
                || artifact.state != "registered"
            {
                return Ok(None);
            }
            Ok(Some(
                store
                    .cleanup_agent_quiescent(&artifact)?
                    .then_some(artifact),
            ))
        })
        .await;
        match observed {
            Ok(Some(Some(artifact))) => break artifact,
            Ok(Some(None)) => {
                if !matches!(
                    timeout_at(settle_deadline, progress.changed()).await,
                    Ok(Ok(()))
                ) {
                    return;
                }
            }
            _ => return,
        }
    };
    // A generated path is unique to a single terminal generation. Recheck
    // the pinned identity before empty-only removal, then let the Store
    // compare registration and quiescence before recording the tombstone.
    if artifact.identity != identity
        || host
            .pinned_instance(&path, &key.id, key.generation, &identity)
            .is_err()
    {
        return;
    }
    if let Err(error) = std::fs::remove_dir(&path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        if !std::fs::read_dir(&path)
            .ok()
            .is_some_and(|mut entries| entries.next().is_some())
        {
            let error = Error::new(
                ErrorCode::PlatformIo,
                format!("remove empty plugin instance directory: {error}"),
            );
            record_plugin_instance_cleanup_error(&host.state, key, &error);
        }
    } else {
        let result = host
            .state
            .store
            .apply(crate::rpc_latency::RemovedInstance(&artifact))
            .await;
        if let Err(error) = result {
            record_plugin_instance_cleanup_error(&host.state, key, &error);
        }
    }
}

pub(super) fn record_plugin_instance_cleanup_error(
    state: &HostState,
    key: &AgentKey,
    error: &Error,
) {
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

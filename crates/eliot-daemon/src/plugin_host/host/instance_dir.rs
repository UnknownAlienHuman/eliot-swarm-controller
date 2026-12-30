use super::*;
use crate::platform::script_file::{self, Directory};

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
        self.checked_instance_dir(&path, &agent.id, agent.generation)?;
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
                let digest = eliot_core::api::sha256_hex(&bytes);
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

    pub(super) fn ensure_agent_scratch(&self, agent_id: &str, generation: i64) -> Result<String> {
        let path = crate::router::cleanup::agent_artifact_root(
            &self.state.data_root,
            agent_id,
            generation,
        )?;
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

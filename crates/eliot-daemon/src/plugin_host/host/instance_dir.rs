use super::*;
use crate::platform::script_file::{self, Directory};

impl PluginHost {
    pub(super) fn create_instance_dir(&self, key: &AgentKey) -> Result<(PathBuf, String)> {
        let path = self.create_discovery_instance_dir(key)?;
        Ok((path, format!("{}{}", Ulid::generate(), Ulid::generate())))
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

use super::*;
use eliot_core::FailureOrigin;
fn create_chat_directory(path: &Path) -> Result<bool> {
    #[cfg(windows)]
    {
        crate::platform::windows::create_private_directory(path)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match std::fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(Error::new(
                ErrorCode::PlatformIo,
                format!("create chat directory: {error}"),
            )),
        }
    }
    #[cfg(not(any(windows, unix)))]
    Err(Error::new(
        ErrorCode::Unsupported,
        "private chat directories are unsupported",
    ))
}

pub(in crate::router) fn private_chat_root(
    path: &Path,
) -> Result<(PathBuf, Vec<eliot_client::ForeignDataDirAce>)> {
    #[cfg(windows)]
    {
        // Provenance first, like the data-root start: only an existing
        // directory that still carries the DACL shape Swarm creates
        // (protected, with an explicit current-user full-access entry) may
        // be repaired. Anything else refuses with the existing unsafe
        // reason and is left unchanged.
        if matches!(std::fs::symlink_metadata(path), Ok(metadata) if metadata.is_dir())
            && !eliot_client::platform::windows::swarm_created_acl_shape(path)?
        {
            eliot_client::data_dir::validate_private_root(path)?;
        }
        // Same repair as the data-root start: remove a foreign entry with
        // the managed-directory ACL, then validate.
        let removed = crate::platform::data_dir::repair_existing_managed_dir_acl(path)?;
        crate::platform::windows::ensure_private_root(path)?;
        let root = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "private chat root unavailable"))?;
        Ok((root, removed))
    }
    #[cfg(not(windows))]
    {
        crate::platform::unix::ensure_private_root(path)?;
        let root = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "private chat root unavailable"))?;
        Ok((root, Vec::new()))
    }
}

/// A failure of Swarm's own preparation before any native effect (the chat
/// directory, the Agent artifact root): origin `swarm` at its exact `where`,
/// unless the producer already classified it (for example an environment
/// failure of the platform layer).
pub(in crate::router) fn swarm_preparation_failure(
    mut error: Error,
    where_: &str,
    evidence: &str,
) -> Error {
    if error.failure_where.is_none() {
        error = error.with_where(where_);
    }
    if error.origin.is_none() {
        error = error.with_origin(FailureOrigin::Swarm, evidence);
    }
    error
}

pub(crate) fn agent_artifact_root(data: &Path, id: &str, generation: i64) -> Result<PathBuf> {
    let config = crate::config::load_daemon_config(data)?;
    Ok(config
        .artifact_roots
        .first()
        .map(PathBuf::from)
        .unwrap_or_else(|| data.join("artifacts"))
        .join(format!("{id}-{generation}")))
}

impl Router {
    pub(in crate::router) async fn prepare_chat_directory(&self, command: &Command) -> Result<()> {
        let id = command
            .target
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat Agent absent"))?;
        let path = self
            .inner
            .store
            .read(|store| store.get_agent(id))?
            .filter(|agent| agent.chat)
            .and_then(|agent| agent.workspace)
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "chat workspace absent"))?;
        let path = Path::new(&path);
        create_chat_directory(path).map_err(|error| {
            swarm_preparation_failure(
                error,
                "router.dispatch.prepare_chat",
                "Creating chat directory",
            )
        })?;
        let (_, removed) = private_chat_root(path)?;
        self.report_acl_repairs(
            &self.secret_policy_snapshot(),
            &self.inner.data_root,
            removed,
        )
        .await;
        Ok(())
    }

    pub(in crate::router) async fn prepare_agent_artifact_root(&self, agent: &Agent) -> Result<()> {
        let path = agent_artifact_root(&self.inner.data_root, &agent.id, agent.generation)?;
        std::fs::create_dir_all(path).map_err(|e| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("create artifact directory: {e}"),
            )
        })
    }
}

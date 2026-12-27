use super::*;
use std::path::Component;

#[cfg(windows)]
pub(super) async fn open_cleanup_tree(
    path: CleanupPath,
    budget: Duration,
    cargo_links: bool,
) -> Result<CleanupTree> {
    let deadline = std::time::Instant::now() + budget;
    let retry_until = Instant::now() + budget.min(Duration::from_secs(2));
    let (parent, path) = path.into_parent()?;
    let parent = std::sync::Arc::new(parent);
    loop {
        let path = path.clone();
        let parent = parent.clone();
        let result = tokio::task::spawn_blocking(move || {
            CleanupTree::open(parent, &path, deadline, cargo_links)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup scan worker did not settle"))?;
        if !result
            .as_ref()
            .is_err_and(|error| error.code == ErrorCode::Busy)
            || Instant::now() >= retry_until
        {
            return result;
        }
        tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(retry_until))
            .await;
    }
}

pub(super) fn is_stand_artifact(artifact: &ArtifactView) -> bool {
    artifact.kind == ArtifactKind::DataDir && artifact.purpose == SWARM_STAND_ARTIFACT_PURPOSE
}

pub(super) fn is_cargo_target_artifact(artifact: &ArtifactView) -> bool {
    artifact.kind == ArtifactKind::Build && artifact.purpose == SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
}

pub(super) fn validate_cleanup_path(path: &Path) -> Result<()> {
    if !path.is_absolute()
        || path.components().any(|p| match p {
            Component::ParentDir | Component::CurDir => true,
            Component::Normal(name) => name.to_str().is_none_or(|n| {
                n.contains(':')
                    || n.ends_with(['.', ' '])
                    || crate::platform::script_file::protected_cleanup_name(n)
            }),
            _ => false,
        })
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "artifact path is not an absolute safe local directory",
        ));
    }
    Ok(())
}

pub(super) fn require_cleanup_outside_native_home(canonical: &Path) -> Result<()> {
    let home_roots = ["USERPROFILE", "HOME"]
        .into_iter()
        .map(|name| (name, false));
    let native_roots = crate::config::profile_environments()
        .flat_map(|profile| profile.cleanup_roots.iter().map(|&name| (name, true)));
    for (env, protect_descendants) in home_roots.chain(native_roots) {
        if let Some(home) = std::env::var_os(env).and_then(|p| std::fs::canonicalize(p).ok())
            && (canonical == home
                || home.starts_with(canonical)
                || (protect_descendants && canonical.starts_with(home)))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "user or native configuration root is protected",
            ));
        }
    }
    Ok(())
}

pub(super) struct DirectoryProbe {
    path: CleanupPath,
    workspace: Option<(String, bool)>,
}

pub(super) struct AutomaticPlan {
    pub(super) retention_ms: i64,
    pub(super) next_at: Option<i64>,
}

impl Router {
    pub(super) fn artifact_path(
        &self,
        store: &eliot_store::Store,
        agent: &Agent,
        path: &str,
    ) -> Result<PathBuf> {
        let path = Path::new(path);
        validate_cleanup_path(path)?;
        directory_identity(path)?;
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "artifact directory unavailable"))?;
        let daemon_root = std::fs::canonicalize(&self.inner.data_root)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        let owned = store
            .agent_artifact_root(&agent.id, agent.generation)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Agent has no Swarm-created artifact root",
                )
            })?;
        let own_temp = std::fs::canonicalize(&owned.path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))?;
        if directory_identity(&own_temp)? != owned.identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Agent artifact root changed",
            ));
        }
        if (canonical == daemon_root || daemon_root.starts_with(&canonical))
            || (canonical.starts_with(&daemon_root) && !canonical.starts_with(&own_temp))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon data and configuration are protected",
            ));
        }
        require_cleanup_outside_native_home(&canonical)?;
        let chat_directory = if agent.chat {
            let identity = directory_identity(&canonical)?;
            if let Some(workspace) = agent.workspace.as_deref() {
                if directory_identity(Path::new(workspace)).ok().as_ref() == Some(&identity) {
                    store
                        .known_artifact_path(workspace)?
                        .is_some_and(|artifact| {
                            artifact.agent == agent.id
                                && artifact.generation == agent.generation
                                && artifact.purpose == "Swarm chat directory"
                                && artifact.identity == identity
                        })
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if !chat_directory && (canonical == own_temp || !canonical.starts_with(&own_temp)) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "artifact is outside the Agent generation's Swarm-created root",
            ));
        }
        Ok(canonical)
    }

    fn selected_agent_artifact_root(&self, artifact: &ArtifactView) -> Result<PathBuf> {
        let config = crate::config::load_daemon_config(&self.inner.data_root)?;
        let parent = config
            .artifact_roots
            .first()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.inner.data_root.join("artifacts"));
        let parent = std::fs::canonicalize(parent)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "selected artifact root unavailable"))?;
        std::fs::canonicalize(parent.join(format!("{}-{}", artifact.agent, artifact.generation)))
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))
    }

    pub(super) fn current_managed_worktree_path(&self, path: &str) -> Result<PathBuf> {
        crate::workspaces::require_managed_cleanup_path(&self.inner.data_root, Path::new(path))?;
        std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "managed worktree unavailable"))
    }

    pub(super) fn checked_cleanup_artifact_path(
        &self,
        store: &eliot_store::Store,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_root: bool,
    ) -> Result<PathBuf> {
        if artifact.purpose == SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
            || (artifact.generation < agent.generation
                && (is_stand_artifact(artifact)
                    || matches!(artifact.kind, ArtifactKind::Build | ArtifactKind::Temp)))
        {
            return self.checked_owned_cleanup_child(store, artifact);
        }
        if artifact.kind == ArtifactKind::Other
            && artifact.state == "ownership_root"
            && artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE
        {
            return self.checked_owned_artifact_root(store, agent, artifact, allow_fenced_root);
        }
        if artifact.kind == ArtifactKind::Other && artifact.purpose == SWARM_PLUGIN_INSTANCE_PURPOSE
        {
            return self.checked_plugin_instance_path(agent, artifact);
        }
        if ownership::is_retired_opencode_store(artifact) {
            // require_cleanup_ownership pins and checks this exact path.
            return Ok(PathBuf::from(&artifact.path));
        }
        self.artifact_path(store, agent, &artifact.path)
    }

    fn checked_owned_artifact_root(
        &self,
        store: &eliot_store::Store,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_unknown: bool,
    ) -> Result<PathBuf> {
        if artifact.kind != ArtifactKind::Other
            || artifact.state != "ownership_root"
            || artifact.purpose != SWARM_ARTIFACT_ROOT_PURPOSE
            || artifact.agent != agent.id
            || artifact.generation > agent.generation
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "owned artifact root binding changed",
            ));
        }
        let current = store.known_artifact_path(&artifact.path)?.ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "Agent artifact root is not retained")
        })?;
        if current.id != artifact.id
            || current.agent != artifact.agent
            || current.generation != artifact.generation
            || current.path != artifact.path
            || current.identity != artifact.identity
            || current.kind != artifact.kind
            || current.purpose != artifact.purpose
            || !(current.state == "ownership_root"
                || (allow_fenced_unknown && current.state == "unknown"))
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "owned artifact root readback changed",
            ));
        }
        if current.state == "ownership_root" {
            let owned = store
                .agent_artifact_root(&agent.id, artifact.generation)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotAllowed, "Agent artifact root is not owned")
                })?;
            if owned.id != artifact.id
                || owned.path != artifact.path
                || owned.identity != artifact.identity
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "owned artifact root binding changed",
                ));
            }
        } else if !allow_fenced_unknown {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "unknown artifact root is not eligible for cleanup",
            ));
        }
        let source = Path::new(&artifact.path);
        validate_cleanup_path(source)?;
        directory_identity(source)?;
        let path = std::fs::canonicalize(source)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))?;
        if path != self.selected_agent_artifact_root(artifact)?
            || crate::platform::script_file::directory_identity(&path)? != artifact.identity
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "owned artifact root is outside the selected current root",
            ));
        }
        require_cleanup_outside_native_home(&path)?;
        Ok(path)
    }

    fn checked_plugin_instance_path(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
    ) -> Result<PathBuf> {
        if artifact.agent != agent.id || artifact.generation > agent.generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "plugin artifact generation changed",
            ));
        }
        let data_root = std::fs::canonicalize(&self.inner.data_root)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        let plugin_root = std::fs::canonicalize(data_root.join("plugins"))
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "plugin instance root unavailable"))?;
        if plugin_root.parent() != Some(data_root.as_path())
            || plugin_root.file_name().and_then(|name| name.to_str()) != Some("plugins")
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance root is outside this daemon data directory",
            ));
        }
        let path = std::fs::canonicalize(&artifact.path).map_err(|_| {
            Error::new(
                ErrorCode::NotAllowed,
                "plugin instance directory unavailable",
            )
        })?;
        if path.parent() != Some(plugin_root.as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance is outside this daemon's plugin root",
            ));
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "plugin instance name is invalid"))?;
        let prefix = format!("{}-g{}-", agent.id, artifact.generation);
        let suffix = name.strip_prefix(&prefix).ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "plugin instance generation is invalid",
            )
        })?;
        let instance_id = ulid::Ulid::from_string(suffix).map_err(|_| {
            Error::new(ErrorCode::NotAllowed, "plugin instance identity is invalid")
        })?;
        if instance_id.to_string() != suffix
            || crate::platform::script_file::directory_identity(&path)? != artifact.identity
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "plugin instance directory binding changed",
            ));
        }
        Ok(path)
    }

    fn automatic_cleanup_path_is_managed(
        &self,
        store: &eliot_store::Store,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_root: bool,
    ) -> Result<bool> {
        if artifact.is_owned_cleanup_child()
            || (artifact.generation < agent.generation
                && matches!(artifact.kind, ArtifactKind::Build | ArtifactKind::Temp))
        {
            return self
                .checked_owned_cleanup_child(store, artifact)
                .map(|_| true);
        }
        match artifact.kind {
            ArtifactKind::Worktree => {
                if artifact.agent != agent.id || artifact.generation != agent.generation {
                    return Ok(false);
                }
                self.current_managed_worktree_path(&artifact.path)
                    .map(|_| true)
            }
            ArtifactKind::Build
            | ArtifactKind::DataDir
            | ArtifactKind::Temp
            | ArtifactKind::Other => {
                if artifact.state == "ownership_root"
                    && artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE
                {
                    return self
                        .checked_owned_artifact_root(store, agent, artifact, allow_fenced_root)
                        .map(|_| true);
                }
                if artifact.purpose == SWARM_PLUGIN_INSTANCE_PURPOSE {
                    return self
                        .checked_plugin_instance_path(agent, artifact)
                        .map(|_| true);
                }
                if artifact.agent != agent.id || artifact.generation != agent.generation {
                    return Ok(false);
                }
                let selected_root = self.selected_agent_artifact_root(artifact)?;
                let owned = store.agent_artifact_root(&agent.id, agent.generation)?;
                let Some(owned) = owned else {
                    return Ok(false);
                };
                let owned_path = std::fs::canonicalize(&owned.path).map_err(|_| {
                    Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable")
                })?;
                if owned_path != selected_root
                    || crate::platform::script_file::directory_identity(&owned_path)?
                        != owned.identity
                {
                    return Ok(false);
                }
                let path = self.artifact_path(store, agent, &artifact.path)?;
                Ok(path != selected_root && path.starts_with(&selected_root))
            }
            ArtifactKind::Branch
            | ArtifactKind::RuntimeScratch
            | ArtifactKind::IntegrationScratch
            | ArtifactKind::ReaderScratch
            | ArtifactKind::NativeSession
            | ArtifactKind::ProjectRegistration => Ok(false),
        }
    }

    pub(super) fn automatic_cleanup_keep_reason(
        &self,
        store: &eliot_store::Store,
        artifact: &ArtifactView,
        plan: &mut AutomaticPlan,
        allow_fenced_root: bool,
    ) -> Result<Option<ErrorCode>> {
        if matches!(
            artifact.kind,
            ArtifactKind::Build | ArtifactKind::Temp | ArtifactKind::DataDir | ArtifactKind::Other
        ) && self.cleanup_directory_absent(artifact)?
        {
            return Ok(None);
        }
        if artifact.state == "unknown" {
            return Ok(Some(ErrorCode::OwnerReviewRequired));
        }
        let cargo_cache = is_cargo_target_artifact(artifact);
        let Some(agent) = store.get_agent(&artifact.agent)? else {
            return Ok(Some(ErrorCode::AgentMissing));
        };
        let ended_at =
            if let Some(ended_at) = store.cleanup_retired_generation_at(&agent, artifact)? {
                (!cargo_cache).then_some(ended_at)
            } else {
                if agent.generation != artifact.generation && !artifact.is_owned_cleanup_child() {
                    return Ok(Some(ErrorCode::StaleGeneration));
                }
                if !(agent.state.is_terminal()
                    || (cargo_cache && agent.archived && agent.state == AgentState::Idle))
                {
                    return Ok(Some(ErrorCode::AgentNotTerminal));
                }
                if artifact.kind == ArtifactKind::Worktree && agent.parent.is_some() {
                    return Ok(Some(ErrorCode::ChildCompletionOnly));
                }
                if cargo_cache {
                    None
                } else {
                    Some(store.terminal_agent_end_time(&agent)?)
                }
            };
        // Age is strict; explicit expiry is inclusive. A worktree can still
        // prove an early merge at expiry, before its ordinary age deadline.
        let now = now_ms();
        let age = ended_at.map(|end| {
            end.max(artifact.created_at)
                .saturating_add(plan.retention_ms)
        });
        let too_young = age.is_some_and(|at| now <= at);
        let expiry = artifact.expires_at.filter(|&at| now < at);
        let due = match (expiry, age) {
            (Some(at), _) if artifact.kind == ArtifactKind::Worktree => Some(at),
            (expiry, Some(at)) if too_young => at.checked_add(1).max(expiry),
            _ => expiry,
        };
        if let Some(at) = due {
            plan.next_at = Some(plan.next_at.map_or(at, |next| next.min(at)));
        }
        if expiry.is_some() {
            return Ok(Some(if is_stand_artifact(artifact) {
                ErrorCode::StandNotExpired
            } else {
                ErrorCode::NotExpired
            }));
        }
        if too_young && artifact.kind != ArtifactKind::Worktree {
            return Ok(Some(ErrorCode::RetentionAge));
        }
        if artifact.state == "ownership_root" {
            if artifact.kind != ArtifactKind::Other
                || artifact.purpose != SWARM_ARTIFACT_ROOT_PURPOSE
            {
                return Ok(Some(ErrorCode::OwnershipRootUnverified));
            }
            if allow_fenced_root && store.cleanup_root_has_descendants(artifact)? {
                return Ok(Some(ErrorCode::ArtifactRootHasDescendants));
            }
        }
        if matches!(
            artifact.kind,
            ArtifactKind::Branch | ArtifactKind::NativeSession
        ) {
            return Ok(Some(ErrorCode::ManualOnly));
        }
        // An absent generation directory cannot be canonicalized. Preflight
        // and apply still check ownership, custody and pinned-parent absence.
        if eliot_store::Store::generation_directory(artifact)
            && self.cleanup_directory_absent(artifact)?
        {
            return Ok(None);
        }
        match self.automatic_cleanup_path_is_managed(store, &agent, artifact, allow_fenced_root) {
            Ok(true) => Ok(too_young.then_some(ErrorCode::RetentionAge)),
            Ok(false) => Ok(Some(ErrorCode::OutsideManagedRoot)),
            Err(error) => Ok(Some(error.code)),
        }
    }

    pub(super) fn observe_cleanup_directory_absence(
        &self,
        artifact: &ArtifactView,
    ) -> Result<Option<(PathBuf, Directory)>> {
        let path = Path::new(&artifact.path);
        validate_cleanup_path(path)?;
        let mut missing = None;
        for candidate in path.ancestors() {
            match std::fs::symlink_metadata(candidate) {
                Ok(_) => break,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing = Some(candidate)
                }
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("inspect cleanup directory: {error}"),
                    ));
                }
            }
        }
        let Some(missing) = missing else {
            return Ok(None);
        };
        let canonical = eliot_core::verbatim_path(path);
        let data_root = self
            .inner
            .data_root
            .canonicalize()
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        if data_root.starts_with(&canonical) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon data and configuration are protected",
            ));
        }
        require_cleanup_outside_native_home(&canonical)?;
        Ok(crate::workspace_git::observe_worktree_absence(missing)?
            .map(|parent| (missing.to_path_buf(), parent)))
    }

    fn cleanup_directory_absent(&self, artifact: &ArtifactView) -> Result<bool> {
        Ok(self.observe_cleanup_directory_absence(artifact)?.is_some())
    }

    pub(super) async fn cleanup_preflight(
        &self,
        artifact: &ArtifactView,
        scan_budget: Duration,
    ) -> Result<(u64, bool)> {
        self.cleanup_preflight_inner(artifact, Some(scan_budget))
            .await
    }

    pub(super) async fn cleanup_preflight_inner(
        &self,
        artifact: &ArtifactView,
        scan_budget: Option<Duration>,
    ) -> Result<(u64, bool)> {
        let owned_path = self.require_cleanup_ownership(artifact)?;
        if artifact.kind == ArtifactKind::NativeSession {
            // The archive itself runs at apply through the harness native
            // API; the plan verdict already gated harness and quiescence.
            return Ok((0, false));
        }
        if artifact.kind == ArtifactKind::Branch {
            let git = artifact
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "branch Git binding absent"))?;
            let tip = self.cleanup_branch_tip(artifact, git).await?;
            return Ok((0, tip.is_none()));
        }
        let probe = self
            .inner
            .store
            .read(|store| self.directory_probe(store, artifact, owned_path))?;
        self.finish_directory_probe(artifact, probe, scan_budget, false)
            .await
    }

    pub(super) fn directory_probe(
        &self,
        store: &eliot_store::Store,
        artifact: &ArtifactView,
        owned_path: Option<CleanupPath>,
    ) -> Result<Option<DirectoryProbe>> {
        if self.cleanup_directory_absent(artifact)? {
            return Ok(None);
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
        if artifact.kind == ArtifactKind::DataDir {
            Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
        }
        let agent = store
            .get_agent(&artifact.agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        let path = self.checked_cleanup_artifact_path(store, &agent, artifact, false)?;
        let path = require_same_cleanup_path(owned_path, &path)?;
        let workspace = Self::cleanup_git_workspace(
            store,
            &agent,
            ownership::is_retired_opencode_store(artifact) || artifact.is_owned_cleanup_child(),
        )?;
        Ok(Some(DirectoryProbe { path, workspace }))
    }

    pub(super) async fn finish_directory_probe(
        &self,
        artifact: &ArtifactView,
        probe: Option<DirectoryProbe>,
        scan_budget: Option<Duration>,
        automatic: bool,
    ) -> Result<(u64, bool)> {
        let Some(DirectoryProbe {
            path: owned_path,
            workspace,
        }) = probe
        else {
            return Ok((0, true));
        };
        Self::check_cleanup_git_paths(owned_path.path(), workspace).await?;
        if is_stand_artifact(artifact) {
            if !cfg!(windows) {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "handle deletion is unavailable on this platform",
                ));
            }
            return crate::stand_cleanup::plan_stand_artifact(
                &self.inner.data_root,
                owned_path.path(),
                &artifact.identity,
                scan_budget.is_some(),
            )
            .await
            .map(|bytes| (bytes, false));
        }
        #[cfg(windows)]
        {
            let Some(scan_budget) = scan_budget else {
                if directory_identity(owned_path.path())? != artifact.identity {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "artifact directory was substituted",
                    ));
                }
                if self
                    .inner
                    .store
                    .read(|snapshot| snapshot.cleanup_root_has_descendants(artifact))?
                {
                    return Err(Error::new(
                        ErrorCode::ArtifactRootHasDescendants,
                        "owned artifact root still has retained descendants",
                    ));
                }
                // Apply still opens and verifies the full tree before removing it.
                return Ok((0, false));
            };
            let tree =
                open_cleanup_tree(owned_path, scan_budget, is_cargo_target_artifact(artifact))
                    .await?;
            // The leaf was reopened by name under the held parent. Verify
            // the reopened directory against the retained artifact identity.
            if tree.identity != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact directory was substituted",
                ));
            }
            if (ownership::is_retired_opencode_store(artifact)
                || artifact.state == "ownership_root"
                || artifact.is_owned_cleanup_child())
                && tree.contains_daemon_lock
            {
                return Err(Error::new(
                    ErrorCode::NestedDaemonLock,
                    "owned artifact contains a private daemon.lock marker",
                ));
            }
            if !automatic
                && self
                    .inner
                    .store
                    .read(|snapshot| snapshot.cleanup_root_has_descendants(artifact))?
            {
                return Err(Error::new(
                    ErrorCode::ArtifactRootHasDescendants,
                    "owned artifact root still has retained descendants",
                ));
            }
            Ok((tree.bytes, false))
        }
        #[cfg(not(windows))]
        {
            let _ = (owned_path, scan_budget, automatic);
            Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ))
        }
    }

    /// Keep a registered data directory while a private daemon lock or a
    /// live process holds it. A present `daemon.lock` with a live owner
    /// process (read from the sibling `daemon.json`, never by taking the
    /// lock) keeps the directory; a stale lock with a dead owner does not.
    /// An unreadable lock file also keeps: absence of proof is not proof of
    /// absence. Live processes holding open handles additionally refuse the
    /// tree open at plan and apply time.
    pub(super) fn cleanup_check_daemon_lock(dir: &Path) -> Result<()> {
        let lock = dir.join("daemon.lock");
        match std::fs::symlink_metadata(&lock) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::DaemonLockHeld,
                    "private daemon lock is unreadable; directory is kept",
                ));
            }
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "private daemon lock is not a regular file",
                    ));
                }
                if !metadata.is_file() {
                    return Ok(());
                }
            }
        }
        if daemon_lock_owner_alive(dir) {
            return Err(Error::new(
                ErrorCode::DaemonLockHeld,
                "a live private daemon holds this data directory",
            ));
        }
        Ok(())
    }
}

pub(super) fn require_same_cleanup_path(
    owned: Option<CleanupPath>,
    checked: &Path,
) -> Result<CleanupPath> {
    owned.filter(|path| path.path() == checked).ok_or_else(|| {
        Error::new(
            ErrorCode::IdentityChanged,
            "cleanup path changed after custody verification",
        )
    })
}

/// Whether the `daemon.json` beside a present `daemon.lock` names a process
/// that is still alive. Unknown or unreadable metadata keeps: only a
/// provably dead owner releases the directory.
fn daemon_lock_owner_alive(dir: &Path) -> bool {
    let info = match std::fs::read(dir.join("daemon.json")) {
        Ok(bytes) => bytes,
        Err(_) => return true,
    };
    let pid: Option<u32> = serde_json::from_slice::<serde_json::Value>(&info)
        .ok()
        .and_then(|value| {
            value
                .get("pid")
                .and_then(serde_json::Value::as_u64)
                .and_then(|pid| u32::try_from(pid).ok())
        });
    match pid {
        Some(pid) if pid != 0 => daemon_pid_alive(pid),
        _ => true,
    }
}

fn daemon_pid_alive(pid: u32) -> bool {
    crate::platform::lock_owner_process_alive(pid)
}

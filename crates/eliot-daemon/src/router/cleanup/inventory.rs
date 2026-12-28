use super::*;
use eliot_core::FailureOrigin;

pub(super) const CLEANUP_BACKFILL_BUDGET: Duration = Duration::from_secs(8);

struct ArtifactInputs {
    worktree: Option<eliot_core::WorkspacePreparation>,
    known: Vec<ArtifactView>,
    branches: Vec<ArtifactView>,
}

pub(super) const SWARM_PLUGIN_INSTANCE_PURPOSE: &str = "Swarm plugin instance directory";
pub(super) const SWARM_ARTIFACT_ROOT_PURPOSE: &str = "Swarm artifact root";

/// Repair the chats root with the same managed-directory ACL rule the
/// data-root start uses. Removals accumulate in `removed` so the caller can
/// report them even when a later step fails: a repair without a log line or
/// notice must not be lost to a subsequent refusal.
pub(in crate::router) fn prepare_chat_root(
    data_root: &Path,
    path: &Path,
    derived: bool,
    removed: &mut Vec<eliot_client::ForeignDataDirAce>,
) -> Result<(PathBuf, Option<String>)> {
    use eliot_client::data_dir::{path_comparison_key, resolve_existing_prefix};

    if !derived || crate::config::stand_store_root(data_root)?.is_none() {
        let (root, root_removed) = private_chat_root(path)?;
        removed.extend(root_removed);
        return Ok((root, None));
    }
    let owner = resolve_existing_prefix(&crate::config::owner_chats_root()?)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Owner chat root unavailable"))?;
    if path_comparison_key(path) == path_comparison_key(&owner) {
        let (root, root_removed) = private_chat_root(path)?;
        removed.extend(root_removed);
        return Ok((root, None));
    }
    let (parent, name) = path
        .parent()
        .zip(path.file_name().and_then(|name| name.to_str()))
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "stand chat root parent absent"))?;
    if !parent.exists() {
        // A missing parent has nothing foreign on it; creation only.
        removed.extend(private_chat_root(parent)?.1);
    }
    let parent = Directory::open(parent)?;
    let stand = resolve_existing_prefix(data_root)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "stand root unavailable"))?;
    let stand = path_comparison_key(&stand);
    let chat = path_comparison_key(path);
    if chat.starts_with(&stand) || stand.starts_with(&chat) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "stand chat root overlaps the daemon data directory",
        ));
    }
    let directory =
        match crate::stand_cleanup::prepare_stand_chat_directory(data_root, &parent, name, None)? {
            // A recorded root still passes the same private-directory check.
            Some(directory) => directory,
            None => Directory::open(path)?,
        };
    if directory.stand_chat_identity()?.is_none() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "stand chat filesystem cannot identify directory incarnations; configure daemon.chats_root explicitly",
        ));
    }
    // All fallible validation passed; repair now so a later failure cannot
    // strand a silent repair.
    removed.extend(private_chat_root(&directory.path)?.1);
    Ok((directory.path.clone(), Some(directory.identity()?)))
}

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

fn private_chat_root(path: &Path) -> Result<(PathBuf, Vec<eliot_client::ForeignDataDirAce>)> {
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

impl Router {
    pub(in crate::router) async fn prepare_chat_directory(&self, command: &Command) -> Result<()> {
        self.prepare_chat_directory_once(command)
            .await
            .map_err(|error| {
                swarm_preparation_failure(
                    error,
                    "router.dispatch.prepare_chat",
                    "Swarm's chat directory preparation refused the launch before dispatch",
                )
            })
    }

    async fn prepare_chat_directory_once(&self, command: &Command) -> Result<()> {
        let id = command
            .target
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat Agent absent"))?;
        let (agent, known) = self
            .read_snapshot(move |store| {
                let agent = store
                    .get_agent(&id)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "chat Agent absent"))?;
                let known = agent
                    .workspace
                    .as_deref()
                    .map(|path| store.known_artifact_path(path))
                    .transpose()?
                    .flatten();
                Ok((agent, known))
            })
            .await?;
        if !agent.chat {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "chat binding absent",
            ));
        }
        let path = agent
            .workspace
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "chat workspace absent"))?;
        if let Some(known) = known {
            if known.agent != agent.id
                || known.identity != directory_identity(Path::new(path))?
                || known.purpose != "Swarm chat directory"
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "chat directory ownership changed",
                ));
            }
            return Ok(());
        }
        let path = Path::new(path);
        let parent = path
            .parent()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat parent absent"))?;
        let parent = crate::platform::script_file::Directory::open(parent)?;
        let stand_parent_identity = command
            .args
            .get(eliot_store::STAND_CHAT_PARENT_IDENTITY_ARG)
            .and_then(Value::as_str);
        if let Some(expected) = stand_parent_identity
            && parent.identity()? != expected
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "stand chat parent changed after admission",
            ));
        }
        let already_exists = || Error::new(ErrorCode::Conflict, "chat directory already exists");
        let directory = if let Some(expected) = stand_parent_identity {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat directory name absent"))?;
            let directory = crate::stand_cleanup::prepare_stand_chat_directory(
                &self.inner.data_root,
                &parent,
                name,
                Some(expected),
            )?
            .ok_or_else(already_exists)?;
            let (_, removed) = private_chat_root(&directory.path)?;
            self.report_acl_repairs(
                &self.secret_policy_snapshot(),
                &self.inner.data_root,
                removed,
            )
            .await;
            directory
        } else {
            if !create_chat_directory(path)? {
                return Err(already_exists());
            }
            let (root, removed) = private_chat_root(path)?;
            self.report_acl_repairs(
                &self.secret_policy_snapshot(),
                &self.inner.data_root,
                removed,
            )
            .await;
            Directory::open(&root)?
        };
        drop(parent);
        let artifact = ArtifactView {
            reconciliation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent.id,
            generation: agent.generation,
            project: String::new(),
            tree: Vec::new(),
            path: directory.path.to_string_lossy().into_owned(),
            kind: ArtifactKind::Other,
            purpose: "Swarm chat directory".to_owned(),
            identity: directory.identity()?,
            created_at: now_ms(),
            expires_at: None,
            state: "registered".to_owned(),
            git: None,
        };
        self.inner
            .store
            .apply(crate::rpc_latency::CreatedArtifact(artifact))
            .await
    }

    pub(in crate::router) async fn prepare_agent_artifact_root(&self, agent: &Agent) -> Result<()> {
        let id = agent.id.clone();
        let generation = agent.generation;
        if let Some(root) = self
            .read_snapshot(move |store| store.agent_artifact_root(&id, generation))
            .await?
        {
            if directory_identity(Path::new(&root.path))? != root.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "Agent artifact root changed",
                ));
            }
            return Ok(());
        }
        let config = crate::config::load_daemon_config(&self.inner.data_root)?;
        let parent = match config.artifact_roots.first() {
            Some(root) => std::fs::canonicalize(root)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "artifact root unavailable"))?,
            None => {
                let root = self.inner.data_root.join("artifacts");
                std::fs::create_dir_all(&root).map_err(|_| {
                    Error::new(ErrorCode::Unavailable, "artifact parent unavailable")
                })?;
                std::fs::canonicalize(root).map_err(|_| {
                    Error::new(ErrorCode::Unavailable, "artifact parent unavailable")
                })?
            }
        };
        let parent = crate::platform::script_file::Directory::open(&parent)?;
        let directory = parent.create_directory(&format!("{}-{}", agent.id, agent.generation))?;
        let root = ArtifactView {
            reconciliation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: directory.path.to_string_lossy().into_owned(),
            kind: ArtifactKind::Other,
            purpose: "Swarm artifact root".to_owned(),
            identity: directory.identity()?,
            created_at: now_ms(),
            expires_at: None,
            state: "ownership_root".to_owned(),
            git: None,
        };
        let id = agent.id.clone();
        self.inner
            .store
            .apply(crate::rpc_latency::CreatedArtifact(root.clone()))
            .await?;
        if self
            .read_snapshot(move |store| store.agent_artifact_root(&id, generation))
            .await?
            .as_ref()
            .map(|row| (&row.path, &row.identity))
            != Some((&root.path, &root.identity))
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "artifact root custody could not be committed",
            ));
        }
        Ok(())
    }

    pub(in crate::router) async fn record_agent_artifacts(&self, agent: &Agent) -> Result<()> {
        let inputs = self
            .inner
            .store
            .read(|store| self.artifact_inputs(store, agent, false))?;
        match self.backfill_agent_artifacts(agent, inputs, true).await? {
            Some((_, error)) if error.code != ErrorCode::AlreadyAbsent => Err(error),
            _ => Ok(()),
        }
    }

    // Project the whole discovery page before starting any Git probes. These
    // facts select work only; the writer still verifies the exact registration.
    fn artifact_inputs(
        &self,
        store: &eliot_store::Store,
        agent: &Agent,
        planning: bool,
    ) -> Result<ArtifactInputs> {
        let workspace = store.get_workspace(&agent.id)?;
        let worktree_recorded = if planning && let Some(workspace) = &workspace {
            let worktree = store.known_artifact_path(&workspace.worktree_path)?;
            if let Some(worktree) = worktree.filter(|row| {
                row.agent == agent.id
                    && row.generation == agent.generation
                    && row.kind == ArtifactKind::Worktree
                    && row.state == "registered"
            }) && let Ok(git) = check_worktree_binding(&worktree, workspace)
            {
                let branch = format!("{}::refs/heads/{}", git.common, git.branch);
                store.known_artifact_path(&branch)?.is_some_and(|row| {
                    row.agent == agent.id
                        && row.generation == agent.generation
                        && row.state == "registered"
                        && row.kind == ArtifactKind::Branch
                })
            } else {
                false
            }
        } else {
            false
        };
        let mut session = native_session_artifact(agent);
        if planning
            && let Some(expected) = &session
            && store
                .automatic_inventory_registered(expected)
                .unwrap_or(false)
        {
            session = None;
        }
        let mut known = Vec::new();
        let mut worktree = None;
        if let Some(workspace) = workspace
            && workspace.target_generation == agent.generation
            && (workspace.phase == WorkspacePhase::Ready
                || workspace.phase == WorkspacePhase::Failed
                    && std::fs::symlink_metadata(&workspace.worktree_path).is_ok())
        {
            if !worktree_recorded {
                worktree = Some(workspace);
            }
        } else if let Some(root) = &agent.workspace
            && store.artifact_workspace_exclusive(root)?
        {
            for relative in agent
                .profile_snapshot
                .get("scratch")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let path = Path::new(root).join(relative);
                if let Ok(identity) = directory_identity(&path)
                    && let Ok(path) = self.artifact_path(store, agent, &path.to_string_lossy())
                {
                    known.push(ArtifactView {
                        reconciliation: None,
                        id: ulid::Ulid::generate().to_string(),
                        agent: agent.id.clone(),
                        generation: agent.generation,
                        project: agent.project.clone(),
                        tree: Vec::new(),
                        path: path.to_string_lossy().into_owned(),
                        kind: ArtifactKind::Build,
                        purpose: "frozen profile scratch".to_owned(),
                        identity,
                        created_at: agent.created_at,
                        expires_at: None,
                        state: "registered".to_owned(),
                        git: None,
                    });
                }
            }
        }
        // Exactly the Agent's frozen CARGO_TARGET_DIR, and only when it lies
        // outside the agent workspace: inside, worktree deletion already
        // covers it. Admission still requires a configured artifact root or
        // the agent's own temp root; otherwise the value stays frozen but
        // unrecorded, never force-deleted.
        if let Some(target) = agent
            .profile_snapshot
            .get("target_dir")
            .and_then(Value::as_str)
        {
            let target_path = Path::new(target);
            let outside = match &agent.workspace {
                Some(workspace) => match (
                    std::fs::canonicalize(workspace),
                    std::fs::canonicalize(target_path),
                ) {
                    (Ok(root), Ok(target)) => target != root && !target.starts_with(&root),
                    (Err(error), Ok(_)) if error.kind() == std::io::ErrorKind::NotFound => true,
                    _ => false,
                },
                None => true,
            };
            if outside
                && let Ok(identity) = directory_identity(target_path)
                && let Ok(path) = self.artifact_path(store, agent, &target_path.to_string_lossy())
            {
                known.push(ArtifactView {
                    reconciliation: None,
                    id: ulid::Ulid::generate().to_string(),
                    agent: agent.id.clone(),
                    generation: agent.generation,
                    project: agent.project.clone(),
                    tree: Vec::new(),
                    path: path.to_string_lossy().into_owned(),
                    kind: ArtifactKind::Build,
                    purpose: "frozen CARGO_TARGET_DIR".to_owned(),
                    identity,
                    created_at: agent.created_at,
                    expires_at: None,
                    state: "registered".to_owned(),
                    git: None,
                });
            }
        }
        if let Some(session) = session {
            known.push(session);
        }
        if planning {
            known.retain(|artifact| {
                artifact.kind != ArtifactKind::Build
                    || !store
                        .automatic_inventory_registered(artifact)
                        .unwrap_or(false)
            });
        }
        let retained = store.registered_branches(&agent.id, agent.generation)?;
        if retained.unusable > 0 {
            let error = Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "branch ledger has {} undecodable row{} for this generation",
                    retained.unusable,
                    if retained.unusable == 1 { "" } else { "s" },
                ),
            );
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.branch_ledger_unusable",
                &[
                    ("agent", agent.id.as_str()),
                    ("generation", &agent.generation.to_string()),
                ],
                Some(&error),
            );
        }
        let mut branches = Vec::new();
        for row in retained.rows {
            if !planning || store.cleanup_agent_quiescent(&row)? {
                branches.push(row);
            }
        }
        Ok(ArtifactInputs {
            worktree,
            known,
            branches,
        })
    }

    async fn backfill_agent_artifacts(
        &self,
        agent: &Agent,
        inputs: ArtifactInputs,
        wake_cleanup: bool,
    ) -> Result<Option<(String, Error)>> {
        let ArtifactInputs {
            worktree,
            mut known,
            branches,
        } = inputs;
        let mut issue = None;
        if let Some(workspace) = worktree {
            let path = workspace.worktree_path.clone();
            if let Err(error) = self
                .collect_worktree_artifacts(agent, workspace, &mut known)
                .await
            {
                issue = Some((path, error));
            }
        }
        // Branches outlive their worktree; resolve the retained tip independently.
        let mut branch_updates = Vec::new();
        for row in branches {
            let Some(git) = row.git.clone() else { continue };
            if self.require_cleanup_ownership(&row).is_err() {
                continue;
            }
            let probe = crate::git_monitor::GitProbe::new()?;
            let Ok(tip) = probe
                .workspace_command(
                    Path::new(&git.common),
                    &[
                        "rev-parse",
                        "--verify",
                        &format!("refs/heads/{}", git.branch),
                    ],
                    Instant::now() + Duration::from_secs(5),
                )
                .await
            else {
                continue;
            };
            if tip.code != 0 {
                continue;
            }
            let tip = String::from_utf8_lossy(&tip.stdout).trim().to_owned();
            if tip.is_empty() || tip == row.identity {
                continue;
            }
            branch_updates.push((row, tip));
        }
        for artifact in known {
            let eligible = agent.is_terminal()
                && !matches!(
                    artifact.kind,
                    ArtifactKind::NativeSession | ArtifactKind::Branch
                );
            self.inner.store.record_known_artifact(artifact).await?;
            if wake_cleanup && eligible {
                self.cleanup_wake().notify_one();
            }
        }
        for (branch, tip) in branch_updates {
            if let Err(error) = self
                .inner
                .store
                .refresh_cleanup_branch_tip(&branch, &tip)
                .await
                && error.code != ErrorCode::IdentityChanged
            {
                return Err(error);
            }
        }
        Ok(issue)
    }

    async fn collect_worktree_artifacts(
        &self,
        agent: &Agent,
        workspace: eliot_core::WorkspacePreparation,
        known: &mut Vec<ArtifactView>,
    ) -> Result<()> {
        crate::workspaces::require_managed_cleanup_path(
            &self.inner.data_root,
            Path::new(&workspace.worktree_path),
        )?;
        match std::fs::symlink_metadata(&workspace.worktree_path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::new(
                    ErrorCode::AlreadyAbsent,
                    "managed worktree directory is absent",
                ));
            }
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    format!("inspect managed worktree: {error}"),
                ));
            }
            Ok(_) => {}
        }
        let probe = crate::git_monitor::GitProbe::new()?;
        let admin = probe
            .workspace_command(
                Path::new(&workspace.worktree_path),
                &["rev-parse", "--path-format=absolute", "--git-dir"],
                Instant::now() + Duration::from_secs(5),
            )
            .await?;
        if admin.code != 0 {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "worktree administration path unavailable",
            ));
        }
        let admin = std::str::from_utf8(&admin.stdout)
            .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "worktree administration path is not Unicode",
                )
            })?
            .trim_end_matches(['\r', '\n']);
        let admin = std::fs::canonicalize(admin).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "worktree administration path unavailable",
            )
        })?;
        let common = std::fs::canonicalize(&workspace.repo_common_dir).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "worktree common directory unavailable",
            )
        })?;
        if admin.parent() != Some(common.join("worktrees").as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "worktree administration escaped common directory",
            ));
        }
        let git = CleanupGitBinding {
            repo: workspace.repo_path,
            common: common.to_string_lossy().into_owned(),
            branch: workspace.requested_branch,
            worktree: workspace.worktree_path.clone(),
            admin: admin.to_string_lossy().into_owned(),
            admin_identity: directory_identity(&admin)?,
            planned_tip: None,
        };
        known.push(ArtifactView {
            reconciliation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: workspace.worktree_path.clone(),
            kind: ArtifactKind::Worktree,
            purpose: "Swarm managed worktree".to_owned(),
            identity: directory_identity(Path::new(&workspace.worktree_path))?,
            created_at: agent.created_at,
            expires_at: None,
            state: "registered".to_owned(),
            git: Some(git.clone()),
        });
        let branch_ref = format!("refs/heads/{}", git.branch);
        let oid = probe
            .workspace_command(
                Path::new(&git.repo),
                &["rev-parse", "--verify", &branch_ref],
                Instant::now() + Duration::from_secs(5),
            )
            .await?;
        if oid.code == 0 {
            known.push(ArtifactView {
                reconciliation: None,
                id: ulid::Ulid::generate().to_string(),
                agent: agent.id.clone(),
                generation: agent.generation,
                project: agent.project.clone(),
                tree: Vec::new(),
                path: format!("{}::{branch_ref}", git.common),
                kind: ArtifactKind::Branch,
                purpose: "Swarm managed branch".to_owned(),
                identity: String::from_utf8_lossy(&oid.stdout).trim().to_owned(),
                created_at: agent.created_at,
                expires_at: None,
                state: "registered".to_owned(),
                git: Some(git),
            });
        }
        Ok(())
    }

    pub(in crate::router) async fn artifact_register(
        &self,
        params: RpcParams<'_, ArtifactRegisterRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ArtifactView>> {
        let request: ArtifactRegisterRequest = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "artifact.register",
                ArtifactRegisterRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        // Replay precedes filesystem reads, including after successful cleanup.
        let replay = {
            let name = name.clone();
            let id = request.id.clone();
            let payload = params.as_value().clone();
            self.read_snapshot(move |store| {
                store.cleanup_replay::<ArtifactView>(&name, &id, "artifact.register", &payload)
            })
            .await?
        };
        if let Some(value) = replay {
            return cleanup_reply(value);
        }
        let Principal::Agent { id, generation } = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only Agents register artifacts",
            ));
        };
        let id = id.clone();
        let agent = self
            .read_snapshot(move |store| store.get_agent(&id))
            .await?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        if agent.generation != *generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Agent generation changed",
            ));
        }
        let (path, workspace) = self.inner.store.read(|store| {
            let path = self.artifact_path(store, &agent, &request.path)?;
            Ok((path, Self::cleanup_git_workspace(store, &agent, false)?))
        })?;
        let identity = directory_identity(&path)?;
        Self::check_cleanup_git_paths(&path, workspace).await?;
        let mut store = self.inner.store.admission().await;
        cleanup_reply(
            store.register_artifact(
                &name,
                &request,
                path.to_str().ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "artifact path is not Unicode")
                })?,
                &identity,
                now_ms(),
            )?,
        )
    }

    pub(super) async fn backfill_cleanup_inventory(
        &self,
        principal: &str,
        request: &CleanupPlanRequest,
        mut after: Option<String>,
        issues: &mut Vec<CleanupInventoryIssue>,
    ) -> Result<Option<String>> {
        let deadline = Instant::now() + CLEANUP_BACKFILL_BUDGET;
        let secrets = self.secret_policy_snapshot();
        // An explicit plan refresh consumes its own discoveries.
        let wake_cleanup = !request.refresh_inventory;
        let mut probes = futures_util::stream::FuturesUnordered::new();
        let mut more = true;
        loop {
            // Reserve room to report every started probe, even if all fail.
            // Refill on completion without waiting for a slow sibling.
            let room = MAX_CLEANUP_ITEMS.saturating_sub(issues.len() + probes.len());
            let fetch = more && room > 0 && Instant::now() < deadline;
            if !fetch && probes.is_empty() {
                return Ok(if more { after } else { None });
            }
            tokio::select! {
                () = tokio::task::yield_now(), if fetch => {
                    self.check_cleanup_worker_shutdown()?;
                    let store = self.inner.store.readers().snapshot()?;
                    let (agents, truncated) = store.list_agents(after.as_deref(), room)?;
                    more = truncated || agents.len() == room;
                    for agent in agents {
                        after = Some(agent.id.clone());
                        if request.project.as_ref().is_some_and(|project| project != &agent.project)
                            || !store.cleanup_visible_agent(principal, &agent)? {
                            continue;
                        }
                        let inputs = self.artifact_inputs(&store, &agent, true);
                        probes.push(async move {
                            let result = timeout(CLEANUP_BACKFILL_BUDGET, async {
                                self.backfill_agent_artifacts(&agent, inputs?, wake_cleanup).await
                            }).await;
                            (agent, result)
                        });
                    }
                }
                Some((agent, result)) = probes.next(), if !probes.is_empty() => {
                    let (path, error) = match result {
                        Ok(Ok(None)) => continue,
                        Ok(Ok(Some((path, error)))) => (Some(path), error),
                        Ok(Err(error)) => (agent.workspace.clone(), error),
                        Err(_) => (agent.workspace.clone(), Error::new(
                            ErrorCode::InventoryTimeout, "artifact inventory probe timed out",
                        )),
                    };
                    issues.push(CleanupInventoryIssue {
                        agent: agent.id,
                        generation: agent.generation,
                        path: path.map(|path| secrets.redact_bounded(&path, 4096)),
                        reason: error.code.as_str().to_owned(),
                        detail: secrets.redact_bounded(&error.message, 512),
                    });
                }
            }
        }
    }
}

use super::*;

/// Shutdown share for the dedicated native archive reader.
const ARCHIVE_SHUTDOWN_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Total bound for one `native.archive` reader dispatch: the owned reader
/// server spawn/readiness, the store-scope proof, one session read, exhaustive
/// childless-list preflight, one DELETE and complete post-delete readback. The
/// shutdown share below is reserved after it, and the pair fits inside the
/// daemon's 25 s reader deadline; cancellation kills the helper and never replays.
const ARCHIVE_ENVELOPE: std::time::Duration = std::time::Duration::from_secs(18);

/// Spawn/readiness share of the archive envelope for the retained store.
const ARCHIVE_SPAWN_BUDGET: std::time::Duration = std::time::Duration::from_secs(12);

struct RetiredStoreCandidate {
    path: PathBuf,
    shared: bool,
    native_scope: String,
}

struct RetiredStorePathContext<'a> {
    program: &'a OsStr,
    workspace: &'a Path,
    instance_dir: &'a Path,
    store_root: &'a Path,
    agent_id: &'a str,
    native_scope: &'a str,
    environment: &'a [(OsString, OsString)],
}

impl OpenCodePlugin {
    async fn session_inventory(
        server: &OwnedServer,
        native_scope: &str,
        native_ref: &str,
        envelope: Instant,
    ) -> Result<crate::native::client::ArchiveSessionInventory> {
        if server.native_scope() != native_scope {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "OpenCode archive reader store differs from the retained native scope",
            ));
        }
        let http = server.http();
        let present = http
            .archive_session_present(native_ref, phase_deadline(envelope, RPC_TIMEOUT))
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode archive session readback is unconfirmed ({}); no replay",
                        error.message
                    ),
                )
            })?;
        let before = http
            .archive_session_inventory(native_ref, phase_deadline(envelope, RPC_TIMEOUT))
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode complete childless-list proof failed ({}); no replay",
                        error.message
                    ),
                )
            })?;
        if before.target_present != present {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode exact session readback disagreed with the complete session list; no replay",
            ));
        }
        Ok(before)
    }

    /// Remove one terminal Swarm-created OpenCode session through the
    /// documented `DELETE /api/session/{id}` call. A dedicated reader plugin
    /// instance runs a short-lived owned server on the exact retained per-Agent
    /// store and directory, proves that store derives the retained native scope,
    /// and proves the exact target's presence against a complete inventory.
    /// An absent target is already archived; a present target with native
    /// children is refused because OpenCode DELETE recursively removes them.
    /// The stopped isolated reader has no live Agent turn. Raw store files are
    /// never touched.
    pub(super) async fn native_archive(&self, raw: &Value, read_only: bool) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "OpenCode",
            "native.archive",
        )?;
        let params: NativeArchiveParams =
            decode(raw, "OpenCode native.archive params are invalid")?;
        ensure_reader_harness(&params.profile, "opencode", "OpenCode", "native.archive")?;
        if params.native_ref.is_empty()
            || params.native_ref.len() > 512
            || params.native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "OpenCode native.archive needs a native session reference",
            ));
        }
        let agent_id = params
            .agent_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode native.archive needs the retained Agent id",
                )
            })?;
        let native_scope = params
            .native_scope
            .as_deref()
            .filter(|scope| !scope.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode native.archive needs the retained native scope",
                )
            })?;
        let workspace = params.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "OpenCode native.archive needs the retained Agent workspace",
            )
        })?;
        let program = required_native_cmd(
            &params.profile,
            "OpenCode native.archive requires a discovered native cmd",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        let TargetEnvironment {
            variables: environment,
            mut secrets,
        } = target_environment(
            params.target_environment.as_ref(),
            params.profile.get("pass_env"),
            "OpenCode",
        )?;
        let envelope = Instant::now() + ARCHIVE_ENVELOPE;
        let retired_candidate = if params.verify_retired_store {
            let candidate = retired_store_candidate(
                &params.profile,
                native_scope,
                Path::new(&initialized.store_root),
                agent_id,
            )?;
            Some(
                verify_retired_store_paths(
                    RetiredStorePathContext {
                        program: OsStr::new(program),
                        workspace: Path::new(workspace),
                        instance_dir: Path::new(&initialized.instance_dir),
                        store_root: Path::new(&initialized.store_root),
                        agent_id,
                        native_scope,
                        environment: &environment,
                    },
                    candidate,
                    envelope,
                )
                .await?,
            )
        } else {
            None
        };
        secrets.push(initialized.credential.clone());
        let mut server = OwnedServer::spawn_archive_reader(
            ArchiveServerLaunch {
                presence_only: read_only,
                program: OsString::from(program),
                workspace: PathBuf::from(workspace),
                instance_dir: PathBuf::from(&initialized.instance_dir),
                store_root: PathBuf::from(&initialized.store_root),
                agent_id: agent_id.to_owned(),
                native_scope: native_scope.to_owned(),
                environment: environment.clone(),
            },
            &secrets,
            phase_deadline(envelope, ARCHIVE_SPAWN_BUDGET),
        )
        .await?;
        let result = if read_only {
            Self::session_inventory(&server, native_scope, &params.native_ref, envelope)
                .await
                .and_then(|inventory| {
                    // An initialized but empty replacement store also returns
                    // 404 and an empty list. Neither proves the old session gone.
                    if inventory.session_count == 0 {
                        return Err(Error::new(
                            ErrorCode::NativeScopeUnverified,
                            "An empty OpenCode store cannot prove retained session absence",
                        ));
                    }
                    Ok(json!({
                        "native_scope": native_scope,
                        "native_ref": params.native_ref,
                        "present": inventory.target_present
                    }))
                })
        } else if let Some(candidate) = retired_candidate.as_ref() {
            Self::verify_retired_store(&server, &params.native_ref, candidate, envelope).await
        } else {
            Self::archive_retained_session(&server, native_scope, &params.native_ref, envelope)
                .await
        };
        // The reader server is ours: end it on every path. An unconfirmed
        // termination after a successful delete leaves the outcome unknown,
        // never a claimed archive.
        let stopped = server
            .terminate(true, Instant::now() + ARCHIVE_SHUTDOWN_BUDGET)
            .await;
        match (result, stopped) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(error)) => Err(server.diagnostic_error(Error::new(
                ErrorCode::Unknown,
                format!(
                    "OpenCode native.archive server cleanup is unconfirmed ({})",
                    error.message
                ),
            ))),
            (Err(error), _) => Err(server.diagnostic_error(error)),
        }
    }

    /// Permanently delete one retained OpenCode session through the
    /// documented `DELETE /api/session/{id}` call. A dedicated reader plugin
    /// instance runs a short-lived owned server on the exact retained per-Agent
    /// store and directory, proves that store derives the retained native scope,
    /// and deletes through the same retained-session reconciliation as archive
    /// (exact presence proof, complete inventory, child refusal, post-delete
    /// absence proof). An absent target counts as deleted. The stopped isolated
    /// reader has no live Agent turn. Raw store files are never touched.
    pub(super) async fn native_delete(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "OpenCode",
            "native.delete",
        )?;
        let params: NativeDeleteParams = decode(raw, "OpenCode native.delete params are invalid")?;
        ensure_reader_harness(&params.profile, "opencode", "OpenCode", "native.delete")?;
        if params.native_ref.is_empty()
            || params.native_ref.len() > 512
            || params.native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "OpenCode native.delete needs a native session reference",
            ));
        }
        let agent_id = params
            .agent_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode native.delete needs the retained Agent id",
                )
            })?;
        let native_scope = params
            .native_scope
            .as_deref()
            .filter(|scope| !scope.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "OpenCode native.delete needs the retained native scope",
                )
            })?;
        let workspace = params.workspace.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "OpenCode native.delete needs the retained Agent workspace",
            )
        })?;
        let program = required_native_cmd(
            &params.profile,
            "OpenCode native.delete requires a discovered native cmd",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        let TargetEnvironment {
            variables: environment,
            mut secrets,
        } = target_environment(
            params.target_environment.as_ref(),
            params.profile.get("pass_env"),
            "OpenCode",
        )?;
        let envelope = Instant::now() + ARCHIVE_ENVELOPE;
        secrets.push(initialized.credential.clone());
        let mut server = OwnedServer::spawn_archive_reader(
            ArchiveServerLaunch {
                presence_only: false,
                program: OsString::from(program),
                workspace: PathBuf::from(workspace),
                instance_dir: PathBuf::from(&initialized.instance_dir),
                store_root: PathBuf::from(&initialized.store_root),
                agent_id: agent_id.to_owned(),
                native_scope: native_scope.to_owned(),
                environment: environment.clone(),
            },
            &secrets,
            phase_deadline(envelope, ARCHIVE_SPAWN_BUDGET),
        )
        .await?;
        let result =
            Self::archive_retained_session(&server, native_scope, &params.native_ref, envelope)
                .await
                .map(|_| json!({"deleted": true}))
                .map_err(|error| {
                    if error.code == ErrorCode::NativeArchiveRefused {
                        Error::new(ErrorCode::NativeDeleteRefused, (*error.message).clone())
                    } else {
                        error
                    }
                });
        // The reader server is ours: end it on every path. An unconfirmed
        // termination after a successful delete leaves the outcome unknown,
        // never a claimed delete.
        let stopped = server
            .terminate(true, Instant::now() + ARCHIVE_SHUTDOWN_BUDGET)
            .await;
        match (result, stopped) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(error)) => Err(server.diagnostic_error(Error::new(
                ErrorCode::Unknown,
                format!(
                    "OpenCode native.delete server cleanup is unconfirmed ({})",
                    error.message
                ),
            ))),
            (Err(error), _) => Err(server.diagnostic_error(error)),
        }
    }

    /// Reconcile exact session reads with a complete unfiltered inventory on
    /// the reader serving the exact retained store. An absent target is
    /// archived independently of retained children. A present target with any
    /// native child is refused before recursive DELETE; after DELETE, proven
    /// target absence establishes this target's archive even if child rows
    /// remain. HTTP 400/401 and a proven child of a present target are
    /// definitive refusals; every other uncertain outcome stays unknown,
    /// never replayed.
    async fn archive_retained_session(
        server: &OwnedServer,
        native_scope: &str,
        native_ref: &str,
        envelope: Instant,
    ) -> Result<Value> {
        let before = Self::session_inventory(server, native_scope, native_ref, envelope).await?;
        let http = server.http();
        if !before.target_present {
            return Ok(json!({"archived": true}));
        }
        if before.has_children {
            return Err(Error::new(
                ErrorCode::NativeArchiveRefused,
                "OpenCode session has native child sessions and was kept",
            ));
        }

        let delete_deadline = envelope
            .checked_sub(ARCHIVE_SHUTDOWN_BUDGET)
            .unwrap_or_else(Instant::now);
        match http.delete_session(native_ref, delete_deadline).await {
            Ok(_) => {
                let after = http
                    .archive_session_inventory(native_ref, phase_deadline(envelope, RPC_TIMEOUT))
                    .await
                    .map_err(|error| {
                        Error::new(
                            ErrorCode::Unknown,
                            format!(
                                "OpenCode delete readback is unconfirmed ({}); no replay",
                                error.message
                            ),
                        )
                    })?;
                if after.target_present {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode DELETE completed without proving the target absent; no replay",
                    ));
                }
                Ok(json!({"archived": true}))
            }
            Err(HttpOutcome::Rejected {
                status: Some(400 | 401),
                reason,
            }) => Err(Error::new(
                ErrorCode::NativeArchiveRefused,
                format!("OpenCode definitively refused session delete ({reason})"),
            )),
            Err(HttpOutcome::Rejected { reason, .. }) => Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode delete refusal was not authoritative ({reason}); no replay"),
            )),
            Err(HttpOutcome::Unknown { reason }) => Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode session delete is unconfirmed ({reason}); no replay"),
            )),
            Err(HttpOutcome::NotDispatched { reason }) => Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode session delete was not dispatched ({reason}); no replay"),
            )),
        }
    }

    /// Prove that a historical OpenCode transfer store is already retired.
    /// This shares one retained-store reader for exact-target and exhaustive
    /// inventory reconciliation, and never sends DELETE.
    async fn verify_retired_store(
        server: &OwnedServer,
        native_ref: &str,
        candidate: &RetiredStoreCandidate,
        envelope: Instant,
    ) -> Result<Value> {
        let inventory =
            Self::session_inventory(server, &candidate.native_scope, native_ref, envelope).await?;
        if inventory.target_present || inventory.session_count != 0 {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "OpenCode retired store still contains a session; no mutation",
            ));
        }

        Ok(json!({
            "archived": true,
            "retired_store": {
                "path": candidate.path.to_string_lossy(),
                "shared": candidate.shared,
            }
        }))
    }
}

fn retired_store_candidate(
    profile: &Value,
    native_scope: &str,
    store_root: &Path,
    agent_id: &str,
) -> Result<RetiredStoreCandidate> {
    let has_historical_selector = profile
        .get("auth_integration")
        .and_then(Value::as_str)
        .is_some_and(|selector| !selector.trim().is_empty());
    let no_pass_env = match profile.get("pass_env") {
        None => true,
        Some(Value::Array(values)) => values.is_empty(),
        _ => false,
    };
    if !has_historical_selector || !no_pass_env || profile.get("local_provider").is_some() {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "OpenCode retired-store proof requires a historical auth integration with no local provider or pass_env",
        ));
    }

    let data_dir = stable_store_dir(store_root, agent_id)?;
    let store = SessionStore::retained(native_scope, &data_dir)?;
    let (candidate, shared) = match store {
        SessionStore::LegacyLogin => {
            let data_root = store_root.parent().ok_or_else(retired_store_unverified)?;
            (data_root.join("native-login").join("opencode"), true)
        }
        SessionStore::Isolated => (data_dir, false),
        SessionStore::Environment | SessionStore::Native => {
            return Err(retired_store_unverified());
        }
    };
    if !candidate.is_dir() {
        return Err(retired_store_unverified());
    }
    let path = std::fs::canonicalize(&candidate).map_err(|_| retired_store_unverified())?;
    Ok(RetiredStoreCandidate {
        path,
        shared,
        native_scope: native_scope.to_owned(),
    })
}

async fn verify_retired_store_paths(
    context: RetiredStorePathContext<'_>,
    candidate: RetiredStoreCandidate,
    envelope: Instant,
) -> Result<RetiredStoreCandidate> {
    let data_dir = stable_store_dir(context.store_root, context.agent_id)?;
    let store = SessionStore::retained(context.native_scope, &data_dir)?;
    if (store != SessionStore::LegacyLogin && store != SessionStore::Isolated)
        || candidate.shared != (store == SessionStore::LegacyLogin)
    {
        return Err(retired_store_unverified());
    }
    let database = store.legacy_database(context.store_root)?;
    let workspace =
        server_native_directory(context.workspace).map_err(|_| retired_store_unverified())?;
    let config_root = context.instance_dir.join("config");
    let retained_context = ReaderContext {
        workspace: &workspace,
        environment: context.environment,
        config_home: Some(&config_root),
        data_home: store.data_home(&data_dir),
        database: database.as_deref(),
        local_provider: false,
    };
    let resolved = SessionStore::resolved_database(
        context.program,
        &retained_context,
        phase_deadline(envelope, RPC_TIMEOUT),
    )
    .await?;
    let resolved = std::fs::canonicalize(&resolved).map_err(|_| retired_store_unverified())?;
    if !resolved.is_file() || !path_is_within(&candidate.path, &resolved) {
        return Err(retired_store_unverified());
    }
    if candidate.shared {
        let expected = std::fs::canonicalize(candidate.path.join("opencode.db"))
            .map_err(|_| retired_store_unverified())?;
        if !paths_equal(&resolved, &expected) {
            return Err(retired_store_unverified());
        }
    }

    // Preserve the prepared scope environment, including native XDG/DB
    // selections. The ReaderContext adds no per-Agent config/data/database
    // roots here, so an explicit Owner default into the candidate is rejected.
    let default_context = ReaderContext {
        workspace: &workspace,
        environment: context.environment,
        config_home: None,
        data_home: None,
        database: None,
        local_provider: false,
    };
    let owner_default = SessionStore::resolved_database(
        context.program,
        &default_context,
        phase_deadline(envelope, RPC_TIMEOUT),
    )
    .await?;
    let owner_default = canonicalize_owner_database(&owner_default)?;
    if path_is_within(&candidate.path, &owner_default) {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "OpenCode Owner default database resolves inside the retired store",
        ));
    }
    Ok(candidate)
}

fn canonicalize_owner_database(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| component == std::path::Component::ParentDir)
    {
        return Err(retired_store_unverified());
    }
    let mut ancestor = path;
    let mut missing = Vec::new();
    while !ancestor.exists() {
        match std::fs::symlink_metadata(ancestor) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(retired_store_unverified()),
        }
        missing.push(
            ancestor
                .file_name()
                .ok_or_else(retired_store_unverified)?
                .to_os_string(),
        );
        ancestor = ancestor.parent().ok_or_else(retired_store_unverified)?;
    }
    let mut resolved = std::fs::canonicalize(ancestor).map_err(|_| retired_store_unverified())?;
    for component in missing.iter().rev() {
        resolved.push(component);
    }
    Ok(resolved)
}

fn path_is_within(root: &Path, path: &Path) -> bool {
    if cfg!(windows) {
        PathBuf::from(path.to_string_lossy().to_lowercase())
            .starts_with(PathBuf::from(root.to_string_lossy().to_lowercase()))
    } else {
        path.starts_with(root)
    }
}

fn retired_store_unverified() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "OpenCode historical retired-store path could not be verified",
    )
}

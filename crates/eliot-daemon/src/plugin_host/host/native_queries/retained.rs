//! Exact retained native session metadata and archive operations.
use super::*;

#[derive(PartialEq, Eq)]
enum SessionQuery {
    Archive,
    Inventory,
    Subtree(Vec<String>),
}

impl PluginHost {
    pub(crate) async fn native_subtree_inventory(
        &self,
        agent: &eliot_core::Agent,
        root: &str,
    ) -> Result<Vec<String>> {
        self.run_native_archive(
            agent.profile_snapshot.clone(),
            root,
            agent,
            SessionQuery::Inventory,
        )
        .await
    }

    pub(crate) async fn archive_native_subtree(
        &self,
        agent: &eliot_core::Agent,
        root: &str,
        descendants: Vec<String>,
    ) -> Result<()> {
        self.run_native_archive(
            agent.profile_snapshot.clone(),
            root,
            agent,
            SessionQuery::Subtree(descendants),
        )
        .await
        .map(drop)
    }

    /// Archive one terminal native session through the harness's own
    /// documented method (Codex `thread/archive`, OpenCode
    /// ACP `session/delete` on the retained per-Agent store). A
    /// dedicated metadata reader calls `native.archive` with no turn and no
    /// inference. Every other harness stays `unsupported` without spawning
    /// a reader, and the caller keeps the session. Never deletes raw native
    /// store files.
    pub(crate) async fn archive_native_session(
        &self,
        profile: Value,
        native_ref: &str,
        agent: &eliot_core::Agent,
    ) -> Result<()> {
        self.run_native_archive(profile, native_ref, agent, SessionQuery::Archive)
            .await
            .map(|_| ())
    }

    async fn run_native_archive(
        &self,
        profile: Value,
        native_ref: &str,
        agent: &eliot_core::Agent,
        query: SessionQuery,
    ) -> Result<Vec<String>> {
        if HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default())
            .native_archive
            .is_none()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "native archive needs a codex or opencode profile",
            ));
        }
        if native_ref.is_empty()
            || native_ref.len() > 512
            || native_ref.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native session reference is invalid",
            ));
        }
        let environment = Value::Object(build_process_environment(&profile)?);
        let registration = self.register_metadata_reader()?;
        let agent = agent.clone();
        let native_ref = native_ref.to_owned();
        self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
            host.read_archive(profile, environment, native_ref, &agent, query, stop_rx)
                .await
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "archive reader stopped"))?
    }

    async fn read_archive(
        &self,
        profile: Value,
        environment: Value,
        native_ref: String,
        agent: &eliot_core::Agent,
        query: SessionQuery,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<Vec<String>> {
        if stop.borrow().is_some() {
            return MetadataRead {
                result: Err(Error::new(
                    ErrorCode::Cancelled,
                    "native.archive was cancelled before spawn",
                )),
                cleanup: ReaderCleanup::Confirmed,
            };
        }
        let Some(harness) = profile["harness"].as_str() else {
            return MetadataRead {
                result: Err(Error::new(ErrorCode::Invalid, "missing harness")),
                cleanup: ReaderCleanup::Confirmed,
            };
        };
        let harness = harness.to_owned();
        let opened = self
            .open_reader_with_scope(
                &AgentKey {
                    id: "native-archive".to_owned(),
                    generation: 0,
                },
                Some(eliot_core::ExecutionScope::AgentGeneration {
                    agent_id: agent.id.clone(),
                    generation: agent.generation,
                }),
                &harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup, "native.archive");
            }
        };
        let mut known: Vec<_> = self.state.secrets.lock_recover().iter().cloned().collect();
        known.extend([self.state.owner_token.clone(), reader.credential.clone()]);
        let metadata_secrets = metadata_secret_snapshot(&profile, &environment, known);
        let workspace_bound = HarnessCapabilities::of(&harness).native_archive
            == Some(NativeArchiveBinding::Workspace);
        let mut archive_dispatched = false;
        let read = async {
            let manifest = reader.initialize(&harness).await?;
            require_proxy_capability(&profile, &manifest)?;
            // The OpenCode reader proves its served store derives this exact
            // retained scope before the delete; the workspace binds the
            // server's directory context and the prepared environment allows
            // its native process to start. Codex pins its store through the
            // frozen binding inside the profile.
            let request = NativeArchiveParams {
                subtree_inventory: query == SessionQuery::Inventory,
                expected_descendants: match &query {
                    SessionQuery::Subtree(ids) => Some(ids.clone()),
                    _ => None,
                },
                target_environment: Some(if workspace_bound {
                    environment
                } else {
                    history_environment(&profile)
                }),
                profile,
                native_ref,
                agent_id: workspace_bound.then(|| agent.id.clone()),
                native_scope: workspace_bound
                    .then(|| agent.native_scope.clone())
                    .flatten(),
                workspace: workspace_bound.then(|| agent.workspace.clone()).flatten(),
            };
            let request = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Invalid, "native.archive params cannot encode")
            })?;
            if query == SessionQuery::Inventory {
                const METHOD: &str = "native.session_presence";
                let value = reader.client.call(METHOD, request.clone()).await?;
                reject_reserved_metadata(&value, &metadata_secrets, METHOD)?;
                if value["native_ref"] != request["native_ref"]
                    || value["native_scope"] != request["native_scope"]
                    || !value["present"].is_boolean()
                {
                    return Err(Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "Native presence proof does not match the retained session",
                    ));
                }
                return serde_json::from_value(value["descendants"].clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "native subtree inventory missing",
                    )
                });
            }
            archive_dispatched = true;
            let value = reader.client.call("native.archive", request).await?;
            reject_reserved_metadata(&value, &metadata_secrets, "native.archive")?;
            let archived = value
                .get("archived")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "native.archive result is malformed",
                    )
                })?;
            if !archived {
                return Err(Error::new(
                    ErrorCode::NativeArchiveFailed,
                    "native archive did not confirm the session",
                ));
            }
            Ok(Vec::new())
        };
        let result = tokio::select! {
            result = read => result,
            _ = stop.changed() => Err(Error::new(ErrorCode::Cancelled, "native.archive was cancelled")),
        };
        let result = result.map_err(|error| {
            let refused = workspace_bound && error.code == ErrorCode::NativeArchiveRefused;
            let error = if archive_dispatched
                && !refused
                && matches!(query, SessionQuery::Archive | SessionQuery::Subtree(..))
            {
                Error::new(
                    ErrorCode::Unknown,
                    "native.archive may have taken effect; no replay",
                )
            } else {
                error
            };
            let message = error.message.clone();
            if message.contains("native.archive") {
                error
            } else {
                error.with_message(format!("native.archive: {message}"))
            }
        });
        self.close_metadata_reader(reader, &stop, result, "native.archive")
            .await
    }
}

//! Exact retained native session metadata and archive operations.
use super::*;

#[derive(PartialEq, Eq)]
enum SessionQuery {
    Archive,
    Retired,
    Presence,
    Inventory,
    Subtree(Vec<String>, Vec<String>),
}

#[derive(Default)]
struct SessionProof {
    present: Option<bool>,
    descendants: Vec<String>,
    deletion: Option<NativeDeleteEvidence>,
    retired: Option<RetiredNativeStore>,
}

impl PluginHost {
    pub(crate) async fn native_session_present(
        &self,
        agent: &eliot_core::Agent,
        reference: &str,
    ) -> Result<bool> {
        self.run_native_archive(
            agent.profile_snapshot.clone(),
            reference,
            agent,
            SessionQuery::Presence,
        )
        .await?
        .present
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ReadbackUnavailable,
                "Native presence proof is missing",
            )
        })
    }

    pub(crate) async fn native_subtree_inventory(
        &self,
        agent: &eliot_core::Agent,
        root: &str,
    ) -> Result<Vec<String>> {
        Ok(self
            .run_native_archive(
                agent.profile_snapshot.clone(),
                root,
                agent,
                SessionQuery::Inventory,
            )
            .await?
            .descendants)
    }

    pub(crate) async fn archive_native_subtree(
        &self,
        agent: &eliot_core::Agent,
        root: &str,
        descendants: Vec<String>,
        confirmed: &[String],
    ) -> Result<NativeDeleteEvidence> {
        self.run_native_archive(
            agent.profile_snapshot.clone(),
            root,
            agent,
            SessionQuery::Subtree(descendants, confirmed.to_vec()),
        )
        .await?
        .deletion
        .ok_or_else(|| Error::new(ErrorCode::Unknown, "native subtree evidence missing"))
    }

    /// Archive one terminal native session through the harness's own
    /// documented method (Codex `thread/archive`, OpenCode
    /// `DELETE /api/session/{id}` on the retained per-Agent store). A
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

    pub(crate) async fn verify_retired_native_store(
        &self,
        agent: &eliot_core::Agent,
    ) -> Result<RetiredNativeStore> {
        let native_ref = agent.native_ref.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired session binding is missing",
            )
        })?;
        self.run_native_archive(
            agent.profile_snapshot.clone(),
            native_ref,
            agent,
            SessionQuery::Retired,
        )
        .await?
        .retired
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired store proof is missing",
            )
        })
    }

    async fn run_native_archive(
        &self,
        profile: Value,
        native_ref: &str,
        agent: &eliot_core::Agent,
        query: SessionQuery,
    ) -> Result<SessionProof> {
        let is_presence = query == SessionQuery::Presence;
        let spawn = |registration, profile, environment, native_ref| async move {
            let agent = agent.clone();
            self.spawn_metadata_reader(registration, move |host, stop_rx| async move {
                host.read_archive(profile, environment, native_ref, &agent, query, stop_rx)
                    .await
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Unavailable, "archive reader stopped"))?
        };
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
        if is_presence {
            let environment = Value::Object(build_process_environment(&profile)?);
            return start_presence_reader(
                &self.state.readers,
                &self.state.discovery_closed,
                agent,
                native_ref,
                |registration| spawn(registration, profile, environment, native_ref.to_owned()),
            )?
            .await;
        }
        let environment = Value::Object(build_process_environment(&profile)?);
        let registration = self.register_metadata_reader()?;
        let native_ref = native_ref.to_owned();
        spawn(registration, profile, environment, native_ref).await
    }

    async fn read_archive(
        &self,
        profile: Value,
        environment: Value,
        native_ref: String,
        agent: &eliot_core::Agent,
        query: SessionQuery,
        mut stop: watch::Receiver<Option<Instant>>,
    ) -> MetadataRead<SessionProof> {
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
            .open_reader_with_cleanup(
                &AgentKey {
                    id: "native-archive".to_owned(),
                    generation: 0,
                },
                &harness,
                &profile,
                &environment,
            )
            .await;
        let mut reader = match opened.result {
            Ok(reader) => reader,
            Err(error) => {
                return failed_metadata_open(error, opened.cleanup_confirmed, "native.archive");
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
                confirmed_absent: match &query {
                    SessionQuery::Subtree(_, ids) => ids.clone(),
                    _ => Vec::new(),
                },
                expected_descendants: match &query {
                    SessionQuery::Subtree(ids, _) => Some(ids.clone()),
                    _ => None,
                },
                verify_retired_store: query == SessionQuery::Retired,
                target_environment: Some(if workspace_bound {
                    environment
                } else {
                    history_environment(&profile)
                }),
                profile,
                native_ref,
                agent_id: workspace_bound.then(|| agent.id.clone()),
                native_scope: (workspace_bound || query == SessionQuery::Presence)
                    .then(|| agent.native_scope.clone())
                    .flatten(),
                workspace: workspace_bound.then(|| agent.workspace.clone()).flatten(),
            };
            let request = serde_json::to_value(&request).map_err(|_| {
                Error::new(ErrorCode::Invalid, "native.archive params cannot encode")
            })?;
            if matches!(query, SessionQuery::Presence | SessionQuery::Inventory) {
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
                return Ok(SessionProof {
                    present: value["present"].as_bool(),
                    descendants: if query == SessionQuery::Inventory {
                        serde_json::from_value(value["descendants"].clone()).map_err(|_| {
                            Error::new(
                                ErrorCode::NativeScopeUnverified,
                                "native subtree inventory missing",
                            )
                        })?
                    } else {
                        Vec::new()
                    },
                    ..SessionProof::default()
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
            if let SessionQuery::Subtree(expected, _) = &query {
                let refs: Vec<String> =
                    serde_json::from_value(value["deleted_native_refs"].clone()).map_err(|_| {
                        Error::new(ErrorCode::Unknown, "missing native subtree readback")
                    })?;
                let unique: HashSet<_> = refs.iter().collect();
                if unique.len() != refs.len()
                    || refs
                        .iter()
                        .any(|id| Some(id) != agent.native_ref.as_ref() && !expected.contains(id))
                    || (archived && refs.len() != expected.len() + 1)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "native subtree readback differs",
                    ));
                }
                return Ok(SessionProof {
                    deletion: Some(NativeDeleteEvidence {
                        deleted: archived,
                        deleted_native_refs: refs,
                    }),
                    ..SessionProof::default()
                });
            }
            if !archived {
                return Err(Error::new(
                    ErrorCode::NativeArchiveFailed,
                    "native archive did not confirm the session",
                ));
            }
            if query == SessionQuery::Retired {
                let proof = value.get("retired_store").cloned().ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "retired store proof is missing",
                    )
                })?;
                return serde_json::from_value(proof)
                    .map(|proof| SessionProof {
                        retired: Some(proof),
                        ..SessionProof::default()
                    })
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "retired store proof is malformed",
                        )
                    });
            }
            Ok(SessionProof::default())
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

fn start_presence_reader<T>(
    readers: &Mutex<HashMap<String, Reader>>,
    closed: &std::sync::atomic::AtomicBool,
    agent: &eliot_core::Agent,
    reference: &str,
    start: impl FnOnce(ReaderRegistration) -> T,
) -> Result<T> {
    // Failed starts may have no Agent binding. Use the scope and reference
    // supplied by reconciliation, keeping embedded delimiters unambiguous.
    let scope = agent.native_scope.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "missing native presence scope",
        )
    })?;
    let binding = json!([agent.id, agent.generation, scope, reference]);
    let id = format!("presence:{binding}");
    let mut readers = readers.lock_recover();
    if closed.load(Ordering::SeqCst) {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "discovery admission is closed",
        ));
    }
    if let Some(reader) = readers.get(&id) {
        let unknown =
            *reader.done.borrow() == ReaderCleanup::Unknown || reader.done.has_changed().is_err();
        return Err(if unknown {
            Error::new(
                ErrorCode::Unknown,
                "native session presence reader cleanup is unconfirmed",
            )
        } else {
            Error::new(
                ErrorCode::Busy,
                "native session already has a presence reader",
            )
        });
    }
    let (stop, stop_rx) = watch::channel(None);
    let (done_tx, done) = watch::channel(ReaderCleanup::Pending);
    readers.insert(
        id.clone(),
        Reader {
            _launch_slot: None,
            stop,
            done,
        },
    );
    drop(readers);
    Ok(start((id, stop_rx, done_tx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        sync::{Arc, atomic::AtomicBool},
        time::Duration,
    };

    #[derive(Default)]
    struct InertCatalogue {
        readers: Mutex<HashMap<String, Reader>>,
        closed: AtomicBool,
    }

    impl MetadataHost for Arc<InertCatalogue> {
        fn readers(&self) -> &Mutex<HashMap<String, Reader>> {
            &self.readers
        }

        fn admission_closed(&self) -> bool {
            self.closed.load(Ordering::SeqCst)
        }

        fn launch_reader_slots(&self) -> Arc<tokio::sync::Semaphore> {
            panic!("catalogue reads must not acquire launch slots")
        }
    }

    impl ModelReader for Arc<InertCatalogue> {
        fn register_metadata_reader(&self) -> Result<ReaderRegistration> {
            self.register_reader(None, None)
        }

        async fn read_model_catalogue(
            &self,
            request: ModelListParams,
            stop: watch::Receiver<Option<Instant>>,
        ) -> MetadataRead<ModelCatalogue> {
            assert_eq!(request.part, ModelListPart::Models);
            assert!(stop.borrow().is_none());
            assert_eq!(metadata_reader_count(&self.readers), 2);
            let reply = json!({"models": [{"id": "unrelated"}], "provenance": "canonical"});
            MetadataRead {
                result: ModelCatalogue::decode(reply, None),
                cleanup: ReaderCleanup::Confirmed,
            }
        }
    }

    #[tokio::test]
    async fn repeated_presence_sweeps_keep_one_start_until_confirmed_close() {
        let host = Arc::new(InertCatalogue::default());
        let readers = &host.readers;
        let closed = &host.closed;
        let mut agent = eliot_core::Agent::new("a1", "project", "inert", "profile", 0);
        agent.generation = 1;
        agent.native_scope = Some("store".into());
        // A failed start left the reference only on the artifact.
        let starts = Cell::new(0);
        let sweep = || {
            start_presence_reader(readers, closed, &agent, "thread", |owner| {
                starts.set(starts.get() + 1);
                owner
            })
        };
        let (id, _stop, done) = sweep().unwrap();
        assert_eq!(sweep().unwrap_err().code, ErrorCode::Busy);
        settle_metadata_reader(readers, &id, done.clone(), ReaderCleanup::Unknown);
        for _ in 0..16 {
            assert_eq!(sweep().unwrap_err().code, ErrorCode::Unknown);
            assert_eq!(starts.get(), 1);
            let retained = readers.lock_recover();
            assert_eq!(retained.len(), 1);
            assert!(retained[&id].done.same_channel(&done.subscribe()));
        }

        let catalogue = host
            .read_models(
                json!({"harness": eliot_core::api::harness::SUPPORTED_HARNESSES[0]}),
                json!({}),
                None,
                Instant::now() + Duration::from_secs(1),
                false,
            )
            .await
            .unwrap();
        assert_eq!(catalogue.models.len(), 1);
        assert_eq!(catalogue.models[0].id, "unrelated");
        assert_eq!(metadata_reader_count(readers), 1);
        assert!(
            readers.lock_recover()[&id]
                .done
                .same_channel(&done.subscribe())
        );
        assert_eq!(sweep().unwrap_err().code, ErrorCode::Unknown);
        assert_eq!(starts.get(), 1);

        let mut other_store = agent.clone();
        other_store.native_scope = Some("another store".into());
        let mut later = agent.clone();
        later.generation += 1;
        for (subject, reference) in [
            (&agent, "other"),
            (&other_store, "thread"),
            (&later, "thread"),
        ] {
            let (other, _, finished) =
                start_presence_reader(readers, closed, subject, reference, |owner| owner).unwrap();
            assert_eq!(metadata_reader_count(readers), 2);
            settle_metadata_reader(readers, &other, finished, ReaderCleanup::Confirmed);
            assert_eq!(sweep().unwrap_err().code, ErrorCode::Unknown);
            assert_eq!(starts.get(), 1);
        }

        // Supply closure evidence for the original registration, never a timeout.
        settle_metadata_reader(readers, &id, done, ReaderCleanup::Confirmed);
        assert_eq!(metadata_reader_count(readers), 0);
        let (next, _, finished) = sweep().unwrap();
        assert_eq!(starts.get(), 2);
        assert_eq!(next, id);
        settle_metadata_reader(readers, &next, finished, ReaderCleanup::Confirmed);
        assert_eq!(metadata_reader_count(readers), 0);
    }
}
